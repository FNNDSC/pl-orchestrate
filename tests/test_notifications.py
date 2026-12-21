"""The notification layer: routing, the pl-notification email channel, and what reaches
the log. Nothing here may carry row contents."""

import json

import pytest
from loguru import logger

from orchestrate.app import (EXIT_SETUP_FAILED, build_notifier, parser, run_plugin,
                             summary_message)
from orchestrate.channels import PlNotificationChannel
from orchestrate.notifications import (ConsoleChannel, NotificationChannel, NotificationContext,
                                       NotificationEvent, NotificationManager)
from orchestrate.runner import RunSummary
from orchestrate.state import JobRecord, JobStatus

from .fakes import FakeCube


class RecordingClient:
    def __init__(self, fail=None):
        self.created = []
        self.fail = fail

    def create_plugin_instance(self, name, params, version=None):
        if self.fail:
            raise self.fail
        self.created.append((name, params, version))
        return 900


def ctx(event=NotificationEvent.SUCCESS, message="4 jobs: 4 succeeded", **extra):
    return NotificationContext(event, "orchestrate", message=message,
                               extra={"plugin_instance_id": 12, "recipients": "a@x.org,b@x.org",
                                      **extra})


@pytest.fixture
def log():
    seen = []
    handle = logger.add(lambda m: seen.append(str(m)), format="{level} {message}")
    yield seen
    logger.remove(handle)


# ------------------------------------------------------------ the email channel
def test_the_email_channel_creates_a_pl_notification_with_the_parameters_it_expects():
    client = RecordingClient()
    PlNotificationChannel(client, "smtp.example.org").send(ctx())
    (name, params, version), = client.created
    assert name == "pl-notification" and version == "0.1.0"
    assert params == {"previous_id": 12, "title": "[SUCCESS] orchestrate",
                      "content": "4 jobs: 4 succeeded", "rcpt": "a@x.org,b@x.org",
                      "sender": "noreply@fnndsc.org", "mail_server": "smtp.example.org"}


def test_the_email_channel_sends_nothing_without_a_parent_or_recipients(log):
    client = RecordingClient()
    channel = PlNotificationChannel(client, "smtp")
    channel.send(NotificationContext(NotificationEvent.ERROR, "orchestrate", message="m",
                                     extra={"recipients": "a@x.org"}))
    channel.send(NotificationContext(NotificationEvent.ERROR, "orchestrate", message="m",
                                     extra={"plugin_instance_id": 1}))
    assert client.created == [] and sum("skipped" in line for line in log) == 2


def test_the_email_body_is_exactly_the_message_it_is_given_and_adds_nothing():
    """Even for an error: no traceback, no exception text."""
    client = RecordingClient()
    context = ctx(NotificationEvent.ERROR, message="setup failed: PermanentError")
    context.error = ValueError("SECRET-ID-1 not found in /neuro/secret")
    PlNotificationChannel(client, "smtp").send(context)
    assert client.created[0][1]["content"] == "setup failed: PermanentError"
    assert "SECRET" not in json.dumps(client.created)


# ------------------------------------------------------------ routing
def test_a_failing_channel_does_not_break_the_run_and_reaches_the_log(log):
    class Broken(NotificationChannel):
        name = "broken"

        def send(self, c):
            raise RuntimeError("smtp down")

    mgr = NotificationManager().register_channel(Broken())
    mgr.configure_routing(NotificationEvent.ERROR, ["broken"])
    mgr.notify(ctx(NotificationEvent.ERROR))
    assert any(line.startswith("ERROR") and "could not send" in line and "smtp down" in line
               for line in log)


def test_events_go_only_where_they_are_routed(capsys):
    mgr = NotificationManager().register_channel(ConsoleChannel())
    mgr.configure_routing(NotificationEvent.START, ["console"])
    mgr.notify(ctx(NotificationEvent.START, message="go"))
    mgr.notify(ctx(NotificationEvent.END, message="not routed"))
    out = capsys.readouterr().out
    assert "[START] orchestrate - go" in out and "not routed" not in out


def args(**kw):
    a = parser.parse_args(["--pipelineName", "good-pipeline", "--CUBEtoken", "t",
                           "--pluginInstanceID", "1"])
    for k, v in kw.items():
        setattr(a, k, v)
    return a


def test_without_email_options_nothing_is_routed_to_a_channel_that_is_not_there(log):
    mgr = build_notifier(RecordingClient(), args())
    for event in (NotificationEvent.SUCCESS, NotificationEvent.ERROR):
        mgr.notify(ctx(event))
    assert not any("not registered" in line for line in log)
    assert list(mgr.channels) == ["console"]


def test_with_both_email_options_results_are_mailed_and_progress_is_not():
    client = RecordingClient()
    mgr = build_notifier(client, args(recipients="a@x.org", SMTPServer="smtp"))
    for event in NotificationEvent:
        mgr.notify(ctx(event))
    assert [c[1]["title"] for c in client.created] == ["[SUCCESS] orchestrate", "[ERROR] orchestrate"]


@pytest.mark.parametrize("opts", [{"recipients": "a@x.org"}, {"SMTPServer": "smtp"}])
def test_one_email_option_alone_sends_nothing(opts):
    client = RecordingClient()
    mgr = build_notifier(client, args(**opts))
    mgr.notify(ctx(NotificationEvent.ERROR))
    assert client.created == []


# ------------------------------------------------------------ a setup failure is announced
def test_a_setup_failure_sends_one_error_email_and_none_of_the_row_contents(tmp_path):
    inp, out = tmp_path / "in", tmp_path / "out"
    inp.mkdir()
    out.mkdir()
    (inp / "jobs.csv").write_text("id,PACS-query.PACSdirective\nSECRET-ID-1,a\n")
    cube = FakeCube()
    mails = RecordingClient()
    cube.create_plugin_instance = mails.create_plugin_instance
    a = parser.parse_args(["--pipelineName", "no-such-pipeline", "--CUBEtoken", "t",
                           "--pluginInstanceID", "1", "--recipients", "a@x.org",
                           "--SMTPServer", "smtp"])
    assert run_plugin(a, inp, out, client=cube, sleep=lambda s: None) == EXIT_SETUP_FAILED
    (name, params, _), = mails.created
    assert params["title"] == "[ERROR] orchestrate"
    assert params["content"] == "setup failed: PermanentError"
    assert "SECRET" not in json.dumps(mails.created) and "no-such-pipeline" not in params["content"]


def test_the_summary_email_lists_problem_rows_without_their_contents():
    recs = [JobRecord(key="abc", index=3, label="id=SECRET-ID-1", status=JobStatus.FAILED,
                      error_class="OUT_OF_MEMORY", message="SECRET-ID-1 killed")]
    body = summary_message(RunSummary(recs))
    assert "SECRET" not in body and "job 3 [abc] FAILED OUT_OF_MEMORY" in body
