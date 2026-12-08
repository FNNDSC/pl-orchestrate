import pytest

from orchestrate.errors import PermanentError, TransientError
from orchestrate.monitor import Outcome, wait_for_workflow
from orchestrate.submit import WorkflowSubmitter

from .fakes import FakeClock, FakeCube, done, errored, running

NODES = [{"title": "x", "plugin_parameter_defaults": []}]


def submitter(cube, attempts=4):
    clock = FakeClock()
    return WorkflowSubmitter(cube, attempts, backoff=lambda a: 2.0 * a, sleep=clock.sleep), clock


# ----------------------------------------------------------------------- submit
def test_clean_submit_posts_once():
    cube = FakeCube()
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, NODES)
    assert wid in cube.workflows and cube.posts == 1


def test_transient_failure_with_nothing_created_is_retried():
    cube = FakeCube(post_script=["timeout_lost", "timeout_lost", "ok"])
    sub, clock = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 3 and len(cube.workflows) == 1 and wid in cube.workflows
    assert clock.sleeps == [2.0, 4.0]  # backoff grows between attempts


def test_timeout_that_actually_created_the_workflow_is_adopted_not_duplicated():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 1                  # never re-POSTed
    assert list(cube.workflows) == [wid]    # exactly one workflow exists


def test_workflows_from_other_anchors_are_not_adopted():
    cube = FakeCube(post_script=["timeout_lost"])
    cube._create(previous_id=999, nodes_info=[])    # someone else's workflow
    sub, _ = submitter(cube)
    sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 2                  # ours was lost, so it was re-posted


def test_gives_up_with_transient_error_after_max_attempts():
    cube = FakeCube(post_script=["timeout_lost"] * 4)
    sub, _ = submitter(cube, attempts=3)
    with pytest.raises(TransientError, match="3 attempts"):
        sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 3 and not cube.workflows


def test_permanent_error_is_not_retried():
    cube = FakeCube(post_script=["permanent"])
    sub, clock = submitter(cube)
    with pytest.raises(PermanentError):
        sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 1 and clock.sleeps == []


def test_cannot_verify_means_do_not_repost():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    original_list = cube.list_workflow_ids
    calls = {"n": 0}

    def flaky(pipeline_id, previous_id):
        calls["n"] += 1
        if calls["n"] == 2:               # the post-failure check fails
            raise TransientError("cannot list")
        return original_list(pipeline_id, previous_id)

    cube.list_workflow_ids = flaky
    with pytest.raises(TransientError):
        sub.submit(cube.pipeline, 1, NODES)
    assert cube.posts == 1                 # must not blindly POST again


# --------------------------------------------------------------------- monitor
def wait(cube, wid, **kw):
    clock = FakeClock()
    kw.setdefault("poll_interval", 10)
    result = wait_for_workflow(cube, wid, 3, sleep=clock.sleep, clock=clock.monotonic, **kw)
    return result, clock


def make(cube, script):
    cube.workflow_script = [script]
    return cube._create(1, [])


def test_success_after_progress():
    cube = FakeCube()
    wid = make(cube, [running(0), running(2), done()])
    result, clock = wait(cube, wid)
    assert result.outcome is Outcome.SUCCEEDED and clock.sleeps == [10, 10]


def test_failure_reports_which_node_failed():
    cube = FakeCube()
    wid = make(cube, [running(1), errored()])
    result, _ = wait(cube, wid)
    assert result.outcome is Outcome.FAILED
    assert "PACS-retrieve" in result.detail and "CODE01" in result.detail


def test_deleted_nodes_are_detected():
    cube = FakeCube()
    wid = make(cube, [running(1), running(1, total=1)])   # total shrinks to 1 of 3
    result, _ = wait(cube, wid)
    assert result.outcome is Outcome.NODES_DELETED


def test_deleted_workflow_is_detected():
    cube = FakeCube()
    wid = make(cube, [running(1)])
    cube.deleted.add(wid)
    result, _ = wait(cube, wid)
    assert result.outcome is Outcome.NODES_DELETED


def test_timeout_is_reported_not_raised():
    cube = FakeCube()
    wid = make(cube, [running(1)])
    result, clock = wait(cube, wid, poll_interval=60, timeout=300)
    assert result.outcome is Outcome.TIMED_OUT and clock.now >= 300


def test_a_few_flaky_polls_are_tolerated():
    cube = FakeCube()
    wid = make(cube, [done()])
    cube.poll_failures = 3
    result, _ = wait(cube, wid, max_poll_failures=5)
    assert result.outcome is Outcome.SUCCEEDED


def test_persistent_poll_failure_raises():
    cube = FakeCube()
    wid = make(cube, [done()])
    cube.poll_failures = 99
    with pytest.raises(TransientError):
        wait(cube, wid, max_poll_failures=3)
