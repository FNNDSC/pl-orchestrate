import copy

import pytest

from orchestrate.cube_client import PipingInfo
from orchestrate.pipelines import (base_title, parse_tag, resolve_piping_title, tag_first_node,
                                   tagged_title)
from orchestrate.errors import PermanentError, TransientError
from orchestrate.monitor import Outcome, wait_for_workflow
from orchestrate.submit import WorkflowSubmitter

from .fakes import NODES as NODES2, FakeClock, FakeCube, copying, done, errored, row_key, running

KEY = row_key(7)

NODES = [{"title": "x", "plugin_parameter_defaults": []}]


def submitter(cube, attempts=4):
    clock = FakeClock()
    return WorkflowSubmitter(cube, attempts, backoff=lambda a: 2.0 * a, sleep=clock.sleep), clock


# ----------------------------------------------------------------------- submit
def test_clean_submit_posts_once():
    cube = FakeCube()
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert wid in cube.workflows and cube.posts == 1


def test_transient_failure_with_nothing_created_is_retried():
    cube = FakeCube(post_script=["timeout_lost", "timeout_lost", "ok"])
    sub, clock = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 3 and len(cube.workflows) == 1 and wid in cube.workflows
    assert clock.sleeps == [2.0, 4.0]  # backoff grows between attempts


def test_timeout_that_actually_created_the_workflow_is_adopted_not_duplicated():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 1                  # never re-POSTed
    assert list(cube.workflows) == [wid]    # exactly one workflow exists


def test_workflow_of_another_user_under_our_anchor_is_never_adopted():
    """CUBE lists the workflows of every user and feed. One that appears while our POST
    is timing out, even under the same anchor and of the same pipeline, is not ours."""
    cube = FakeCube(post_script=["timeout_lost"])
    original_post = cube.post_workflow

    def post_then_someone_else_creates_one(*args, **kw):
        try:
            return original_post(*args, **kw)
        finally:
            cube._create(previous_id=1, nodes_info=[], root_title="PACS-query [orch-deadbeef]")
            cube._create(previous_id=1, nodes_info=[], root_title="PACS-query")

    cube.post_workflow = post_then_someone_else_creates_one
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, NODES2, KEY, 1)
    assert cube.posts == 2                              # ours was lost, so it was re-posted
    assert cube.workflows[wid]["root_title"] not in ("", "PACS-query", "PACS-query [orch-deadbeef]")


def test_workflow_with_our_title_under_another_anchor_is_not_adopted():
    cube = FakeCube(post_script=["timeout_lost"])
    original_post = cube.post_workflow

    def post(pipeline_id, previous_id, nodes_info, title=""):
        try:
            return original_post(pipeline_id, previous_id, nodes_info, title)
        finally:
            cube._create(previous_id=999, nodes_info=nodes_info)   # same title, other feed

    cube.post_workflow = post
    sub, _ = submitter(cube)
    sub.submit(cube.pipeline, 1, NODES2, KEY, 1)
    assert cube.posts == 2


def test_the_first_node_is_titled_with_its_row_and_attempt_and_the_others_keep_theirs():
    cube = FakeCube()
    sub, _ = submitter(cube)
    a = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    b = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 2)
    ta, tb = cube.workflows[a]["root_title"], cube.workflows[b]["root_title"]
    assert parse_tag(ta) == (KEY, 1) and parse_tag(tb) == (KEY, 2)
    assert base_title(ta) == base_title(tb) == "PACS-query"
    titles = [n["title"] for n in cube.workflows[a]["nodes_info"]]
    assert titles[1:] == ["PACS-retrieve", "verify-registration"]


def test_a_post_that_lands_while_waiting_to_retry_is_found_before_posting_again():
    """A gateway that timed out can still create the workflow a few seconds later. The
    search is repeated after the backoff, right before the next POST."""
    cube = FakeCube(post_script=["timeout_lost"])
    title = tagged_title("PACS-query", KEY, 1)
    clock = FakeClock()

    def late_landing(seconds):
        clock.sleep(seconds)
        if not cube.workflows:
            cube._create(1, [], root_title=title)       # the first POST lands during the wait

    sub = WorkflowSubmitter(cube, 4, backoff=lambda a: 2.0, sleep=late_landing)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 1 and list(cube.workflows) == [wid]      # adopted, not posted again


def test_the_last_attempt_is_also_checked_before_giving_up():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube, attempts=1)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 1 and list(cube.workflows) == [wid]


def test_a_first_node_without_parameters_is_added_to_the_request():
    pipings = {"A": PipingInfo(id=1, previous_id=None), "B": PipingInfo(id=2, previous_id=1)}
    nodes = [{"piping_id": 2, "previous_piping_id": 1, "title": "B",
              "plugin_parameter_defaults": [{"name": "x", "default": 1}]}]
    tagged, title = tag_first_node(nodes, pipings, KEY, 3)
    assert title == f"A [orch-{KEY}.a3]"
    assert tagged[-1] == {"piping_id": 1, "title": title, "plugin_parameter_defaults": []}
    assert nodes[0]["title"] == "B" and len(nodes) == 1       # the input is left alone


def test_an_unidentifiable_first_node_is_a_setup_error_not_a_guess():
    pipings = {"A": PipingInfo(id=1, previous_id=None), "B": PipingInfo(id=2, previous_id=None)}
    with pytest.raises(PermanentError, match="first of the pipeline"):
        tag_first_node([], pipings, KEY, 1)


def test_titles_name_the_row_and_attempt_and_can_be_read_back():
    title = tagged_title("PACS-query", KEY, 12)
    assert title == f"PACS-query [orch-{KEY}.a12]"
    assert parse_tag(title) == (KEY, 12) and base_title(title) == "PACS-query"
    dup = tagged_title("PACS-query", KEY + "-3", 1)                      # identical rows
    assert parse_tag(dup) == (KEY + "-3", 1)
    for other in ["PACS-query", "", None, "PACS-query [orch-zzz.a1]", f"[orch-{KEY}.a1] x"]:
        assert parse_tag(other) is None and base_title(other) == (other or "")


def test_a_long_piping_title_is_cut_to_cubes_limit_and_still_maps_back_to_its_node():
    long = "x" * 120
    title = tagged_title(long, KEY, 1)
    assert len(title) == 100 and parse_tag(title) == (KEY, 1)
    pipings = {long: PipingInfo(id=1), "short": PipingInfo(id=2)}
    assert resolve_piping_title(title, pipings) == long
    assert resolve_piping_title(tagged_title("short", KEY, 1), pipings) == "short"
    assert resolve_piping_title("unknown [orch-" + KEY + ".a1]", pipings) is None


def test_a_cut_title_that_fits_two_nodes_is_not_guessed():
    a, b = "y" * 100 + "A", "y" * 100 + "B"
    pipings = {a: PipingInfo(id=1), b: PipingInfo(id=2)}
    assert resolve_piping_title(tagged_title(a, KEY, 1), pipings) is None


def test_gives_up_with_transient_error_after_max_attempts():
    cube = FakeCube(post_script=["timeout_lost"] * 4)
    sub, _ = submitter(cube, attempts=3)
    with pytest.raises(TransientError, match="3 attempts"):
        sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 3 and not cube.workflows


def test_permanent_error_is_not_retried():
    cube = FakeCube(post_script=["permanent"])
    sub, clock = submitter(cube)
    with pytest.raises(PermanentError):
        sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2), KEY, 1)
    assert cube.posts == 1 and clock.sleeps == []


def test_cannot_verify_means_do_not_repost():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    cube.list_failures = 1                 # the check after the failed POST cannot run
    with pytest.raises(TransientError):
        sub.submit(cube.pipeline, 1, NODES2, KEY, 1)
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


def test_a_node_that_is_copying_or_uploading_is_still_there():
    """Regression: CUBE also counts copying and uploading nodes. A workflow with one of
    them used to look as if a node had been deleted and was resubmitted while running."""
    cube = FakeCube()
    wid = make(cube, [copying(), copying(), done()])
    result, _ = wait(cube, wid)
    assert result.outcome is Outcome.SUCCEEDED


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
