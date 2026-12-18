import copy

import pytest

from orchestrate.cube_client import PipingInfo
from orchestrate.pipelines import base_title, tag_first_node, tagged_title
from orchestrate.errors import PermanentError, TransientError
from orchestrate.monitor import Outcome, wait_for_workflow
from orchestrate.submit import WorkflowSubmitter

from .fakes import NODES as NODES2, FakeClock, FakeCube, copying, done, errored, running

NODES = [{"title": "x", "plugin_parameter_defaults": []}]


def submitter(cube, attempts=4):
    clock = FakeClock()
    return WorkflowSubmitter(cube, attempts, backoff=lambda a: 2.0 * a, sleep=clock.sleep), clock


# ----------------------------------------------------------------------- submit
def test_clean_submit_posts_once():
    cube = FakeCube()
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    assert wid in cube.workflows and cube.posts == 1


def test_transient_failure_with_nothing_created_is_retried():
    cube = FakeCube(post_script=["timeout_lost", "timeout_lost", "ok"])
    sub, clock = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    assert cube.posts == 3 and len(cube.workflows) == 1 and wid in cube.workflows
    assert clock.sleeps == [2.0, 4.0]  # backoff grows between attempts


def test_timeout_that_actually_created_the_workflow_is_adopted_not_duplicated():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    wid = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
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
    wid = sub.submit(cube.pipeline, 1, NODES2)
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
    sub.submit(cube.pipeline, 1, NODES2)
    assert cube.posts == 2


def test_first_node_gets_a_unique_title_per_submission_and_the_others_keep_theirs():
    cube = FakeCube()
    sub, _ = submitter(cube)
    a = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    b = sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    ta, tb = cube.workflows[a]["root_title"], cube.workflows[b]["root_title"]
    assert ta != tb and base_title(ta) == base_title(tb) == "PACS-query"
    titles = [n["title"] for n in cube.workflows[a]["nodes_info"]]
    assert titles[1:] == ["PACS-retrieve", "verify-registration"]


def test_a_first_node_without_parameters_is_added_to_the_request():
    pipings = {"A": PipingInfo(id=1, previous_id=None), "B": PipingInfo(id=2, previous_id=1)}
    nodes = [{"piping_id": 2, "previous_piping_id": 1, "title": "B",
              "plugin_parameter_defaults": [{"name": "x", "default": 1}]}]
    tagged, title = tag_first_node(nodes, pipings, "orch-0123abcd")
    assert title == "A [orch-0123abcd]"
    assert tagged[-1] == {"piping_id": 1, "title": title, "plugin_parameter_defaults": []}
    assert nodes[0]["title"] == "B" and len(nodes) == 1       # the input is left alone


def test_an_unidentifiable_first_node_is_a_setup_error_not_a_guess():
    pipings = {"A": PipingInfo(id=1, previous_id=None), "B": PipingInfo(id=2, previous_id=None)}
    with pytest.raises(PermanentError, match="first of the pipeline"):
        tag_first_node([], pipings, "orch-0123abcd")


def test_instance_titles_are_mapped_back_and_kept_within_cubes_length_limit():
    long = "x" * 120
    assert len(tagged_title(long, "orch-0123abcd")) == 100
    assert base_title("PACS-query [orch-0123abcd]") == "PACS-query"
    assert base_title("PACS-query") == "PACS-query" and base_title("") == ""


def test_gives_up_with_transient_error_after_max_attempts():
    cube = FakeCube(post_script=["timeout_lost"] * 4)
    sub, _ = submitter(cube, attempts=3)
    with pytest.raises(TransientError, match="3 attempts"):
        sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    assert cube.posts == 3 and not cube.workflows


def test_permanent_error_is_not_retried():
    cube = FakeCube(post_script=["permanent"])
    sub, clock = submitter(cube)
    with pytest.raises(PermanentError):
        sub.submit(cube.pipeline, 1, copy.deepcopy(NODES2))
    assert cube.posts == 1 and clock.sleeps == []


def test_cannot_verify_means_do_not_repost():
    cube = FakeCube(post_script=["timeout_landed"])
    sub, _ = submitter(cube)
    cube.list_failures = 1                 # the check after the failed POST cannot run
    with pytest.raises(TransientError):
        sub.submit(cube.pipeline, 1, NODES2)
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
