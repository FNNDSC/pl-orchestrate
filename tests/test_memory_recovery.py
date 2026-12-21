import json

import pytest

from orchestrate.cache import ResultCache
from orchestrate.diagnosis import Cause, classify, OOM_PATTERNS
from orchestrate.errors import PermanentError, TransientError
from orchestrate.memory import next_memory, to_mi
from orchestrate.pipelines import apply_resources, base_title, tagged_title
from orchestrate.rows import Job
from orchestrate.runner import Orchestrator, RunnerConfig
from orchestrate.state import JobStatus, RunState

from .fakes import (NODES, PIPINGS, FakeClock, FakeCube, done, earlier_workflow, errored,
                    failed_node, oom_node, row_key, running)

TITLE = "verify-registration"


# ------------------------------------------------------------------ memory arithmetic
def test_to_mi_accepts_every_cube_spelling():
    assert to_mi(2048) == 2048 and to_mi("2048") == 2048
    assert to_mi("512Mi") == 512 and to_mi("2Gi") == 2048 and to_mi(None) is None


@pytest.mark.parametrize("bad", ["lots", "2GB", "0", "-5Mi", True])
def test_to_mi_rejects_nonsense(bad):
    with pytest.raises(PermanentError):
        to_mi(bad)


def test_next_memory_grows_rounds_and_respects_the_cap():
    assert next_memory(2048, 1.5, 512, None) == 3072
    assert next_memory(100, 1.5, 512, None) == 768          # step beats factor, rounds up
    assert next_memory(2048, 1.5, 512, 2560) == 2560        # capped
    assert next_memory(2048, 1.5, 512, 2048) is None        # no room left
    assert next_memory(3000, 1.0, 1, None) == 3072          # always lands on a 256Mi multiple


# ------------------------------------------------------------------ classification
@pytest.mark.parametrize("name,line", [
    ("OOMKilled", "...\nOOMKilled"),
    ("out of memory", "fatal: Out of memory: killed process 17"),
    ("MemoryError", "Traceback...\nMemoryError"),
    ("cannot allocate memory", "OSError: [Errno 12] Cannot allocate memory"),
    ("bad_alloc", "terminate called after throwing std::bad_alloc"),
    ("exit code 137", "container exited with code 137"),
])
def test_every_oom_signal_is_recognised(name, line):
    d = classify([failed_node(logs=line)])
    assert d.cause is Cause.OUT_OF_MEMORY and name in d.evidence
    assert d.node_title == TITLE and d.memory_limit_mi == 2048
    assert name in [n for n, _ in OOM_PATTERNS]


def test_ordinary_text_is_not_mistaken_for_oom():
    logs = "loaded 12 series\nwarning: memory usage 61%\nValueError: bad tag"
    assert classify([failed_node(logs=logs)]).cause is Cause.APPLICATION_ERROR


def test_summary_may_arrive_as_a_json_string():
    node = failed_node(logs="OOMKilled")
    node["summary"] = json.dumps(node["summary"])
    assert classify([node]).cause is Cause.OUT_OF_MEMORY


def test_the_oom_node_wins_over_collateral_cancelled_and_other_failures():
    nodes = [failed_node("PACS-query", status="cancelled", code="CODE01", node_id=1),
             failed_node("PACS-retrieve", logs="ValueError", node_id=2),
             oom_node(node_id=3)]
    d = classify(nodes)
    assert d.cause is Cause.OUT_OF_MEMORY and d.node_id == 3


@pytest.mark.parametrize("code,cause", [("CODE13", Cause.TIMEOUT),
                                        ("CODE01", Cause.INFRASTRUCTURE),
                                        ("CODE18", Cause.INFRASTRUCTURE),
                                        ("", Cause.APPLICATION_ERROR)])
def test_non_memory_causes(code, cause):
    assert classify([failed_node(logs="x", code=code)]).cause is cause


def test_nothing_to_go_on_is_unknown():
    assert classify([]).cause is Cause.UNKNOWN
    assert classify([failed_node(status="started", logs="x")]).cause is Cause.UNKNOWN


def test_evidence_never_contains_log_text():
    d = classify([failed_node(logs="patient 021345 processing series 4/9\nOOMKilled")])
    assert "021345" not in json.dumps(d.to_dict()) and "series" not in d.evidence


# ------------------------------------------------------------------ resources in nodes_info
def test_apply_resources_sets_memory_and_creates_missing_nodes():
    nodes = [dict(n) for n in NODES if n["title"] != "PACS-query"]   # no node for PACS-query
    apply_resources(nodes, {TITLE: 3072, "PACS-query": 1500}, PIPINGS)
    by = {n["title"]: n for n in nodes}
    assert by[TITLE]["memory_limit"] == 3072
    assert by["PACS-query"] == {"piping_id": 1, "title": "PACS-query",
                                "plugin_parameter_defaults": [], "memory_limit": 1500}
    with pytest.raises(PermanentError, match="no piping titled"):
        apply_resources(nodes, {"nope": 1024}, PIPINGS)


# ------------------------------------------------------------------ the recovery loop
def make(cube, diagnoser=None, **cfg):
    clock = FakeClock()
    config = RunnerConfig(pipeline_name="good-pipeline", previous_id=1, max_threads=1,
                          backoff_base=1, poll_interval=5, **cfg)
    state = RunState(None)
    orch = Orchestrator(cube, config, state, ResultCache(cube, 1),
                        diagnoser=diagnoser, sleep=clock.sleep, clock=clock.monotonic,
                        jitter=lambda d: d)
    return orch


def one_job():
    return [Job(key=row_key(), index=0, label="row 0")]


def posted_memory(cube):
    """{workflow id: {piping title: memory_limit or None}} as actually POSTed."""
    return {wid: {base_title(n["title"]): n.get("memory_limit") for n in w["nodes_info"]}
            for wid, w in cube.workflows.items()}


def fails_then_succeeds(*failures):
    """A cube whose first len(failures) workflows fail and whose next one succeeds."""
    cube = FakeCube(workflow_script=[[errored()]] * len(failures) + [[done()]])
    cube.failure_script = [list(f) for f in failures]
    return cube


def test_oom_raises_that_nodes_memory_and_reruns_automatically():
    cube = fails_then_succeeds([oom_node(memory=2048)])
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]   # no ordinary retries
    assert rec.status is JobStatus.SUCCEEDED and rec.attempts == 2
    first, second = (posted_memory(cube)[w] for w in sorted(cube.workflows))
    assert first[TITLE] is None and second[TITLE] == 3072
    assert second["PACS-query"] is None                      # only the failing node changes
    assert rec.resources == {TITLE: 3072} and "2048Mi -> 3072Mi" in rec.message


def test_it_keeps_raising_until_it_fits():
    cube = fails_then_succeeds([oom_node(memory=2048)], [oom_node(memory=3072)])
    rec = make(cube).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and rec.attempts == 3
    assert [posted_memory(cube)[w][TITLE] for w in sorted(cube.workflows)] == [None, 3072, 4608]


def test_it_stops_at_the_plugins_maximum_and_says_so():
    cube = fails_then_succeeds([oom_node(2048)], [oom_node(3072)], [oom_node(4096)])
    cube.limits[13] = {"max_memory_limit": 4096}
    rec = make(cube, max_memory_retries=5).run(one_job()).records[0]
    assert [posted_memory(cube)[w][TITLE] for w in sorted(cube.workflows)] == [None, 3072, 4096]
    assert rec.status is JobStatus.FAILED and rec.error_class == "OUT_OF_MEMORY"
    assert "already at the maximum allowed (4096Mi)" in rec.message
    assert len(cube.workflows) == 3                          # no pointless 4th submission


def test_the_retry_budget_for_memory_is_enforced():
    cube = fails_then_succeeds([oom_node(2048)], [oom_node(3072)])
    rec = make(cube, max_memory_retries=1).run(one_job()).records[0]
    assert rec.status is JobStatus.FAILED and rec.attempts == 2
    assert "--maxMemoryRetries" in rec.message
    assert rec.resources == {TITLE: 4608}      # remembered: the next run starts above the failure


def test_an_operator_ceiling_below_the_plugin_maximum_applies():
    cube = fails_then_succeeds([oom_node(2048)])
    cube.limits[13] = {"max_memory_limit": 16384}
    make(cube, max_memory_mi=2560).run(one_job())
    assert [posted_memory(cube)[w][TITLE] for w in sorted(cube.workflows)] == [None, 2560]


def test_a_non_memory_failure_never_touches_memory():
    cube = fails_then_succeeds([failed_node(logs="ValueError: bad tag")])
    rec = make(cube, max_workflow_attempts=2).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED
    assert all(v is None for m in posted_memory(cube).values() for v in m.values())


def test_memory_retries_and_ordinary_retries_are_budgeted_separately():
    cube = fails_then_succeeds([oom_node(2048)], [failed_node(logs="ValueError", memory=3072)])
    rec = make(cube, max_workflow_attempts=2).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and rec.attempts == 3


def test_ordinary_failures_still_give_up():
    cube = fails_then_succeeds([failed_node(logs="x")], [failed_node(logs="x")])
    rec = make(cube, max_workflow_attempts=2).run(one_job()).records[0]
    assert rec.status is JobStatus.FAILED and rec.error_class == "APPLICATION_ERROR"


def test_memory_can_be_dedicated_before_the_first_run():
    cube = FakeCube()
    make(cube, base_memory_mi={TITLE: 4096}).run(one_job())
    assert posted_memory(cube)[101][TITLE] == 4096


def test_a_rerun_starts_from_what_the_failed_workflow_of_the_row_taught():
    """No memory is carried in files: the earlier workflow is in CUBE, and its failed node
    says how much memory it had and, from its logs, that it ran out."""
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [errored()], failed=[oom_node(memory=2048)])
    rec = make(cube).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED
    assert posted_memory(cube)[102][TITLE] == 3072 and rec.resources == {TITLE: 3072}
    assert "memory 2048Mi -> 3072Mi" in rec.message


def test_deleted_nodes_are_not_diagnosed():
    cube = FakeCube(workflow_script=[[running(1), running(1, total=1)]])
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.error_class == "NODES_DELETED"


def test_log_text_never_reaches_the_record():
    cube = fails_then_succeeds([[failed_node(logs="patient 021345 series 4\nOOMKilled")][0]])
    rec = make(cube).run(one_job()).records[0]
    assert "021345" not in rec.message and "series 4" not in rec.message


# ------------------------------------------------------------------ diagnosis
def test_a_diagnoser_that_fails_outright_means_unexplained_not_a_crash():
    class Broken:
        def diagnose(self, workflow_id):
            raise TransientError("cube unreachable")

    cube = fails_then_succeeds([oom_node(2048)])
    rec = make(cube, diagnoser=Broken(), max_workflow_attempts=2).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED
    assert all(v is None for m in posted_memory(cube).values() for v in m.values())


def test_without_oom_evidence_the_errored_node_not_the_cancelled_one_is_the_cause():
    nodes = [failed_node("PACS-query", status="cancelled", code="CODE01", node_id=1),
             failed_node("PACS-retrieve", logs="ValueError", code="CODE13", node_id=2)]
    d = classify(nodes)
    assert d.cause is Cause.TIMEOUT and d.node_id == 2


def test_a_failure_of_the_first_node_is_mapped_through_its_submission_tag():
    """The first node of every workflow carries a unique tag in its instance title, so
    the title CUBE reports for it is not the piping title the memory is set by."""
    cube = fails_then_succeeds([oom_node(memory=1024, node_id=1, title=tagged_title("PACS-query", row_key(), 1))])
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and rec.attempts == 2
    first, second = (posted_memory(cube)[w] for w in sorted(cube.workflows))
    assert first["PACS-query"] is None and second["PACS-query"] == 1536
    assert rec.resources == {"PACS-query": 1536}


# ------------------------------------- what an earlier failure taught is limited to today's ceilings
def rerun_after_oom_at(mi, **cfg):
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [errored()], failed=[oom_node(memory=mi)])
    make(cube, **cfg).run(one_job())
    return posted_memory(cube)[102][TITLE]


def test_what_the_earlier_failure_taught_is_limited_to_max_memory_mi():
    assert rerun_after_oom_at(2048, max_memory_mi=2560) == 2560       # 3072 wanted


def test_what_the_earlier_failure_taught_is_limited_to_the_plugins_maximum():
    cube = FakeCube()
    cube.limits[13] = {"min_memory_limit": None, "max_memory_limit": 2560}
    earlier_workflow(cube, row_key(), 1, [errored()], failed=[oom_node(memory=2048)])
    make(cube).run(one_job())
    assert posted_memory(cube)[102][TITLE] == 2560


def test_a_row_already_at_the_ceiling_starts_with_the_defaults_not_a_value_cube_would_reject():
    assert rerun_after_oom_at(4096, max_memory_mi=4096) is None


def test_an_earlier_failure_that_was_not_memory_changes_no_memory():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [errored()], failed=[failed_node(logs="ValueError: x")])
    make(cube).run(one_job())
    assert posted_memory(cube)[102][TITLE] is None


def test_a_row_that_failed_for_memory_in_two_runs_keeps_climbing():
    cube = FakeCube(workflow_script=[[errored()], [done()]])
    earlier_workflow(cube, row_key(), 1, [errored()], failed=[oom_node(memory=1024)])
    cube.failure_script = [[oom_node(memory=1536)]]
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED
    assert [posted_memory(cube)[w][TITLE] for w in (102, 103)] == [1536, 2304]


# ------------------------------------------------ a CUBE that ignores memory_limit is noticed
def test_a_cube_that_ignores_memory_limit_fails_the_row_with_the_reason_instead_of_looping():
    """CUBE before 6.12.0 accepts memory_limit in nodes_info and ignores it: the node runs
    at its old size and fails again, however often the plugin 'raises' memory."""
    cube = fails_then_succeeds([oom_node(memory=1024)], [oom_node(memory=1024)])
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.status is JobStatus.FAILED and rec.error_class == "MEMORY_NOT_APPLIED"
    assert "1024Mi although 1536Mi was requested" in rec.message and "6.12.0" in rec.message
    assert cube.posts == 2          # raised once, then stopped; not run again at the same size


def test_a_cube_that_applies_memory_limit_is_not_mistaken_for_one_that_ignores_it():
    cube = fails_then_succeeds([oom_node(memory=1024)], [oom_node(memory=1536)])
    rec = make(cube, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 3


def test_memory_given_up_front_is_checked_the_same_way():
    cube = fails_then_succeeds([oom_node(memory=2048)])
    rec = make(cube, base_memory_mi={TITLE: 4096}).run(one_job()).records[0]
    assert rec.error_class == "MEMORY_NOT_APPLIED" and "2048Mi although 4096Mi" in rec.message


def test_a_resumed_workflow_is_not_checked_for_memory_it_was_never_asked_for():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [running(1), errored()], failed=[oom_node(memory=1024)])
    cube.workflow_script = [[done()]]
    rec = make(cube, base_memory_mi={TITLE: 4096}).run(one_job()).records[0]
    assert rec.error_class != "MEMORY_NOT_APPLIED"


def test_a_node_that_ran_with_more_memory_than_requested_is_not_an_error():
    """A plugin minimum above the request, or a cluster default, can give a node more."""
    cube = fails_then_succeeds([oom_node(memory=4096)])
    rec = make(cube, base_memory_mi={TITLE: 2048}, max_workflow_attempts=1).run(one_job()).records[0]
    assert rec.error_class != "MEMORY_NOT_APPLIED"
