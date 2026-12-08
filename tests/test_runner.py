
import pytest

from orchestrate.cache import ResultCache, load_previous
from orchestrate.errors import PermanentError
from orchestrate.pipelines import apply_overrides
from orchestrate.rows import Job, find_csvs, load_jobs, read_rows
from orchestrate.runner import Orchestrator, RunnerConfig
from orchestrate.state import JobRecord, JobStatus, RunState, load_records, write_results_csv

from .fakes import NODES, FakeClock, FakeCube, done, errored, running


def jobs(n=1):
    return [Job(key=f"k{i}", index=i, label=f"row {i}",
                overrides={"PACS-query": {"PACSdirective": f"row-{i}"}}) for i in range(n)]


def make(cube, previous=None, tmp_path=None, **cfg):
    clock = FakeClock()
    config = RunnerConfig(pipeline_name="good-pipeline", previous_id=1, max_threads=1,
                          backoff_base=1, poll_interval=5, **cfg)
    state = RunState(tmp_path / "run_state.json" if tmp_path else None, records=previous,
                     save_interval=0)
    cache = ResultCache(previous or {}, cube)
    orch = Orchestrator(cube, config, state, cache, sleep=clock.sleep,
                        clock=clock.monotonic, jitter=lambda d: d)
    return orch, state


def status(summary):
    return [r.status for r in summary.records]


# --------------------------------------------------------------------- run / record
def test_happy_path_records_workflow_and_leaf(tmp_path):
    cube = FakeCube()
    orch, state = make(cube, tmp_path=tmp_path)
    summary = orch.run(jobs(2))
    assert summary.ok and status(summary) == [JobStatus.SUCCEEDED] * 2
    rec = summary.records[0]
    assert rec.workflow_id in cube.workflows and rec.leaf_node_id == rec.workflow_id * 10
    assert len(load_records(tmp_path / "run_state.json")) == 2


def test_overrides_reach_the_posted_payload_without_touching_the_cached_definition():
    cube = FakeCube()
    orch, _ = make(cube)
    orch.run(jobs(2))
    posted = {w["nodes_info"][0]["plugin_parameter_defaults"][0]["default"]
              for w in cube.workflows.values()}
    assert posted == {"row-0", "row-1"}
    assert NODES[0]["plugin_parameter_defaults"][0]["default"] is None  # shared copy untouched


# --------------------------------------------------------------------- recovery
def test_failed_workflow_is_resubmitted_once_then_succeeds():
    cube = FakeCube(workflow_script=[[running(1), errored()], [done()]])
    orch, _ = make(cube, max_workflow_attempts=2)
    summary = orch.run(jobs())
    rec = summary.records[0]
    assert rec.status is JobStatus.SUCCEEDED and rec.attempts == 2 and cube.posts == 2


def test_failure_after_all_attempts_is_recorded_with_diagnosis():
    cube = FakeCube(workflow_script=[[errored()], [errored()]])
    orch, _ = make(cube, max_workflow_attempts=2)
    rec = orch.run(jobs()).records[0]
    assert rec.status is JobStatus.FAILED and rec.attempts == 2
    assert rec.error_class == "INFRASTRUCTURE" and "PACS-retrieve" in rec.message


def test_timed_out_job_is_not_resubmitted():
    cube = FakeCube(workflow_script=[[running(1)]])
    orch, _ = make(cube, max_workflow_attempts=3, timeout=30)
    rec = orch.run(jobs()).records[0]
    assert rec.status is JobStatus.TIMED_OUT and cube.posts == 1


def test_transient_scheduling_errors_are_absorbed():
    cube = FakeCube(post_script=["timeout_landed", "ok"])
    orch, _ = make(cube)
    summary = orch.run(jobs(2))
    assert summary.ok and cube.posts == 2 and len(cube.workflows) == 2  # no duplicates


def test_permanent_error_fails_only_that_job():
    cube = FakeCube(post_script=["permanent", "ok"])
    orch, _ = make(cube)
    summary = orch.run(jobs(2))
    assert status(summary) == [JobStatus.FAILED, JobStatus.SUCCEEDED]
    assert summary.records[0].error_class == "PermanentError"
    assert not summary.ok and len(summary.problems) == 1


def test_unknown_pipeline_fails_cleanly():
    cube = FakeCube()
    orch, _ = make(cube)
    orch._cfg.pipeline_name = "bad"
    rec = orch.run(jobs()).records[0]
    assert rec.status is JobStatus.FAILED and "no pipeline" in rec.message


def test_unexpected_exception_does_not_kill_the_run():
    cube = FakeCube()
    cube.get_leaf_node = lambda wid: 1 / 0
    orch, _ = make(cube)
    rec = orch.run(jobs()).records[0]
    assert rec.status is JobStatus.FAILED and rec.error_class == "ZeroDivisionError"


def test_fail_fast_stops_starting_new_jobs():
    cube = FakeCube(post_script=["permanent"])
    orch, _ = make(cube, fail_fast=True)
    assert status(orch.run(jobs(3))) == [JobStatus.FAILED, JobStatus.NOT_RUN, JobStatus.NOT_RUN]


def test_parallel_run_still_submits_serially_and_completes():
    cube = FakeCube()
    orch, _ = make(cube)
    orch._cfg.max_threads = 4
    summary = orch.run(jobs(12))
    assert summary.ok and cube.posts == 12 and len(cube.workflows) == 12


# --------------------------------------------------------------------- cache
def ok_record(cube, key="k0"):
    wid = cube._create(1, [])
    return JobRecord(key=key, index=0, status=JobStatus.SUCCEEDED, workflow_id=wid,
                     leaf_node_id=wid * 10, expected_jobs=3)


def test_previous_success_is_reused_without_submitting():
    cube = FakeCube()
    prev = {"k0": ok_record(cube)}
    orch, _ = make(cube, previous=prev)
    rec = orch.run(jobs()).records[0]
    assert rec.status is JobStatus.CACHED and rec.workflow_id == prev["k0"].workflow_id
    assert cube.posts == 0 and cube.pipeline_lookups == 0


def test_cache_is_not_trusted_if_the_workflow_was_deleted():
    cube = FakeCube()
    prev = {"k0": ok_record(cube)}
    cube.deleted.add(prev["k0"].workflow_id)
    orch, _ = make(cube, previous=prev)
    assert orch.run(jobs()).records[0].status is JobStatus.SUCCEEDED and cube.posts == 1


def test_cache_is_not_trusted_if_nodes_were_deleted():
    cube = FakeCube()
    prev = {"k0": ok_record(cube)}
    cube.workflows[prev["k0"].workflow_id]["script"] = [running(1, total=1)]
    orch, _ = make(cube, previous=prev)
    assert orch.run(jobs()).records[0].status is JobStatus.SUCCEEDED and cube.posts == 1


def test_failed_previous_records_are_rerun_but_successes_are_kept():
    cube = FakeCube()
    prev = {"k0": ok_record(cube, "k0"),
            "k1": JobRecord(key="k1", status=JobStatus.FAILED, workflow_id=1)}
    orch, _ = make(cube, previous=prev)
    summary = orch.run(jobs(2))
    assert status(summary) == [JobStatus.CACHED, JobStatus.SUCCEEDED] and cube.posts == 1


def test_force_rerun_bypasses_the_cache():
    cube = FakeCube()
    prev = {"k0": ok_record(cube)}
    orch, _ = make(cube, previous=prev)
    orch._cache.enabled = False
    assert orch.run(jobs()).records[0].status is JobStatus.SUCCEEDED and cube.posts == 1


def test_manifest_roundtrip_through_a_child_run(tmp_path):
    cube = FakeCube()
    first, state = make(cube, tmp_path=tmp_path / "parent" / "_orchestrate")
    first.run(jobs(2))
    previous = load_previous(tmp_path / "parent")
    assert set(previous) == {"k0", "k1"}
    second, _ = make(cube, previous=previous)
    assert status(second.run(jobs(2))) == [JobStatus.CACHED] * 2 and cube.posts == 2


def test_corrupt_manifest_is_ignored(tmp_path):
    bad = tmp_path / "in" / "_orchestrate"
    bad.mkdir(parents=True)
    (bad / "run_state.json").write_text("{not json")
    assert load_previous(tmp_path / "in") == {}


def test_results_csv(tmp_path):
    write_results_csv(tmp_path / "r.csv", [JobRecord(key="a", index=1, status=JobStatus.FAILED),
                                           JobRecord(key="b", index=0)])
    lines = (tmp_path / "r.csv").read_text().splitlines()
    assert lines[0].startswith("index,key") and lines[1].startswith("0,b") and "FAILED" in lines[2]


# --------------------------------------------------------------------- csv -> jobs
def test_columns_become_per_row_overrides(tmp_path):
    f = tmp_path / "in.csv"
    f.write_text("name,PACS-query.PACSdirective,PACS-query.src_ip\n"
                 "a,{\"x\": 1},\nb,{\"x\": 2},9.9.9.9\n")
    out = load_jobs([f], {"PACS-query": {"src_ip": "static"}}, {"p": 1})
    assert out[0].overrides == {"PACS-query": {"src_ip": "static", "PACSdirective": '{"x": 1}'}}
    assert out[1].overrides["PACS-query"]["src_ip"] == "9.9.9.9"  # row beats static
    assert out[0].key != out[1].key and out[0].label == "name=a, PACS-query.PACSdirective={\"x\": 1}, PACS-query.src_ip="


def test_identical_rows_get_distinct_keys(tmp_path):
    f = tmp_path / "in.csv"
    f.write_text("a\n1\n1\n")
    keys = [j.key for j in load_jobs([f], {}, {})]
    assert len(set(keys)) == 2


def test_key_is_stable_and_depends_on_fingerprint(tmp_path):
    f = tmp_path / "in.csv"
    f.write_text("a\n1\n")
    assert load_jobs([f], {}, {"p": 1})[0].key == load_jobs([f], {}, {"p": 1})[0].key
    assert load_jobs([f], {}, {"p": 1})[0].key != load_jobs([f], {}, {"p": 2})[0].key


def test_bad_bytes_and_ragged_rows_give_actionable_errors(tmp_path):
    f = tmp_path / "bad.csv"
    f.write_bytes(b"a,b\n1,caf\xe9\n")
    with pytest.raises(PermanentError, match="UTF-8"):
        read_rows(f)
    g = tmp_path / "ragged.csv"
    g.write_text("a,b\n1,2,3\n")
    with pytest.raises(PermanentError, match="line 2"):
        read_rows(g)


def test_find_csvs_skips_our_own_work_dir(tmp_path):
    (tmp_path / "_orchestrate").mkdir()
    (tmp_path / "_orchestrate" / "results.csv").write_text("x\n")
    (tmp_path / "in.csv").write_text("a\n1\n")
    assert [p.name for p in find_csvs(tmp_path, "**/*.csv")] == ["in.csv"]


def test_overrides_fail_fast_on_typos():
    with pytest.raises(PermanentError, match="no piping titled"):
        apply_overrides([dict(n) for n in NODES], {"PACS-qeury": {"x": 1}})
    nodes = [{"title": "A", "plugin_parameter_defaults": [{"name": "p", "default": None}]}]
    with pytest.raises(PermanentError, match="no parameter"):
        apply_overrides(nodes, {"A": {"q": 1}})
