import json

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


# ---------------------------------------------------------------- bulk query/retrieve CSV as it is
TUTORIAL_CSV = (
    "Folder name\tSearch_PatientID\tSearch_StudyDate\tSearch_Modality\tDicom path\t"
    "Dicom anonymized path\tNifti path\tstatus\n"
    "sub-MAP-CGYP-ses06\tPATIENT_001\t20261216\tOT\t/p/not_anon/sub-MAP-CGYP-ses06\t"
    "/p/anon/sub-MAP-CGYP-ses06\t/p/nifti/sub-MAP-CGYP-ses06\t\n"
    "sub-MAP-N1AU-ses74\tPATIENT_002\t20261216\tOT\t/p/not_anon/sub-MAP-N1AU-ses74\t"
    "/p/anon/sub-MAP-N1AU-ses74\t/p/nifti/sub-MAP-N1AU-ses74\t\n"
    "sub-MAP-25AC-ses16\tPATIENT_001\t20261216\tOT\t/p/not_anon/sub-MAP-25AC-ses16\t"
    "/p/anon/sub-MAP-25AC-ses16\t/p/nifti/sub-MAP-25AC-ses16\t\n"
    "sub-MAP-WYGV-ses39\tPATIENT_002\t20261216\tOT\t/p/not_anon/sub-MAP-WYGV-ses39\t"
    "/p/anon/sub-MAP-WYGV-ses39\t/p/nifti/sub-MAP-WYGV-ses39\t\n")


def tutorial_file(tmp_path, text=TUTORIAL_CSV, name="bulk.csv"):
    f = tmp_path / name
    f.write_text(text)
    return f


def test_tab_separated_files_are_split_into_columns(tmp_path):
    rows = read_rows(tutorial_file(tmp_path))
    assert len(rows) == 4 and rows[0]["Search_PatientID"] == "PATIENT_001"
    assert rows[1]["Folder name"] == "sub-MAP-N1AU-ses74" and rows[0]["status"] == ""


@pytest.mark.parametrize("sep", [",", ";"])
def test_comma_and_semicolon_files_still_split(tmp_path, sep):
    f = tmp_path / "x.csv"
    f.write_text(f"a{sep}b\n1{sep}2\n")
    assert read_rows(f) == [{"a": "1", "b": "2"}]


def test_search_columns_become_one_json_directive_per_row(tmp_path):
    jobs = load_jobs([tutorial_file(tmp_path)], {}, {}, search_param="PACS-query.PACSdirective")
    assert len(jobs) == 4
    directive = json.loads(jobs[1].overrides["PACS-query"]["PACSdirective"])
    assert directive == {"PatientID": "PATIENT_002", "StudyDate": "20261216", "Modality": "OT"}
    assert set(jobs[0].overrides) == {"PACS-query"}          # nothing else is touched


def test_blank_search_cells_do_not_filter_and_patterns_pass_through(tmp_path):
    f = tutorial_file(tmp_path, "Search_PatientID,Search_Modality,Search_SeriesDescription\n"
                                "021345,,*sag t1*\n")
    job = load_jobs([f], {}, {}, search_param="Q.directive")[0]
    assert json.loads(job.overrides["Q"]["directive"]) == {"PatientID": "021345",
                                                           "SeriesDescription": "*sag t1*"}


def test_a_row_with_every_search_cell_blank_is_refused_not_run_unfiltered(tmp_path):
    f = tutorial_file(tmp_path, "Search_PatientID,Search_Modality\n1,MR\n,\n")
    with pytest.raises(PermanentError, match="line 3: every Search_ column is blank"):
        load_jobs([f], {}, {}, search_param="Q.directive")


def test_rows_marked_in_the_status_column_are_skipped(tmp_path):
    text = TUTORIAL_CSV.splitlines()
    text[2] += "x"                                             # mark the second data row
    f = tutorial_file(tmp_path, "\n".join(text) + "\n")
    jobs = load_jobs([f], {}, {}, search_param="Q.d", skip_column="status")
    assert [j.label.split(",")[0] for j in jobs] == [
        "Folder name=sub-MAP-CGYP-ses06", "Folder name=sub-MAP-25AC-ses16",
        "Folder name=sub-MAP-WYGV-ses39"]
    assert [j.index for j in jobs] == [0, 1, 2]


def test_column_map_sends_path_columns_to_their_parameters(tmp_path):
    cmap = {"Dicom path": "PACS-retrieve.dicomPath", "Nifti path": "Convert.outputPath"}
    job = load_jobs([tutorial_file(tmp_path)], {}, {}, column_map=cmap)[0]
    assert job.overrides == {"PACS-retrieve": {"dicomPath": "/p/not_anon/sub-MAP-CGYP-ses06"},
                             "Convert": {"outputPath": "/p/nifti/sub-MAP-CGYP-ses06"}}


def test_without_the_options_search_columns_stay_identity_only(tmp_path):
    jobs = load_jobs([tutorial_file(tmp_path)], {}, {})
    assert len(jobs) == 4 and all(j.overrides == {} for j in jobs)


@pytest.mark.parametrize("bad", ["PACSdirective", ".x", "x."])
def test_a_search_target_must_name_a_piping_and_a_parameter(tmp_path, bad):
    with pytest.raises(PermanentError, match="must look like"):
        load_jobs([tutorial_file(tmp_path)], {}, {}, search_param=bad)
