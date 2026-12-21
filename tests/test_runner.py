import json

import pytest

from orchestrate.cache import ResultCache
from orchestrate.errors import PermanentError
from orchestrate.pipelines import apply_overrides, parse_tag
from orchestrate.rows import Job, find_csvs, load_jobs, read_rows
from orchestrate.runner import Orchestrator, RunnerConfig
from orchestrate.state import JobRecord, JobStatus, RunState, load_records, write_results_csv

from .fakes import (NODES, FakeClock, FakeCube, done, earlier_workflow, errored, row_key,
                    running, titles)


def jobs(n=1):
    return [Job(key=row_key(i), index=i, label=f"row {i}",
                overrides={"PACS-query": {"PACSdirective": f"row-{i}"}}) for i in range(n)]


def make(cube, tmp_path=None, **cfg):
    clock = FakeClock()
    config = RunnerConfig(pipeline_name="good-pipeline", previous_id=1, max_threads=1,
                          backoff_base=1, poll_interval=5, **cfg)
    state = RunState(tmp_path / "run_state.json" if tmp_path else None, save_interval=0)
    cache = ResultCache(cube, 1)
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
def attempts_of(cube, key):
    return sorted(parse_tag(t)[1] for t in titles(cube).values() if parse_tag(t)
                  and parse_tag(t)[0] == key)


def test_a_row_finished_in_an_earlier_run_is_reused_without_submitting():
    cube = FakeCube()
    wid = earlier_workflow(cube, row_key(), 1, [done()])
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.CACHED and rec.workflow_id == wid
    assert rec.leaf_node_id == wid * 10 and cube.posts == 0


def test_the_workflows_of_other_rows_and_other_anchors_are_not_this_rows_work():
    cube = FakeCube()
    earlier_workflow(cube, row_key(1), 1, [done()])               # another row
    earlier_workflow(cube, row_key(0), 1, [done()], anchor=2)     # another data node
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1


def test_a_deleted_workflow_is_not_trusted_and_the_row_runs_again_as_the_next_attempt():
    cube = FakeCube()
    wid = earlier_workflow(cube, row_key(), 1, [done()])
    cube.deleted.add(wid)
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1


def test_a_workflow_that_lost_nodes_is_not_trusted():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [running(1, total=1)])
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1 and rec.attempts == 1


def test_failed_rows_run_again_and_finished_ones_are_kept():
    cube = FakeCube()
    earlier_workflow(cube, row_key(0), 1, [done()])
    earlier_workflow(cube, row_key(1), 1, [errored()])
    summary = make(cube)[0].run(jobs(2))
    assert status(summary) == [JobStatus.CACHED, JobStatus.SUCCEEDED] and cube.posts == 1


def test_every_workflow_of_a_row_gets_the_next_attempt_number_in_any_run():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [errored()])
    earlier_workflow(cube, row_key(), 2, [errored()])
    make(cube)[0].run(jobs())
    assert attempts_of(cube, row_key()) == [1, 2, 3]


def test_the_newest_attempt_decides():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [done()])       # an older success
    earlier_workflow(cube, row_key(), 2, [errored()])    # the newest failed
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1


def test_force_rerun_submits_even_when_a_workflow_finished_with_a_new_attempt_number():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [done()])
    orch, _ = make(cube)
    orch._cache.enabled = False
    assert orch.run(jobs()).records[0].status is JobStatus.SUCCEEDED and cube.posts == 1
    assert attempts_of(cube, row_key()) == [1, 2]


def test_a_second_run_on_the_same_data_node_finds_the_first_runs_work():
    cube = FakeCube(workflow_script=[[errored()], [done()]])
    make(cube, max_workflow_attempts=1)[0].run(jobs(2))       # row 0 fails, row 1 succeeds
    assert cube.posts == 2
    second = make(cube)[0].run(jobs(2))
    assert status(second) == [JobStatus.SUCCEEDED, JobStatus.CACHED] and cube.posts == 3
    assert attempts_of(cube, row_key(0)) == [1, 2]


def test_a_run_attached_to_another_node_does_not_see_earlier_work_and_starts_again():
    """A re-run as a child of the earlier orchestrate node is not the documented way: CUBE
    cancels such a child after a failure. Attached anywhere else, earlier work is not found."""
    cube = FakeCube()
    make(cube)[0].run(jobs())
    config = make(cube)[0]
    config._cfg.previous_id = 99
    config._cache._previous_id = 99
    assert config.run(jobs()).records[0].status is JobStatus.SUCCEEDED and cube.posts == 2


def test_manifest_records_the_run_but_is_not_how_earlier_work_is_found(tmp_path):
    cube = FakeCube()
    orch, _ = make(cube, tmp_path=tmp_path / "_orchestrate")
    orch.run(jobs(2))
    assert set(load_records(tmp_path / "_orchestrate" / "run_state.json")) == {row_key(0), row_key(1)}
    assert status(make(cube)[0].run(jobs(2))) == [JobStatus.CACHED] * 2     # no manifest given


def test_a_corrupt_manifest_is_ignored(tmp_path):
    bad = tmp_path / "run_state.json"
    bad.write_text("{not json")
    assert load_records(bad) == {}


def test_the_manifest_is_written_the_moment_a_workflow_id_is_recorded(tmp_path):
    """Rows submitted together used to reach disk only once every 2 seconds; a process
    killed in between lost track of running workflows."""
    path = tmp_path / "run_state.json"
    state = RunState(path, save_interval=3600)
    state.update(JobRecord(key="a", index=0))                           # first write
    for i, wid in enumerate((11, 12, 13), start=1):
        state.update(JobRecord(key=f"k{i}", index=i, status=JobStatus.RUNNING, workflow_id=wid))
        assert {r.workflow_id for r in load_records(path).values()} >= set(range(11, 11 + i))


def test_other_updates_stay_throttled(tmp_path):
    path = tmp_path / "run_state.json"
    state = RunState(path, save_interval=3600)
    state.update(JobRecord(key="a", index=0, workflow_id=5))
    state.update(JobRecord(key="a", index=0, workflow_id=5, message="progress"))
    assert load_records(path)["a"].message == ""        # not rewritten for a plain update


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
    f = tutorial_file(tmp_path, "Search_PatientID,Search_Modality,Folder\n1,MR,a\n,,b\n")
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


# ------------------------------------------------- re-runs resume what is still running
@pytest.mark.parametrize("script", [[running(1), running(2), done()], [running(1), done()]])
def test_a_workflow_that_is_still_running_is_resumed_not_submitted_again(script):
    """The earlier run timed out, was killed or lost contact, but the workflow itself is
    fine. Posting another would repeat the PACS retrieve and write results twice."""
    cube = FakeCube()
    wid = earlier_workflow(cube, row_key(), 1, script)
    cube.workflows[wid]["script"] = [running(1)] + script       # still running when looked at
    rec = make(cube)[0].run(jobs()).records[0]
    assert cube.posts == 0 and len(cube.workflows) == 1
    assert rec.status is JobStatus.SUCCEEDED and rec.workflow_id == wid
    assert "resumed workflow" in rec.message and rec.leaf_node_id == wid * 10


def test_a_resumed_workflow_gets_a_fresh_time_budget_and_can_time_out_again():
    cube = FakeCube()
    wid = earlier_workflow(cube, row_key(), 1, [running(1)])
    rec = make(cube, timeout=30)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.TIMED_OUT and cube.posts == 0 and rec.workflow_id == wid


def test_a_resumed_workflow_that_then_fails_is_recovered_as_the_next_attempt():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [running(1), errored()])
    cube.workflow_script = [[done()]]
    rec = make(cube, max_workflow_attempts=2)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1 and rec.attempts == 2
    assert attempts_of(cube, row_key()) == [1, 2]


def test_a_row_the_earlier_run_gave_up_on_but_that_finished_since_is_reused():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [done()])       # e.g. the run had timed out waiting
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.CACHED and cube.posts == 0


@pytest.mark.parametrize("script", [[errored()], [running(1, total=1)]], ids=["failed", "nodes-deleted"])
def test_a_workflow_that_failed_or_lost_nodes_is_submitted_again(script):
    cube = FakeCube()
    wid = earlier_workflow(cube, row_key(), 1, script)
    cube.workflow_script = [[done()]]
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 1 and rec.workflow_id != wid
    assert rec.attempts == 1 and "resumed" not in rec.message   # never waited on the old one


def test_a_transient_error_while_reading_the_old_workflow_does_not_resubmit():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [running(1)])
    cube.poll_failures = 99
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.FAILED and cube.posts == 0


def test_a_transient_error_while_listing_earlier_work_does_not_resubmit():
    cube = FakeCube()
    earlier_workflow(cube, row_key(), 1, [running(1)])
    cube.list_failures = 99
    rec = make(cube)[0].run(jobs()).records[0]
    assert rec.status is JobStatus.FAILED and cube.posts == 0


# ------------------------------------------- the cache key follows what the row resolves to
def write_csv(tmp_path, text="Folder name,Search_PatientID,Dicom path\nf1,P1,/neuro/a\n"):
    p = tmp_path / "in.csv"
    p.write_text(text)
    return p


def keys(tmp_path, **kw):
    return [j.key for j in load_jobs([write_csv(tmp_path)], {}, {"pipeline": "p"}, **kw)]


def test_changing_a_mapping_option_changes_the_key(tmp_path):
    plain = keys(tmp_path)
    with_search = keys(tmp_path, search_param="PACS-query.PACSdirective")
    with_map = keys(tmp_path, column_map={"Dicom path": "PACS-retrieve.inputJSONfile"})
    other_map = keys(tmp_path, column_map={"Dicom path": "PACS-retrieve.other"})
    assert len({plain[0], with_search[0], with_map[0], other_map[0]}) == 4


def test_the_same_options_give_the_same_key_so_caching_still_works(tmp_path):
    kw = dict(search_param="PACS-query.PACSdirective",
              column_map={"Dicom path": "PACS-retrieve.inputJSONfile"})
    assert keys(tmp_path, **kw) == keys(tmp_path, **kw)


def test_rerunning_with_the_search_option_that_was_forgotten_is_not_reported_as_cached(tmp_path):
    cube = FakeCube()
    first = load_jobs([write_csv(tmp_path)], {}, {"pipeline": "p"})
    orch, _ = make(cube)
    orch.run(first)
    second = load_jobs([write_csv(tmp_path)], {}, {"pipeline": "p"},
                       search_param="PACS-query.PACSdirective")
    orch2, _ = make(cube)
    rec = orch2.run(second).records[0]
    assert rec.status is JobStatus.SUCCEEDED and cube.posts == 2


# ----------------------------------------------- typos in the mapping options fail fast
def header_of(tmp_path, text):
    return tutorial_file(tmp_path, text)


@pytest.mark.parametrize("kwargs,match", [
    ({"skip_column": "statu"}, "--skipColumn names the column 'statu'"),
    ({"column_map": {"Dicom pth": "A.b"}}, "--columnMap names the column 'Dicom pth'"),
    ({"search_param": "Q.directive"}, "no Search_<tag> column"),
])
def test_an_option_that_names_a_column_the_file_does_not_have_is_an_error(tmp_path, kwargs, match):
    f = header_of(tmp_path, "Folder,Dicom path,status\nf1,/a,\n")
    with pytest.raises(PermanentError, match=match):
        load_jobs([f], {}, {}, **kwargs)


def test_the_error_lists_the_columns_the_file_does_have(tmp_path):
    f = header_of(tmp_path, "Folder,status\nf1,\n")
    with pytest.raises(PermanentError, match=r"columns are \['Folder', 'status'\]"):
        load_jobs([f], {}, {}, skip_column="Status")


def test_correct_column_names_still_work_and_a_header_only_file_is_fine(tmp_path):
    f = header_of(tmp_path, "Folder,Dicom path,status\nf1,/a,\nf2,/b,x\n")
    jobs = load_jobs([f], {}, {}, column_map={"Dicom path": "A.b"}, skip_column="status")
    assert [j.overrides for j in jobs] == [{"A": {"b": "/a"}}]
    empty = header_of(tmp_path, "Folder,status\n")
    assert load_jobs([empty], {}, {}, skip_column="status") == []


def test_blank_rows_are_skipped_with_a_warning_not_run_and_not_an_error(tmp_path):
    """Copying from a spreadsheet often leaves ',,,' lines at the end (or in the middle)."""
    from loguru import logger
    f = header_of(tmp_path, "Folder,Dicom path\nf1,/a\n,\n  ,  \nf2,/b\n,\n")
    seen = []
    handle = logger.add(lambda m: seen.append(str(m)), format="{level} {message}")
    try:
        jobs = load_jobs([f], {}, {}, column_map={"Dicom path": "A.b"})
    finally:
        logger.remove(handle)
    assert [j.overrides for j in jobs] == [{"A": {"b": "/a"}}, {"A": {"b": "/b"}}]
    assert [j.index for j in jobs] == [0, 1]
    assert any(m.startswith("WARNING") and "skipped 3 blank row(s)" in m
               and "line 3" in m and "line 4" in m and "line 6" in m for m in seen)


def test_a_file_with_no_blank_rows_logs_no_warning(tmp_path):
    from loguru import logger
    f = header_of(tmp_path, "Folder\nf1\n")
    seen = []
    handle = logger.add(lambda m: seen.append(str(m)), format="{level} {message}")
    try:
        load_jobs([f], {}, {})
    finally:
        logger.remove(handle)
    assert not any("blank" in m for m in seen)


def test_blank_rows_do_not_change_the_keys_of_the_other_rows(tmp_path):
    a = load_jobs([header_of(tmp_path, "Folder,X\nf1,a\nf2,b\n")], {}, {})
    b = load_jobs([header_of(tmp_path, "Folder,X\nf1,a\n\n,\nf2,b\n,\n")], {}, {})
    assert [j.key for j in a] == [j.key for j in b]
