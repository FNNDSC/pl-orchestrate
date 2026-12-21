
import json

import pytest

from orchestrate.app import (EXIT_JOBS_FAILED, EXIT_OK, EXIT_SETUP_FAILED, parser,
                             parse_static_overrides, run_plugin, summary_message)
from orchestrate.errors import PermanentError
from orchestrate.pipelines import base_title
from orchestrate.runner import RunSummary
from orchestrate.state import JobRecord, JobStatus, load_records

from .fakes import FakeCube, errored, done


def opts(**kw):
    args = ["--pipelineName", "good-pipeline", "--CUBEtoken", "t", "--pluginInstanceID", "1",
            "--pollInterval", "0", "--retryBackoff", "0", "--maxThreads", "1"]
    for k, v in kw.items():
        args += [f"--{k}"] + ([] if v is True else [str(v)])
    return parser.parse_args(args)


@pytest.fixture
def dirs(tmp_path):
    inp, out = tmp_path / "in", tmp_path / "out"
    inp.mkdir()
    out.mkdir()
    (inp / "jobs.csv").write_text("id,PACS-query.PACSdirective\nSECRET-ID-1,a\nSECRET-ID-2,b\n")
    return inp, out


def test_end_to_end_success_writes_manifest_and_results(dirs):
    inp, out = dirs
    cube = FakeCube()
    assert run_plugin(opts(), inp, out, client=cube, sleep=lambda s: None) == EXIT_OK
    assert not (out / "jobs.csv").exists()     # the input is not copied: re-runs read CUBE, not files
    assert len(load_records(out / "_orchestrate" / "run_state.json")) == 2
    assert (out / "_orchestrate" / "results.csv").read_text().count("SUCCEEDED") == 2


def test_failed_job_gives_nonzero_exit_but_still_writes_everything(dirs):
    inp, out = dirs
    cube = FakeCube(workflow_script=[[errored()], [done()]])
    code = run_plugin(opts(maxWorkflowRetries=0), inp, out, client=cube, sleep=lambda s: None)
    assert code == EXIT_JOBS_FAILED
    text = (out / "_orchestrate" / "results.csv").read_text()
    assert "FAILED" in text and "SUCCEEDED" in text


def test_rerun_on_the_same_data_node_retries_only_what_failed(dirs, tmp_path):
    """The documented re-run: add orchestrate again to the same data node. Everything it
    needs is found in CUBE, so it does not matter that the first run finished with an error
    (which makes CUBE cancel any child of that node)."""
    inp, out = dirs
    cube = FakeCube(workflow_script=[[errored()], [done()]])
    assert run_plugin(opts(maxWorkflowRetries=0), inp, out, client=cube,
                      sleep=lambda s: None) == EXIT_JOBS_FAILED
    posts_after_first = cube.posts
    out2 = tmp_path / "out2"
    out2.mkdir()
    assert run_plugin(opts(), inp, out2, client=cube, sleep=lambda s: None) == EXIT_OK
    assert cube.posts == posts_after_first + 1               # only the failed row reran
    text = (out2 / "_orchestrate" / "results.csv").read_text()
    assert "CACHED" in text and "SUCCEEDED" in text


def test_a_rerun_attached_to_another_node_does_not_find_earlier_work(dirs, tmp_path):
    inp, out = dirs
    cube = FakeCube()
    run_plugin(opts(), inp, out, client=cube, sleep=lambda s: None)
    out2 = tmp_path / "out2"
    out2.mkdir()
    assert run_plugin(opts(pluginInstanceID=2), inp, out2, client=cube,
                      sleep=lambda s: None) == EXIT_OK
    assert cube.posts == 4


def test_force_rerun_ignores_what_finished(dirs, tmp_path):
    inp, out = dirs
    cube = FakeCube()
    run_plugin(opts(), inp, out, client=cube, sleep=lambda s: None)
    out2 = tmp_path / "out2"
    out2.mkdir()
    run_plugin(opts(forceRerun=True), inp, out2, client=cube, sleep=lambda s: None)
    assert cube.posts == 4


@pytest.mark.parametrize("kw", [{"pipelineName": "nope"}, {"pipelineParams": "{not json"}])
def test_setup_errors_exit_2_before_anything_is_submitted(dirs, kw):
    inp, out = dirs
    cube = FakeCube()
    a = opts()
    for k, v in kw.items():
        setattr(a, k, v)
    assert run_plugin(a, inp, out, client=cube, sleep=lambda s: None) == EXIT_SETUP_FAILED
    assert cube.posts == 0


def test_missing_input_files_and_missing_token_are_setup_errors(dirs, monkeypatch):
    inp, out = dirs
    (inp / "jobs.csv").unlink()
    assert run_plugin(opts(), inp, out, client=FakeCube(), sleep=lambda s: None) == EXIT_SETUP_FAILED
    monkeypatch.delenv("CHRIS_USER_TOKEN", raising=False)
    a = opts()
    a.CUBEtoken = ""
    assert run_plugin(a, inp, out, client=FakeCube(), sleep=lambda s: None) == EXIT_SETUP_FAILED


def test_notification_email_contains_no_row_contents():
    recs = [JobRecord(key="abc", index=3, label="id=SECRET-ID-1", status=JobStatus.FAILED,
                      error_class="FAILED", message="node 9 (PACS-retrieve) SECRET-ID-1")]
    body = summary_message(RunSummary(recs))
    assert "SECRET" not in body and "job 3 [abc] FAILED FAILED" in body


def test_static_overrides_validation():
    assert parse_static_overrides("") == {}
    assert parse_static_overrides('{"a": {"b": 1}}') == {"a": {"b": 1}}
    for bad in ["[1]", '{"a": 1}', "nope"]:
        with pytest.raises(PermanentError):
            parse_static_overrides(bad)


# ---------------------------------------------------------------- out-of-memory recovery
from .fakes import oom_node  # noqa: E402


def oom_cube(*node_memories):
    cube = FakeCube(workflow_script=[[errored()]] * len(node_memories) + [[done()]])
    cube.failure_script = [[oom_node(m)] for m in node_memories]
    return cube


def first_posted_memory(cube, wid):
    return {n["title"]: n.get("memory_limit") for n in cube.workflows[wid]["nodes_info"]}


def test_end_to_end_oom_is_diagnosed_raised_and_rerun(dirs):
    inp, out = dirs
    cube = oom_cube(3072)
    assert run_plugin(opts(pipelineMemory='{"verify-registration": "3Gi"}', maxThreads=1),
                      inp, out, client=cube, sleep=lambda s: None) == EXIT_OK
    assert first_posted_memory(cube, 101)["verify-registration"] == 3072   # dedicated up front
    assert first_posted_memory(cube, 102)["verify-registration"] == 4608   # raised after the OOM
    results = (out / "_orchestrate" / "results.csv").read_text()
    assert results.count("SUCCEEDED") == 2 and "4608" in results


def test_memory_options_reach_the_runner(dirs):
    inp, out = dirs
    cube = oom_cube(2048)
    run_plugin(opts(memoryFactor=3.0, maxMemoryMi=5000),
               inp, out, client=cube, sleep=lambda s: None)
    assert first_posted_memory(cube, 102)["verify-registration"] == 5000   # 6144 capped at 5000


def test_a_failed_row_starts_from_what_its_failure_taught_in_the_next_run(dirs, tmp_path):
    inp, out = dirs
    cube = oom_cube(2048, 3072)           # row 0 needs two raises; with one allowed it fails
    code = run_plugin(opts(maxMemoryRetries=1, maxThreads=1),
                      inp, out, client=cube, sleep=lambda s: None)
    assert code == EXIT_JOBS_FAILED
    assert "OUT_OF_MEMORY" in (out / "_orchestrate" / "results.csv").read_text()
    posts_before = set(cube.workflows)
    out2 = tmp_path / "out2"
    out2.mkdir()
    assert run_plugin(opts(maxThreads=1), inp, out2, client=cube,
                      sleep=lambda s: None) == EXIT_OK
    new = sorted(set(cube.workflows) - posts_before)
    assert first_posted_memory(cube, new[0])["verify-registration"] == 4608   # above the failure


@pytest.mark.parametrize("raw", ['{"no-such-node": "4Gi"}', '{"verify-registration": "lots"}',
                                 "[1]", "{broken"])
def test_bad_pipeline_memory_is_a_setup_error(dirs, raw):
    inp, out = dirs
    cube = FakeCube()
    assert run_plugin(opts(pipelineMemory=raw), inp, out, client=cube,
                      sleep=lambda s: None) == EXIT_SETUP_FAILED
    assert cube.posts == 0


def test_the_tutorial_csv_runs_as_it_is_with_each_rows_own_values(tmp_path):
    inp, out = tmp_path / "in", tmp_path / "out"
    inp.mkdir()
    out.mkdir()
    rows = ["Folder name\tSearch_PatientID\tSearch_StudyDate\tSearch_Modality\tDicom path\tstatus",
            "sub-A\tPATIENT_001\t20261216\tOT\t/neuro/a\t",
            "sub-B\tPATIENT_002\t20261217\tMR\t/neuro/b\t",
            "sub-C\tPATIENT_003\t20261218\tCT\t/neuro/c\tskip"]
    (inp / "bulk.csv").write_text("\n".join(rows) + "\n")
    cube = FakeCube()
    code = run_plugin(opts(searchParam="PACS-query.PACSdirective", skipColumn="status",
                           columnMap='{"Dicom path": "PACS-retrieve.inputJSONfile"}'),
                      inp, out, client=cube, sleep=lambda s: None)
    assert code == EXIT_OK and len(cube.workflows) == 2        # the marked row never ran

    def sent(wid, title):
        node = next(n for n in cube.workflows[wid]["nodes_info"] if base_title(n["title"]) == title)
        return {d["name"]: d["default"] for d in node["plugin_parameter_defaults"]}
    first, second = sorted(cube.workflows)
    assert json.loads(sent(first, "PACS-query")["PACSdirective"]) == {
        "PatientID": "PATIENT_001", "StudyDate": "20261216", "Modality": "OT"}
    assert json.loads(sent(second, "PACS-query")["PACSdirective"]) == {
        "PatientID": "PATIENT_002", "StudyDate": "20261217", "Modality": "MR"}
    assert sent(first, "PACS-retrieve")["inputJSONfile"] == "/neuro/a"
    assert sent(second, "PACS-retrieve")["inputJSONfile"] == "/neuro/b"


@pytest.mark.parametrize("flag,value", [("columnMap", "{broken"), ("columnMap", '["x"]'),
                                        ("searchParam", "NoDot")])
def test_bad_mapping_options_are_setup_errors_before_anything_is_submitted(dirs, flag, value):
    inp, out = dirs
    cube = FakeCube()
    assert run_plugin(opts(**{flag: value}), inp, out, client=cube,
                      sleep=lambda s: None) == EXIT_SETUP_FAILED
    assert cube.posts == 0


@pytest.mark.parametrize("csv_text,flags", [
    ("Search_PatientID\n1\n", {"searchParam": "No-such-node.directive"}),
    ("Search_PatientID\n1\n", {"searchParam": "PACS-query.no_such_parameter"}),
    ("x,PACS-query.nope\n1,2\n", {}),
])
def test_a_wrong_node_or_parameter_stops_the_run_before_anything_is_submitted(
        tmp_path, csv_text, flags):
    inp, out = tmp_path / "in", tmp_path / "out"
    inp.mkdir()
    out.mkdir()
    (inp / "a.csv").write_text(csv_text)
    cube = FakeCube()
    assert run_plugin(opts(**flags), inp, out, client=cube,
                      sleep=lambda s: None) == EXIT_SETUP_FAILED
    assert cube.posts == 0


# ------------------------------------------------------------------ numeric options
@pytest.mark.parametrize("flag,value", [
    ("maxRetries", 0), ("maxRetries", -1), ("maxThreads", 0), ("maxWorkflowRetries", -1),
    ("maxMemoryRetries", -1), ("memoryFactor", 0.5), ("retryBackoff", -1),
    ("memoryStepMi", -1), ("maxMemoryMi", -5), ("pollInterval", -1), ("timeoutMinutes", 0)])
def test_impossible_numeric_options_are_setup_errors_before_anything_is_submitted(dirs, flag, value):
    inp, out = dirs
    cube = FakeCube()
    assert run_plugin(opts(**{flag: value}), inp, out, client=cube,
                      sleep=lambda s: None) == EXIT_SETUP_FAILED
    assert cube.posts == 0


def test_the_edge_values_that_do_work_are_accepted(dirs):
    inp, out = dirs
    assert run_plugin(opts(maxRetries=1, maxWorkflowRetries=0, maxMemoryRetries=0,
                           memoryFactor=1, maxMemoryMi=0),
                      inp, out, client=FakeCube(), sleep=lambda s: None) == EXIT_OK


# ------------------------------------------------- --pipelineMemory against the plugin limits
@pytest.mark.parametrize("memory,ok", [("1Gi", True), ("512Mi", True), ("2Gi", True),
                                       ("3Gi", False), ("256Mi", False)])
def test_pipeline_memory_must_fit_the_plugins_limits_before_anything_is_submitted(dirs, memory, ok):
    inp, out = dirs
    cube = FakeCube()
    cube.limits[13] = {"min_memory_limit": 512, "max_memory_limit": 2048}   # verify-registration
    code = run_plugin(opts(pipelineMemory=json.dumps({"verify-registration": memory})),
                      inp, out, client=cube, sleep=lambda s: None)
    assert code == (EXIT_OK if ok else EXIT_SETUP_FAILED)
    assert (cube.posts > 0) == ok


def test_the_pipeline_memory_message_says_which_limit_was_broken(dirs, capsys):
    inp, out = dirs
    cube = FakeCube()
    cube.limits[13] = {"min_memory_limit": 512, "max_memory_limit": 2048}
    from loguru import logger
    seen = []
    handle = logger.add(seen.append, format="{message}")
    try:
        run_plugin(opts(pipelineMemory='{"verify-registration": "3Gi"}'), inp, out,
                   client=cube, sleep=lambda s: None)
    finally:
        logger.remove(handle)
    assert any("3072Mi is above the plugin's maximum of 2048Mi" in str(m) for m in seen)
