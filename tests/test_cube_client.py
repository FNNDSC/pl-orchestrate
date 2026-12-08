import pytest
import requests
from tenacity import wait_none

from orchestrate.cube_client import CubeClient, WorkflowCounters, flatten
from orchestrate.errors import NotFoundError, PermanentError, TransientError

from .fakes import FakeResponse, FakeSession


def client(*queue, attempts=3):
    session = FakeSession(*queue)
    return CubeClient("http://cube/api/v1/", "tok", get_attempts=attempts,
                      get_wait=wait_none(), session=session), session


def collection(*items):
    return {"collection": {"items": [{"data": [{"name": k, "value": v} for k, v in i.items()]}
                                     for i in items]}}


def test_get_retries_transient_then_succeeds():
    c, s = client(FakeResponse(503), requests.Timeout("slow"),
                  FakeResponse(200, collection({"id": 1})))
    assert [flatten(i) for i in c.get_items("/x/")] == [{"id": 1}]
    assert len(s.calls) == 3


def test_get_gives_up_after_attempts_with_transient_error():
    c, s = client(FakeResponse(500), FakeResponse(500), FakeResponse(500))
    with pytest.raises(TransientError):
        c.get("/x/")
    assert len(s.calls) == 3


@pytest.mark.parametrize("status", [400, 401, 403])
def test_client_errors_are_permanent_and_not_retried(status):
    c, s = client(FakeResponse(status, text="nope"))
    with pytest.raises(PermanentError):
        c.get("/x/")
    assert len(s.calls) == 1


def test_404_is_not_found():
    c, _ = client(FakeResponse(404))
    with pytest.raises(NotFoundError):
        c.get("/x/")


def test_post_is_never_retried():
    c, s = client(requests.Timeout("slow"), FakeResponse(200, collection({"id": 5})))
    with pytest.raises(TransientError):
        c.post_workflow(7, 1, [])
    assert len(s.calls) == 1


def test_post_without_id_is_transient_so_the_submitter_can_reconcile():
    c, _ = client(FakeResponse(200, collection({"something": "else"})))
    with pytest.raises(TransientError):
        c.post_workflow(7, 1, [])


def test_pipeline_definition_is_fetched_once_and_copies_are_private():
    params = collection(
        {"plugin_piping_id": 1, "previous_plugin_piping_id": None,
         "plugin_piping_title": "A", "param_name": "p", "value": "v"})
    c, s = client(
        FakeResponse(200, collection({"id": 7, "name": "pipe"})),   # search
        FakeResponse(200, collection({"id": 1})),                   # pipings
        FakeResponse(200, params),                                  # parameters
    )
    first = c.get_pipeline_def("pipe")
    second = c.get_pipeline_def("pipe")
    assert first is second and len(s.calls) == 3
    mutated = first.fresh_nodes_info()
    mutated[0]["plugin_parameter_defaults"][0]["default"] = "changed"
    assert first.nodes_info[0]["plugin_parameter_defaults"][0]["default"] == "v"


def test_ambiguous_or_missing_pipeline_name_is_permanent():
    c, _ = client(FakeResponse(200, collection()))
    with pytest.raises(PermanentError, match="no pipeline"):
        c.get_pipeline_def("nope")
    c, _ = client(FakeResponse(200, collection({"id": 1, "name": "a-1"}, {"id": 2, "name": "a-2"})))
    with pytest.raises(PermanentError, match="ambiguous"):
        c.get_pipeline_def("a")


def test_exact_name_wins_over_substring_matches():
    c, _ = client(
        FakeResponse(200, collection({"id": 1, "name": "pipe"}, {"id": 2, "name": "pipe v2"})),
        FakeResponse(200, collection()), FakeResponse(200, collection()))
    assert c.get_pipeline_def("pipe").id == 1


def test_list_workflow_ids_filters_by_anchor_and_tolerates_url_ids():
    c, _ = client(FakeResponse(200, collection(
        {"id": 1, "previous_plugin_inst_id": 5},
        {"id": 2, "previous_plugin_inst_id": 6},
        {"id": 3, "previous_plugin_inst": "http://cube/api/v1/plugins/instances/5/"},
        {"id": 4},  # no anchor field at all: kept (see docstring)
    )))
    assert c.list_workflow_ids(7, 5) == {1, 3, 4}


def test_workflow_counters_totals():
    c, _ = client(FakeResponse(200, collection(
        {"finished_jobs": 2, "errored_jobs": 1, "started_jobs": 3})))
    counters = c.get_workflow_counters(1)
    assert counters == WorkflowCounters(finished=2, errored=1, started=3)
    assert counters.total == 6 and counters.failed


def test_pipeline_definition_knows_each_nodes_memory_and_plugin():
    pipings = collection(
        {"id": 1, "title": "A", "plugin_id": 11, "memory_limit": 1024},
        {"id": 2, "title": "B", "plugin_id": 12, "memory_limit": 2048})
    c, _ = client(FakeResponse(200, collection({"id": 7, "name": "pipe"})),
                  FakeResponse(200, pipings), FakeResponse(200, collection()))
    d = c.get_pipeline_def("pipe")
    assert d.total_pipings == 2
    assert d.pipings["B"].id == 2 and d.pipings["B"].plugin_id == 12
    assert d.pipings["B"].memory_limit_mi == 2048


def test_plugin_memory_limits_are_parsed_and_fetched_once():
    c, s = client(FakeResponse(200, collection(
        {"id": 13, "min_memory_limit": "512Mi", "max_memory_limit": 16384})))
    assert c.get_plugin_limits(13) == {"min_memory_limit": 512, "max_memory_limit": 16384}
    assert c.get_plugin_limits(13)["max_memory_limit"] == 16384 and len(s.calls) == 1




def test_failed_instances_carry_what_the_diagnosis_needs():
    c, _ = client(FakeResponse(200, collection(
        {"id": 3, "title": "T", "status": "finishedWithError", "memory_limit": 2048,
         "summary": {"compute": {"return": {"job_logs": "OOMKilled"}}}, "secret": "dropped"},
        {"id": 4, "status": "finishedSuccessfully"})))
    failed = c.get_failed_instances(1)
    assert len(failed) == 1 and failed[0]["memory_limit"] == 2048
    assert "OOMKilled" in failed[0]["summary"]["compute"]["return"]["job_logs"]
    assert "secret" not in failed[0]


def test_create_plugin_instance_posts_to_the_plugin_found_by_name():
    c, s = client(FakeResponse(200, collection({"id": 42})),
                  FakeResponse(200, collection({"id": 900})))
    assert c.create_plugin_instance("pl-notification", {"previous_id": 1, "workflowID": 5}) == 900
    assert s.calls[1][0] == "POST" and s.calls[1][1].endswith("/plugins/42/instances/")
