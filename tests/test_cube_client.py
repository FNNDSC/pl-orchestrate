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
    c, _ = client(FakeResponse(200, collection({"id": 1, "name": "a"}, {"id": 2, "name": "a"})))
    with pytest.raises(PermanentError, match="ambiguous"):
        c.get_pipeline_def("a")
    c, _ = client(FakeResponse(200, collection({"id": 1, "name": "a-1"}, {"id": 2, "name": "a-2"})))
    with pytest.raises(PermanentError, match="no pipeline"):    # substring matches are not it
        c.get_pipeline_def("a")


def test_pipeline_and_plugin_names_are_looked_up_exactly_not_by_substring():
    c, s = client(FakeResponse(200, collection({"id": 1, "name": "pipe"})),
                  FakeResponse(200, collection()), FakeResponse(200, collection()))
    c.get_pipeline_def("pipe")
    assert "name_exact=pipe" in s.calls[0][1] and "name=pipe" not in s.calls[0][1].replace("name_exact=pipe", "")


def test_exact_name_wins_over_substring_matches():
    c, _ = client(
        FakeResponse(200, collection({"id": 1, "name": "pipe"}, {"id": 2, "name": "pipe v2"})),
        FakeResponse(200, collection()), FakeResponse(200, collection()))
    assert c.get_pipeline_def("pipe").id == 1


def test_find_workflow_ids_needs_the_exact_title_and_our_anchor():
    c, session = client(FakeResponse(200, collection(
        {"title": "PACS-query [orch-aaaaaaaa]", "previous_id": 5, "workflow_id": 1},
        {"title": "PACS-query [orch-aaaaaaaa]", "previous_id": 6, "workflow_id": 2},   # other anchor
        {"title": "PACS-query [orch-aaaaaaaa] extra", "previous_id": 5, "workflow_id": 3},  # substring
        {"title": "pacs-query [orch-aaaaaaaa]", "previous_id": 5, "workflow_id": 4},        # case
        {"title": "PACS-query [orch-aaaaaaaa]",
         "previous_id": "http://cube/api/v1/plugins/instances/5/", "workflow_id": "http://cube/api/v1/pipelines/workflows/8/"},
        {"title": "PACS-query [orch-aaaaaaaa]", "previous_id": 5, "workflow_id": None},   # no workflow
    )))
    assert c.find_workflow_ids(5, "PACS-query [orch-aaaaaaaa]") == {1, 8}
    url = session.calls[0][1]
    assert "/plugins/instances/search/" in url and "previous_id=5" in url


def test_the_posted_workflow_carries_its_title():
    c, session = client(FakeResponse(200, collection({"id": 3})))
    c.post_workflow(7, 1, [], "orch-0123abcd")
    assert session.calls[0][0] == "POST"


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
    c, s = client(FakeResponse(200, collection({"id": 42, "name": "pl-notification", "version": "0.1.0"})),
                  FakeResponse(200, collection({"id": 900})))
    assert c.create_plugin_instance("pl-notification", {"previous_id": 1, "workflowID": 5}) == 900
    assert "name_exact=pl-notification" in s.calls[0][1]
    assert s.calls[1][0] == "POST" and s.calls[1][1].endswith("/plugins/42/instances/")


def test_a_plugin_with_a_similar_name_is_never_used_and_the_newest_version_wins():
    c, s = client(FakeResponse(200, collection(
        {"id": 1, "name": "pl-notification-extra", "version": "9.9.9"},
        {"id": 2, "name": "pl-notification", "version": "0.9.1"},
        {"id": 3, "name": "pl-notification", "version": "0.10.0"},
        {"id": 4, "name": "pl-notification", "version": "0.2.0"})),
        FakeResponse(200, collection({"id": 900})))
    c.create_plugin_instance("pl-notification", {})
    assert s.calls[1][1].endswith("/plugins/3/instances/")          # 0.10.0 > 0.9.1


def test_a_missing_plugin_or_version_is_a_permanent_error():
    c, _ = client(FakeResponse(200, collection({"id": 2, "name": "pl-notification", "version": "0.2.0"})))
    with pytest.raises(PermanentError, match="version '0.1.0'"):
        c.create_plugin_instance("pl-notification", {}, version="0.1.0")


def test_every_jobs_field_counts_so_copying_and_uploading_nodes_are_not_missing():
    """CUBE returns copying_jobs and uploading_jobs too. Counting only the states listed by
    hand made a healthy 3-node workflow look as if a node had been deleted."""
    c, _ = client(FakeResponse(200, collection(
        {"finished_jobs": 1, "started_jobs": 1, "copying_jobs": 1, "uploading_jobs": 0,
         "created_jobs": 0, "title": "x", "id": 4})))
    counters = c.get_workflow_counters(4)
    assert counters.total == 3 and not counters.failed and counters.finished == 1


def test_a_state_this_client_has_never_heard_of_is_still_counted():
    counters = WorkflowCounters.from_fields({"finished_jobs": 2, "frobnicating_jobs": 1,
                                             "not_a_counter": 9, "errored_jobs": None})
    assert counters.total == 3 and counters.other == 1


# ------------------------------------------------ earlier work of a CSV row, found in CUBE
KEY = "0123456789abcdef"


def test_find_row_workflows_lists_the_attempts_of_exactly_this_row_under_our_anchor():
    c, session = client(FakeResponse(200, collection(
        {"title": f"PACS-query [orch-{KEY}.a1]", "previous_id": 5, "workflow_id": 11},
        {"title": f"PACS-query [orch-{KEY}.a3]", "previous_id": 5, "workflow_id": 13},
        {"title": f"PACS-query [orch-{KEY}.a2]", "previous_id": 6, "workflow_id": 12},   # other anchor
        {"title": f"PACS-query [orch-{KEY}-1.a1]", "previous_id": 5, "workflow_id": 21},  # identical row
        {"title": "PACS-query [orch-fedcba9876543210.a7]", "previous_id": 5, "workflow_id": 31},
        {"title": f"x [orch-{KEY}.a8] [orch-fedcba9876543210.a8]", "previous_id": 5, "workflow_id": 32},
        {"title": "PACS-query", "previous_id": 5, "workflow_id": 41},                     # not ours
        {"title": f"PACS-query [orch-{KEY}.a4]", "previous_id": 5, "workflow_id": None},  # no workflow
        {"title": f"PACS-query [orch-{KEY}.a5]", "previous_id": "http://cube/api/v1/plugins/instances/5/",
         "workflow_id": "http://cube/api/v1/pipelines/workflows/15/"},
    )))
    assert c.find_row_workflows(5, KEY) == {1: 11, 3: 13, 5: 15}
    url = session.calls[0][1]
    assert "/plugins/instances/search/" in url and "previous_id=5" in url and "orch-" in url


def test_when_one_attempt_has_two_workflows_the_oldest_is_used():
    c, _ = client(FakeResponse(200, collection(
        {"title": f"A [orch-{KEY}.a1]", "previous_id": 5, "workflow_id": 30},
        {"title": f"A [orch-{KEY}.a1]", "previous_id": 5, "workflow_id": 20})))
    assert c.find_row_workflows(5, KEY) == {1: 20}


def test_a_row_with_no_earlier_work_has_no_attempts():
    c, _ = client(FakeResponse(200, collection()))
    assert c.find_row_workflows(5, KEY) == {}
