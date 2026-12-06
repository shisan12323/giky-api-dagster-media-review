import dagster as dg
import httpx
import pytest

from dagster_giky_media_review import GikyStatusResource, review_definitions

TASK_ID = "5f08bede-d94c-4b79-8933-43d86a322ce9"


def mocked_resource(monkeypatch, code, payload):
    calls = []
    def send(request):
        calls.append(request)
        return httpx.Response(code, json=payload)
    def client(self):
        return httpx.Client(
            base_url="https://gikyapi.com",
            headers={"Authorization": f"Bearer {self.api_key}"},
            transport=httpx.MockTransport(send),
        )
    monkeypatch.setattr(GikyStatusResource, "_client", client)
    return GikyStatusResource(api_key="synthetic"), calls


def run_job(resource):
    defs = review_definitions(resource)
    job = defs.resolve_job_def("giky_media_review_job")
    return job.execute_in_process(
        run_config={"ops": {"giky_media_review_status": {"config": {"task_id": TASK_ID}}}},
        raise_on_error=False,
    )


@pytest.mark.parametrize(("state","ready"), (("succeeded", True), ("running", False), ("needs_review", False)))
def test_materialization_and_check(monkeypatch, state, ready):
    resource, calls = mocked_resource(monkeypatch, 200, {"id": TASK_ID, "status": state, "private": "synthetic prompt"})
    result = run_job(resource)
    checks = result.get_asset_check_evaluations()
    assert len(checks) == 1 and checks[0].passed is ready
    metadata = checks[0].metadata
    assert metadata["state"].value == state
    assert metadata["requires_human_review"].value is True
    assert result.output_for_node("giky_media_review_status") == {"taskId": TASK_ID, "state": state}
    assert len(calls) == 1
    assert str(calls[0].url) == f"https://gikyapi.com/v1/tasks/{TASK_ID}" and calls[0].method == "GET"


def test_rate_limit_is_sanitized(monkeypatch):
    resource, calls = mocked_resource(monkeypatch, 429, {"reason": "synthetic private provider error"})
    with pytest.raises(dg.Failure, match="Giky API rate limit reached"):
        resource.get_status(TASK_ID)
    assert len(calls) == 1


def test_wrong_task_id_fails_closed(monkeypatch):
    resource, calls = mocked_resource(monkeypatch, 200, {"id": "00000000-0000-0000-0000-000000000000", "status": "succeeded"})
    with pytest.raises(dg.Failure, match="different task UUID"):
        resource.get_status(TASK_ID)
    assert len(calls) == 1
