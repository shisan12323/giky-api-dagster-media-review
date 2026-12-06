"""Materialize Giky API review status with a Dagster resource and asset check."""
from uuid import UUID

import dagster as dg
import httpx

STATES = {"queued", "submitting", "running", "succeeded", "failed", "needs_review"}
HTTP_ERRORS = {
    401: "Giky API key was rejected",
    403: "Giky API denied access to this task",
    404: "Giky API task was not found",
    429: "Giky API rate limit reached",
}


class ReviewConfig(dg.Config):
    """Select an existing task for the status snapshot."""

    task_id: str


class GikyStatusResource(dg.ConfigurableResource):
    """Read one media status using a key provided by the Dagster deployment."""

    api_key: str

    def _client(self) -> httpx.Client:
        if not self.api_key.strip():
            raise dg.Failure("Set a Giky API key in the Dagster resource")
        return httpx.Client(
            base_url="https://gikyapi.com",
            headers={"Authorization": f"Bearer {self.api_key.strip()}", "Accept": "application/json"},
            timeout=8.0, follow_redirects=False, trust_env=False,
        )

    def get_status(self, task_id: str) -> dict[str, str]:
        try:
            expected = UUID(task_id)
        except (AttributeError, TypeError, ValueError):
            raise dg.Failure("Enter a valid Giky task UUID") from None
        with self._client() as client:
            try:
                response = client.get(f"/v1/tasks/{expected}")
            except httpx.RequestError:
                raise dg.Failure("Giky API status lookup could not connect") from None
        if response.status_code != 200:
            raise dg.Failure(HTTP_ERRORS.get(response.status_code, "Giky API status lookup failed"))
        try:
            document = response.json()
            if not isinstance(document, dict):
                raise ValueError
            actual = UUID(document["id"])
            state = document["status"]
            if not isinstance(state, str) or state not in STATES:
                raise ValueError
        except (AttributeError, KeyError, TypeError, ValueError):
            raise dg.Failure("Giky API returned invalid task status") from None
        if actual != expected:
            raise dg.Failure("Giky API returned a different task UUID")
        return {"taskId": str(actual), "state": state}


@dg.asset
def giky_media_review_status(config: ReviewConfig, giky: GikyStatusResource) -> dg.Output[dict[str, str]]:
    """Materialize only the existing task UUID and state."""
    result = giky.get_status(config.task_id)
    return dg.Output(result, metadata={"task_id": result["taskId"], "state": result["state"]})


@dg.asset_check(asset=giky_media_review_status, blocking=True)
def giky_task_ready_for_review(giky_media_review_status: dict[str, str]) -> dg.AssetCheckResult:
    """Report readiness for a human review when the existing task succeeded."""
    state = giky_media_review_status["state"]
    return dg.AssetCheckResult(
        passed=state == "succeeded",
        metadata={"state": state, "requires_human_review": True},
    )


def review_definitions(giky: GikyStatusResource) -> dg.Definitions:
    """Build a native Dagster asset job with its credential resource and readiness check."""
    return dg.Definitions(
        assets=[giky_media_review_status],
        asset_checks=[giky_task_ready_for_review],
        resources={"giky": giky},
        jobs=[dg.define_asset_job("giky_media_review_job", selection=dg.AssetSelection.all())],
    )
