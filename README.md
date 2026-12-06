# Giky API media review integration for Dagster

Materialize a redacted task status as a Dagster asset and run an asset check before the next step in a release workflow. This integration suits teams that make images or videos with [Giky API](https://gikyapi.com/) outside the data pipeline and want an observable handoff to a reviewer.

## Install and configure

Install the wheel from the [v0.1.0 prerelease](https://github.com/shisan12323/giky-api-dagster-media-review/releases/tag/v0.1.0). The wheel was tested with Dagster 1.13.32.

Configure a Dagster resource from an environment variable or your deployment's secret store. See the [Giky API documentation](https://gikyapi.com/docs/) to obtain an authorized key and find an existing task UUID.

```python
from dagster import EnvVar
from dagster_giky_media_review import GikyStatusResource, review_definitions

defs = review_definitions(GikyStatusResource(api_key=EnvVar("GIKY_API_KEY")))
```

Run `giky_media_review_job` with the following op configuration, replacing the synthetic task UUID:

```yaml
ops:
  giky_media_review_status:
    config:
      task_id: "5f08bede-d94c-4b79-8933-43d86a322ce9"
```

The asset returns only `taskId` and `state`. The blocking check passes when the job is ready for human review. It keeps `requires_human_review` true. An unauthorized, missing, rate-limited or mismatched task fails with a sanitized message. The integration reads status and never creates, reruns, or cancels a media task.

The [native verification](https://github.com/shisan12323/giky-api-claude-code/actions/runs/47605894844) installed the release wheel and ran five tests, including real Dagster asset materializations and blocking check evaluations using a synthetic HTTP transport. No live key or Dagster+ instance was used.
