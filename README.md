# DataOps Sentinel

DataOps Sentinel is a streaming reliability dashboard and API. This starter release demonstrates the incident lifecycle from evidence intake to verified recovery using an operator-approved rollback simulation.

## Run locally

Requires Python 3.12. Run these commands from the repository root.

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
SENTINEL_DEMO=1 uvicorn sentinel.app:app --port 3000
```

Open http://localhost:3000. Choose **Run sample incident**. Inspect the hypotheses, timeline, and downstream impact, then plan, approve, and run the simulated rollback. Choose **Ingest sample recovery**, then **Verify recovery**. The verification engine requires two healthy post-action observations for each required signal. A failed check returns the incident to investigation.

Run the tests with `python -m unittest discover -s tests -v`. The GitHub Actions workflow runs the same tests and builds the container.

## API and configuration

Interactive OpenAPI documentation is available at `/docs`. In demo mode the sample operator bearer token is `sentinel-demo-local`. Keep demo mode disabled on shared or deployed instances. Supply `SENTINEL_ACCOUNTS` as a JSON mapping from high-entropy bearer tokens to objects containing `tenant`, `actor`, and `role`. Supported roles are `viewer`, `collector`, and `operator`. The server derives tenant identity from the credential. Set `SENTINEL_DB` to the desired SQLite database path.

- `POST /api/evidence` accepts normalized metric and deployment observations. Supply a stable `event_id`, a pipeline, a source and signal, a resource, a timezone-aware timestamp, and numeric value and threshold fields. Replays with identical fields are idempotent. Breaches group into one open incident per tenant and pipeline.
- `POST /api/lineage` accepts OpenLineage-shaped events containing `job`, `inputs`, and `outputs` with namespace/name pairs. Match evidence resource keys to the resulting namespace/name keys.
- `GET /api/incidents` and `GET /api/incidents/{id}` expose tenant-scoped incident details. The detail includes chronological evidence, rule-ranked hypotheses, downstream resources, actions, and an audit trail.
- Operators use `POST /api/incidents/{id}/{plan|approve|reject|execute|verify}` to advance an incident. Execution validates the most recently observed deployment revision. It records a simulated action without modifying a deployment.

## Roadmap

The starter uses SQLite, configured bearer tokens, and deterministic hypotheses. Planned work includes PostgreSQL migrations, live Kafka/Flink/Kubernetes collectors, LLM-assisted RCA, staging executors, automated verification windows, incident memory, SSO, and production deployment controls. The sample incident and recovery observations are synthetic.
