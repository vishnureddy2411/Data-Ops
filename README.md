# DataOps Sentinel

DataOps Sentinel is a streaming reliability dashboard and API. This release demonstrates the incident lifecycle from evidence intake to verified recovery using an operator-approved rollback simulation.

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

## Collect telemetry

Copy `examples/collector.json` and replace the endpoint addresses, Flink job ID, pipeline/resource identifiers, and Prometheus query with your environment's values. Configure a `collector` account on the server and provide its token to the collector in `SENTINEL_WRITE_TOKEN`. An endpoint can reference a separate read-only credential using its `token_env` setting.

```sh
python -m sentinel.collector examples/collector.json --once
```

Remove `--once` for continuous polling. Prometheus queries must return a scalar or a single series. The collector reports missing or ambiguous results as errors. Align your query with the exporter's metric names and filter out samples older than your telemetry freshness policy. Kafka lag and Kubernetes pod restart observations can come from Prometheus exporters. Configure restart queries to report a recent increase rather than a pod's cumulative lifetime count. The Flink REST adapter reads job vertices, backpressure, and terminal checkpoint history. It uses the checkpoint's actual time so polling twice cannot count one checkpoint as two. Missing checkpoints are not reported as healthy.

Deployment notifications should be pushed through `/api/evidence` by your CI/CD system, with a stable event ID, `signal: deployment`, the deployment revision as the numeric value, and the actual rollout timestamp. Use the same pipeline for its Kafka, Flink, and deployment evidence. To trace impact, emit lineage events with matching resource keys.

## Advisory diagnosis and memory

Set `SENTINEL_REASONING_KEY` and `SENTINEL_REASONING_MODEL` only where policy permits sending normalized incident evidence to the configured provider. The default endpoint is OpenAI Chat Completions. `SENTINEL_REASONING_URL` can point to another compatible, trusted endpoint. An operator can generate evidence-linked advisory hypotheses from the dashboard or `POST /api/incidents/{id}/analyze`. The system validates cited event IDs and records the analysis in the audit history. Advisory output has no role in approving or executing actions.

Verified incidents appear in the dashboard's **Incident memory** search and `GET /api/memory?q=...`. The search uses tenant-scoped keyword matching against saved incident evidence, the rule-based diagnosis, and the action. Verification and memory storage commit together.

## Release boundaries

This release uses SQLite, configured bearer tokens, and a simulated rollback. It has been tested with synthetic incident replay and fixture responses for Flink, Prometheus, and the reasoning provider. The broader development plan includes PostgreSQL, direct Kafka and Kubernetes integrations, live cluster validation, real rollback and restart executors, scheduled verification windows, semantic retrieval, SSO, high availability, and staging and pilot rollout.
