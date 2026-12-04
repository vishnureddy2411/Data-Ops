# DataOps Sentinel

DataOps Sentinel is a streaming reliability dashboard and API. It correlates pipeline evidence, shows downstream impact, and tracks an incident through operator approval and verified recovery.

## Try the beta at zero cloud cost

**Current beta is v0.4.0.** The local demo uses synthetic evidence and a simulated rollback. It needs no cloud account, hosted Kafka or Flink cluster, or AI API key.

From a checkout, run `docker compose up --build` and open http://localhost:3000. Choose **Run sample incident**, then **Plan simulated rollback**, **Approve simulation**, **Run simulation**, **Ingest sample recovery**, and **Verify recovery**. The incident should appear as **resolved** and show up in **Incident memory**. Run `docker compose down` when finished.

To try a prebuilt image, open a successful run on the [main CI page](https://github.com/vishnureddy2411/Data-Ops/actions/workflows/ci.yml?query=branch%3Amain), download and unzip the `dataops-sentinel-0.4.0` artifact, then run:

```sh
sha256sum -c dataops-sentinel-0.4.0.tar.gz.sha256
docker load -i dataops-sentinel-0.4.0.tar.gz
docker run --rm -p 127.0.0.1:3000:3000 -e SENTINEL_DEMO=1 dataops-sentinel:0.4.0
```

The prebuilt CI image targets Linux amd64. On Arm, build from the checkout with Docker Compose. The archive is checked in CI by downloading it again and running the demo from the restored image.

Repository maintainers can rerun the complete disposable staging suite from **Actions → CI → Run workflow** on `main`. It tests Kafka, PostgreSQL, Kubernetes pod replacement and image rollback, and Flink monitoring and savepoint restart. The GitHub runners finish and tear down after the run.

The public CI workflow runs a disposable staging pilot using an adaptation of Apache Flink’s open-source payment walkthrough. It checks that Sentinel detects Kafka lag and tracks recovery while Flink produces the expected payment totals. [Run the staging pilot](docs/operator-runbook.md#zero-cost-disposable-staging-pilot)

For beta feedback, open a [GitHub issue](https://github.com/vishnureddy2411/Data-Ops/issues/new) with the version, operating system, steps to reproduce, expected result, and what happened. Use synthetic or redacted examples. The [architecture and implementation status](docs/architecture.md) records remaining pilot and production work.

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
- `GET /api/incidents` and `GET /api/incidents/{id}` expose tenant-scoped incident details. The list defaults to 100 items and accepts `limit` up to 200 and `before`. Set `before` to the previous response’s `X-Next-Before` header to load older incidents. Use `GET /api/incidents/summary` for tenant-wide status counts. The detail includes chronological evidence, rule-ranked hypotheses, downstream resources, actions, and an audit trail.
- Operators use `POST /api/incidents/{id}/{plan|approve|reject|execute|verify}` to advance an incident. Execution validates the most recently observed deployment revision. It records a simulated action without modifying a deployment.

## Collect telemetry

Copy `examples/collector.json` and replace the endpoint addresses, Flink job ID, pipeline/resource identifiers, and Kafka group/topic with your environment's values. Configure a `collector` account on the server and provide its token to the collector in `SENTINEL_WRITE_TOKEN`. An endpoint can reference a separate read-only credential using its `token_env` setting.

```sh
python -m sentinel.collector examples/collector.json --once
```

Remove `--once` for continuous polling. Prometheus queries must return a scalar or a single series. The collector reports missing or ambiguous results as errors. Align your query with the exporter's metric names and filter out samples older than your telemetry freshness policy. Kafka lag uses native broker queries in the example and can also come from Prometheus exporters. Kubernetes pod restart observations can come from Prometheus exporters. Configure restart queries to report a recent increase rather than a pod's cumulative lifetime count. The Flink REST adapter reads job vertices, backpressure, and terminal checkpoint history. It uses the checkpoint's actual time so polling twice cannot count one checkpoint as two. Missing checkpoints are not reported as healthy.

Deployment notifications should be pushed through `/api/evidence` by your CI/CD system, with a stable event ID, `signal: deployment`, the deployment revision as the numeric value, and the actual rollout timestamp. Use the same pipeline for its Kafka, Flink, and deployment evidence. To trace impact, emit lineage events with matching resource keys.

## Advisory diagnosis and memory

Set `SENTINEL_REASONING_KEY` and `SENTINEL_REASONING_MODEL` only where policy permits sending normalized incident evidence to the configured provider. The default endpoint is OpenAI Chat Completions. `SENTINEL_REASONING_URL` can point to another compatible, trusted endpoint. An operator can generate evidence-linked advisory hypotheses from the dashboard or `POST /api/incidents/{id}/analyze`. The system validates cited event IDs and records the analysis in the audit history. Advisory output has no role in approving or executing actions.

Verified incidents appear in the dashboard's **Incident memory** search and `GET /api/memory?q=...`. The search uses tenant-scoped keyword matching against saved incident evidence, the rule-based diagnosis, and the action. Verification and memory storage commit together.

## Release boundaries

This release supports SQLite and PostgreSQL, uses configured bearer tokens, and a default simulated rollback. It has been tested with synthetic incident replay and fixture responses for Flink, Prometheus, and the reasoning provider. The broader development plan includes direct Kubernetes monitoring integrations, live cluster validation, additional rollback and restart executors, interactive SSO, high availability, and staging and pilot rollout.

## Kubernetes image rollback in staging

Live image rollback requires explicit configuration and is disabled in demo mode. It changes a single named container on a single allowlisted Deployment. It requires a previously observed deployment revision, the currently deployed image digest, and the approved previous image digest. The operator approves a plan tied to those exact values before any mutation. Start with a disposable staging namespace.

1. Grant a dedicated Kubernetes identity only `get` and `patch` on the designated Deployment. See `examples/rollback-rbac.yaml`. Supply its token through the environment variable named by `token_env`. The Kubernetes API URL must use HTTPS with a trusted certificate.
2. Populate `SENTINEL_ROLLBACK_TARGETS` with a JSON array shaped like `examples/rollback-targets.json`. Replace the placeholder names, endpoints, and digests. Keep demo mode disabled.
3. Ingest the Deployment revision and breached pipeline telemetry. As the operator, send `POST /api/incidents/{id}/plan?live=true`, inspect the plan, then separately approve and execute it. The dashboard displays live plans and labels the approval and execution controls accordingly.
4. Use the verification operation after fresh readings arrive. It checks the Kubernetes rollout and then applies the telemetry criteria. An unconfirmed patch returns an error and records an audit entry. Repeat the same execution to reconcile the recorded operation marker before taking other action. A changed revision, image, or target policy stops or invalidates the plan.

This executor restores an image digest. It does not restore other Deployment settings, Flink state, or Kafka offsets. Kubernetes contract tests cover the guarded patch, ambiguous outcomes, and verification. A live cluster test is still required before use.

## PostgreSQL

Set `SENTINEL_DATABASE_URL` to a PostgreSQL connection string to use a shared database. For production connections configure TLS with certificate verification through the DSN. Sentinel initializes its tables, the audit trigger, and indexes on startup. Use a dedicated database or schema with an application owner role that has neither superuser nor `BYPASSRLS`. Startup initializes forced row-level security policies on tenant tables. Requests set the authenticated tenant for the transaction, and maintenance workers explicitly request system scope to find work across tenants. Keep the application database credentials private. A role with raw SQL access can change its session context. Existing SQLite installations continue to use their database when the DSN is unset. Setting the DSN selects a different store and does not copy existing SQLite records.

The CI suite runs against both SQLite and a PostgreSQL service. For a disposable local PostgreSQL database, set `SENTINEL_TEST_POSTGRES` to its DSN when running the tests. The fixture creates and drops one temporary schema per test.

The native Kafka monitor uses committed group offsets and partition high watermarks. It requires topic and consumer-group describe permissions and rejects missing offsets instead of pretending an uninitialized group has zero lag. Set `client_config_env` to the name of an environment variable holding librdkafka connection options, such as SASL and TLS settings. The collector reads topic metadata, end offsets, and committed offsets without joining the group or changing its offsets. For a disposable broker integration test, set `SENTINEL_TEST_KAFKA` to its bootstrap address.

## Enterprise access tokens and scheduled verification

Set `SENTINEL_OIDC` to a JSON object with `issuer`, `audience`, `jwks_url`, and a `groups` mapping. For example, map an IdP group named `sentinel-operators` to `{"tenant":"payments","role":"operator"}`. Optionally set `groups_claim` when the provider uses a different top-level claim. The API validates RS256 signatures, expiry, issuer, and audience against the fixed HTTPS key endpoint. Token claim groups must map to a single tenant and role. Use an access token issued for the Sentinel API in the dashboard's token field or in API bearer authentication. The application does not initiate the IdP login flow.

Set `SENTINEL_VERIFY_POLL_SECONDS` to enable the background verifier. Set `SENTINEL_VERIFY_MIN_SECONDS` to require healthy readings over a minimum observation span and `SENTINEL_VERIFY_TIMEOUT_SECONDS` to send an incident back to investigation when verification takes too long. All values are integer seconds. The default is operator-triggered verification with no additional time window or deadline. Background verification starts only after a rollback has executed. It cannot approve or execute remediation.

## Local development stack and service monitoring

Run `docker compose up --build` to start the demo dashboard with PostgreSQL at http://localhost:3000. Use `docker compose --profile streaming up --build` to add a Kafka broker and a Flink JobManager and TaskManager. The Kafka address is `127.0.0.1:59092` and the Flink REST address is `http://127.0.0.1:51881`. Submit a Flink job, create your Kafka topic and consumer group, and update `examples/collector.json` to match. **Run sample incident** provides synthetic deployment, metric, and lineage evidence without requiring a job. These credentials and listeners are for local development.

Use `/health` for liveness and `/ready` for database readiness. Configure a Prometheus scrape of `/api/metrics` with a viewer or collector bearer credential for the tenant being monitored. Incident and action counts are returned by state.

CI also provisions a disposable Kubernetes cluster and verifies the real image rollback with pipeline telemetry fixtures. A passing CI smoke test exercises a disposable Deployment and does not qualify a customer production rollout.

A collector monitor with `kind: kubernetes` can read a named Deployment and its matching ReplicaSets directly. Configure its HTTPS `url`, `namespace`, `deployment`, `pipeline`, `resource`, and read-only `token_env`. Grant only Deployment get and ReplicaSet list permissions in the applicable namespace. The creation time of the owned ReplicaSet supplies a stable deployment event for new revisions. For rollouts that reuse a ReplicaSet, prefer the CI deployment webhook with the actual rollout time. The CI Flink smoke test runs a synthetic streaming job to check checkpoint and backpressure collection.

## Slack status notifications

To enable outbound Slack alerts, set `SENTINEL_SLACK_WEBHOOKS` to a JSON mapping from tenant names to the environment variable names holding their Slack incoming webhook URLs. For example, `{"payments":"PAYMENTS_SLACK_WEBHOOK"}` looks up the URL through `PAYMENTS_SLACK_WEBHOOK`. New incidents, approval requests, returns to investigation, and resolved incidents are added to an outbox in the same database transaction. The worker retries failed deliveries up to eight attempts. Slack alerts identify the incident number. Approvals remain in the authenticated dashboard and API. Delivery is at least once, so Slack may receive a duplicate if a delivery succeeds just before the database transaction is interrupted.

Incident details also show similar verified recoveries from the tenant's recent history. This uses overlap of breached signal types and sources, with up to three matches. It runs without an embedding provider.

For shared staging, use the Kustomize base in `deploy/k8s` with an environment-specific overlay, managed secrets, and PostgreSQL. The [operator runbook](docs/operator-runbook.md) covers deployment, pipeline onboarding, incident recovery, and restore checks.

For Iceberg freshness, add a monitor with `kind: iceberg`, the REST catalog base `url`, a `namespace` array such as `["analytics","payments"]`, `table`, and `freshness_threshold_seconds`. Use the optional catalog `prefix` and read-only `token_env` where needed. The collector compares the current snapshot's commit time with the poll time and treats an unavailable timestamp as missing data.

For opt-in semantic memory, configure `SENTINEL_EMBEDDING_KEY` and `SENTINEL_EMBEDDING_MODEL` where policy permits sending incident summaries and search terms to the configured embedding provider. The default is the OpenAI embeddings API, with `SENTINEL_EMBEDDING_URL` available for a trusted compatible endpoint. An operator indexes up to 20 previously resolved incidents per call to `POST /api/memory/index`. `GET /api/memory/semantic?q=...` ranks up to 500 recent indexed records for that tenant and model by cosine similarity. The default dashboard search remains local keyword search. Changing embedding models requires indexing again.

See the [architecture and implementation status](docs/architecture.md) for module coverage and the remaining technical-plan milestones.

Set `SENTINEL_SEPARATE_ROLLBACK_APPROVER=1` to require a different authenticated operator to approve a live Kubernetes rollback than the operator who planned it. The dashboard only offers a live plan when the configured rollback policy matches the incident.

## Stateful Flink restart

For operator-managed Flink applications, configure `SENTINEL_FLINK_RESTART_TARGETS` with entries shaped like `examples/flink-restart-targets.json`. Use a dedicated identity limited to get and patch for the named `flinkdeployments.flink.apache.org` resource. Before enabling it, configure durable checkpoint or savepoint storage and validate the operator's recovery settings in a disposable namespace.

An incident needs breached Flink evidence on the configured resource. Choose **Plan Flink restart** in the dashboard or pass `restart_resource` to the plan endpoint. The approved action changes `spec.restartNonce` using a conditional Kubernetes patch. The operator controls state recovery through the configured `savepoint` or `last-state` upgrade mode. Sentinel requires a stable reconciliation for the approved restart and healthy telemetry before resolving the incident. CI exercises this path against Apache Flink Kubernetes Operator 1.16.1 and Flink 1.20.3. It verifies the real restart, stable reconciliation, and a written savepoint. Pipeline-recovery metrics for that scenario are synthetic. The separate Flink monitoring job checks live checkpoints and backpressure. [Apache Flink Kubernetes Operator job management](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/docs/managing/job-management/)

## Synthetic benchmark

Run `python -m scripts.benchmark --pipelines 50 --workers 6` with development dependencies. It creates a disposable SQLite database, replays concurrent Kafka lag and Flink backpressure with and without a preceding deployment, and reports top-ranked diagnosis accuracy and ingestion latency. It fails if the expected grouping or ranking is wrong. Timings and accuracy describe the synthetic scenarios on that machine. Use an approved historical incident corpus to measure accuracy for a pilot.

CI deploys the Kubernetes base with two Sentinel pods sharing a disposable PostgreSQL database. The smoke test creates an incident on one pod, reads it on the other, replaces the first pod, and checks that the replacement can read the evidence and audit history. It also runs a PostgreSQL backup and restores it to an independent test database. The staged application runs with a non-superuser role so the test exercises PostgreSQL tenant enforcement.

See [security controls and verification](docs/security.md) for the release checks and production validation. When using the live remediation API, send `?cycle=<cycle>` on approval, rejection, and execution. Read the cycle from the action returned by incident details.
