# DataOps Sentinel operator runbook

## Bring up a staging installation

Use the development stack to rehearse the incident workflow. For shared staging, use the container archive from a successful `main` workflow run, or build the image with the repository Dockerfile. Verify the archive with `sha256sum -c dataops-sentinel-0.4.0.tar.gz.sha256` and load it with `docker load -i dataops-sentinel-0.4.0.tar.gz`. Push the validated image to your approved registry. In a Kustomize overlay, replace the base image with that registry image and its digest. Create the `dataops-sentinel-runtime` Secret through the environment's secret manager. It must supply a PostgreSQL DSN with certificate verification and the chosen OIDC or bearer account settings. Use a dedicated runtime role without superuser or `BYPASSRLS` so PostgreSQL applies its tenant policies. The Deployment uses two replicas and the Service is internal. For persistent environments, use [the production overlay template](../deploy/production). Replace its placeholder registry digest, hostname, and ingress class. Provision the matching TLS certificate as `sentinel-ingress-tls` through the environment's certificate tooling. Configure and verify HTTPS redirects and ingress limits on the chosen controller. CI checks Kubernetes admission for the template. The target operator supplies the registry, ingress controller, TLS certificate, database, and runtime secret.

Run the preflight with your approved staging identity before applying the overlay.
A platform owner can use the [namespace-scoped RBAC example](../deploy/examples/pilot-access.yaml) to set up the deployment identity.

```sh
bash scripts/pilot-preflight.sh <kube-context> <staging-namespace> <overlay-directory>
```

The preflight requests permission reviews and runs Kubernetes admission in server dry-run mode. It prints the names of the resources in the overlay and never fetches Secret contents. Have the secret owner confirm that `dataops-sentinel-runtime` is provisioned, then check image pulls, database connectivity, and pod readiness during rollout. Use a staging overlay that references the Secret rather than embedding credentials or applying the Secret itself.

Render the overlay before applying it. Check both replicas are ready, then test authentication with a viewer and an operator. Use the viewer and confirm an incident is readable and an approval request returns HTTP 403. Test the second tenant against the first tenant's incident ID and confirm HTTP 404. Confirm the metrics scrape uses a tenant-specific credential.

## Run PostgreSQL migrations on the release path

The production overlay disables startup DDL. Use a migration identity that owns the dedicated Sentinel database and schema. The runtime identity needs CONNECT and schema USAGE. Grant it SELECT and INSERT on Sentinel tables, UPDATE on mutable tables, DELETE on `ai_request_budget`, and USAGE on Sentinel sequences. Keep audit rows append-only, deny CREATE on the schema to the runtime role, and omit superuser, BYPASSRLS and membership in the migration role. Revoke legacy app ownership and grants as part of an approved migration plan for existing deployments.

From the tested release image, set `SENTINEL_DATABASE_URL` to the migration identity's DSN for a short-lived release job and run `python -m sentinel.migrate`. Use the runtime DSN only for the API Deployment. Run the migration and verify grants before deploying. Staging CI rehearses this separation and tests restored data using the runtime role.

## Size the PostgreSQL connection pool

Each API process uses a pool of up to eight PostgreSQL connections by default and waits up to three seconds for a checkout. Set `SENTINEL_DB_POOL_SIZE` and `SENTINEL_DB_POOL_WAIT_SECONDS` to tune these bounds. Budget for every API replica and process, rolling updates, migration jobs, backups, and administrative connections. A saturated API returns HTTP 503 and Retry-After. Staging tests exhaust a one-connection pool and verify that it can replace a terminated connection.

## Configure dashboard sign-in

Configure the existing `SENTINEL_OIDC` issuer, API audience, JWKS URL, and group mappings. For dashboard sign-in, add `SENTINEL_BROWSER_OIDC` to the runtime Secret. Its JSON fields are `origin` (the public HTTPS origin), `authorization_url`, `token_url`, `client_id`, `client_secret`, and optional `scope` (defaults to `openid`). Use a confidential authorization-code client with PKCE S256 and `client_secret_post`. Register the exact redirect URI `<origin>/api/auth/callback`. Configure the provider to issue a signed JWT access token with the configured Sentinel API audience and mapped groups. Some providers require additional scopes or an audience mapper.

The public CI workflow rehearses browser sign-in with an isolated Keycloak realm and a temporary HTTPS certificate. It checks viewer and operator mappings, rejection of an unmapped account, and local sign-out. Only viewer and operator roles may sign in to the dashboard. The cookie is scoped to Sentinel's HTTPS host and expires within an hour or at token expiry, whichever comes first. Sign-out clears the local session. Configure ingress and identity-provider logs to omit query strings on the callback route. Verify viewer, operator, and unmapped roles with the target identity provider before rollout.

## Onboard a pipeline

1. Assign one pipeline identifier shared by the Kafka, Flink, and deployment observations.
2. Configure read-only collectors and run a one-shot poll. Confirm the collector can reach the staged targets and that readings appear as evidence when a breach creates an incident.
3. Ingest lineage linking the source, processing job, and downstream datasets. Confirm the incident's downstream lists match the staged topology.
4. Replay a known failure and inspect the evidence timeline. If an AI provider is enabled, review its evidence-linked suggestions against the actual fault.
5. Rehearse a simulated remediation and verify the pipeline metrics before enabling a live rollback policy.

## Handle a failed rollout or verification

Read the latest audit event and inspect the current Deployment revision and container digest in Kubernetes. If the API reports an unconfirmed rollback, retry execution for the same approved action so Sentinel can reconcile its operation marker. If the revision or policy became stale, open a fresh investigation and assess the deployment history before approving another action. If rollout progress hit its deadline, inspect pod readiness, events, and the rollout controller. If the rollout completed and telemetry is unhealthy, investigate Kafka lag, checkpoint failures, backpressure, and any freshness signals that breached during the incident.

## Backup and restore

Use the PostgreSQL provider's snapshot and point-in-time recovery tools. For a portable logical backup, create a protected custom-format archive with `pg_dump -Fc` using an authorized backup identity that can read every tenant. The web application's normal tenant-scoped session does not have that access. Restore it with `pg_restore` into an isolated database and start a staging Sentinel against that database. Keep the verifier, Slack worker, and live rollback policies disabled until restored incidents and audit history have been checked. Validate incident counts, an evidence timeline, one verified recovery, and a representative lineage traversal before switching any real traffic.

## Pilot release checks

Verify live collector results and rollback behavior against the staging cluster and the exact integrations the pilot will use. Rehearse loss of an API replica and a database restore. Start in shadow mode and compare detection and limited diagnosis to the team's incident records. Obtain sign-off from the pilot operator before allowing production rollback credentials.

### Zero-cost disposable staging pilot

On the public GitHub repository, run **Actions → CI → Run workflow** on `main`. The `kubernetes-smoke` job creates Kubernetes context `kind-sentinel-ci` and starts Sentinel and PostgreSQL in namespace `sentinel-ha`. It connects to the isolated sample pipeline `sentinel-staging-pilot`, which streams demo payments from `sentinel-pilot-input` and publishes running totals by province to `sentinel-pilot-output`. The workload adapts the Apache-2.0-licensed Flink Playgrounds PyFlink payment example to Flink SQL with deterministic payments and a Kafka sink. [Pinned upstream walkthrough](https://github.com/apache/flink-playgrounds/tree/2117c5ea8cf31d39237d16cc9dee5507544761fc/pyflink-walkthrough)

The pilot confirms an initial checkpoint and exact totals for 16 payments, temporarily pauses the test TaskManager, and sends the resulting Kafka lag and Flink evidence to Sentinel. It checks that a tenant viewer can see the incident and downstream topic, then resumes the TaskManager and confirms the backlog clears and all seven province totals reflect the full set of 80 payments. The pilot observes recovery telemetry while the incident remains in investigation. The same job tests API replica replacement and starts a second API against the restored PostgreSQL database to verify evidence, audit history, and tenant isolation. It then replays four labeled incident patterns across 96 synthetic pipelines against the deployed API with eight concurrent workers and a 3-second evidence p95 CI threshold. That threshold is a regression check. Set production targets using the target workload and approved staging capacity. Approved rollback and savepoint restart are exercised by separate CI tests. The runner creates test credentials and tears down the staging resources when it exits.


### Replay a public production data sample

Run `bash scripts/staging-pipeline.sh --wikimedia` through the staging fixture with the collector and viewer credentials already configured. For a Sentinel instance on the same test host, set `SENTINEL_PILOT_URL` to its loopback address. The optional mode fetches 80 recent English Wikipedia edits using one read-only API request. It retains only before-and-after byte counts; the temporary sample is removed at the end of the test.

The staging pipeline checks Flink's byte totals by change direction before and after pausing its own TaskManager. It verifies healthy lag opens no incident, a backlog opens an investigation, downstream impact is identified, lag returns to zero, and no remediation runs. This exercises real public input and a controlled staging failure. A customer's production service would require separate authorization and validation. [MediaWiki RecentChanges API](https://www.mediawiki.org/wiki/API:RecentChanges)
