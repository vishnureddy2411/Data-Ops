# Security controls and verification

- Bearer authentication sets the request tenant. PostgreSQL applies forced row-level security to tenant tables when the application uses its restricted database role. Tenant isolation, operator permissions, and denial of unscoped PostgreSQL access are exercised in CI.
- Browser SSO uses a fixed provider, an authorization-code exchange with PKCE, and an HTTPS-only session cookie. Cookie-authenticated mutations require the configured browser origin.
- Live approval, rejection, and execution require the action cycle returned by incident details. The dashboard includes it automatically. A stale request cannot approve a replacement plan. The Kubernetes deployment defaults to a separate approver for live actions. Recovery uses the stricter of the prior and current thresholds for a monitored resource.
- The dashboard restricts scripts and network requests to its own origin and blocks framing. API responses disable caching. API write bodies are limited to 256 KiB. The UI clears its token input after sign-in.
- CI scans resolved Python dependencies for published advisories and scans Git history for credentials. Workflow actions use reviewed commit SHAs, and the Flink test packages are checked against pinned SHA-256 digests.

Production verification still requires access to the target. Check HTTPS and ingress request limits, database certificate verification, identity-provider claims and role mapping, registry and Kubernetes access, collector credential rotation, and backup access. Run tests against the deployed service with separate tenant identities. Scanners cover known signatures and advisories. Review application and configuration changes as part of the release.

Report suspected security issues privately to the repository owner. Keep credentials and customer evidence out of public GitHub issues.

## AI request budgets

Reasoning and embedding requests share a PostgreSQL-backed UTC-day budget across API replicas. The defaults are 10 provider calls per authenticated actor and 100 across the installation. Configure `SENTINEL_AI_CALLS_PER_ACTOR_DAY` and `SENTINEL_AI_CALLS_GLOBAL_DAY` as nonnegative integers. A zero global limit blocks provider calls. Failed calls consume their reservation because the provider may already have processed the request. Limits reset at midnight UTC. Exhausted requests receive HTTP 429 and a Retry-After header. These limits count calls. Configure any monetary cap and spending alerts at the provider.

The CI security job publishes a CycloneDX SBOM for the audited Python requirements. The release readback job scans the exact tested image with Trivy and publishes the report. Review findings and record dispositions before an approved deployment.

Authenticated ingestion shares a fixed one-minute limit across evidence and lineage routes. Remediation planning and actions share a separate limit. The default allowances per tenant and actor are 6,000 ingestion calls and 60 action calls per minute. Set positive integers in `SENTINEL_INGEST_PER_MINUTE` and `SENTINEL_ACTION_PER_MINUTE` consistently across replicas. The PostgreSQL counter is shared across replicas. AI routes have the separate daily budget described above. Set network, authentication and HTTP concurrency limits on the target ingress.
