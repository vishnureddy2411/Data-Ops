# DataOps Sentinel project report

December 7, 2026

## Decision

The self-operated public pilot can run within the approved Azure window. General production release remains open. The project can continue with Edit Pulse while the independent operator invitation remains optional.

| Area | Evidence |
|---|---|
| Public deployment | Azure served the live [Edit Pulse dashboard](https://edit-pulse-135-225-28-217.swedencentral.cloudapp.azure.com/) over HTTPS. HTTP redirected to HTTPS. The public hostname returned 404 for Sentinel configuration, API docs and runtime credentials. The operator API is bound to loopback. |
| Data delivery | The public snapshot contained 60 consecutive minute buckets from 10:56 a.m. to 11:55 a.m. Eastern and 8,571 edits at the time of the spot check. The final bucket was still being populated. The snapshot verifies aggregate delivery for that window. Continuous site uptime and independent visitors were not measured. |
| Detection and recovery | A controlled pause on the Azure Flink worker produced a failed-checkpoint incident. Healthy checkpoints and fresh summaries returned after the worker resumed. Sentinel recorded zero remediation actions. The collector now registers the dashboard downstream and continues measuring freshness during missing or empty snapshots. The collector update has local regression coverage. |
| Independent pipeline replay check | The [self-operated GitHub Actions live run](https://github.com/vishnureddy2411/Data-Ops/actions/runs/47583590352) processed 421 live edits, matched downstream totals exactly, detected lag at 101 against a threshold of 100, and reached zero after the worker resumed. |
| Spend | The existing VM was reused. Estimated compute for up to 23 hours is about $2, plus existing disk and IP costs and any traffic charges. The final check is scheduled for 9:10 p.m. Eastern on December 6 and Azure auto-shutdown for 9:20 p.m. Eastern. Charges and actual shutdown still need billing and state confirmation. |

## December 7 Azure verification

- **Live data and HTTPS.** Two successive public snapshots at 10:58 and 10:59 a.m. Eastern contained 105 and 164 edits across three and four minute buckets, respectively. HTTP redirected to HTTPS, and the public configuration, API docs, and environment file routes returned 404. The Flink job was running and Sentinel reported monitor-only mode with demo mode disabled.
- **Pilot database recovery.** A backup of the Azure pilot SQLite database restored into a separate file and passed integrity and foreign-key checks. The restored copy contained 1 incident, 39,954 evidence records, and 1 audit entry.
- **Live Slack delivery.** A labeled telemetry event sent to the deployed Sentinel API opened test incident #2. The notification outbox recorded successful delivery and the matching message appeared in the private `#sentinel-test` channel at 12:58 p.m. Eastern. The webhook was transferred as an Azure protected Run Command parameter and stored in a root-only environment file read by the Sentinel service. This test used the investigation notification for one incident.
- **Production decision.** The single-VM monitor-only pilot passed these spot checks. General launch still needs verification on a production deployment with its registry image digest, TLS ingress and PostgreSQL configured. Prove backup restoration for that deployment, validate availability and alert routing against its operating targets, and close or explicitly accept the remaining high findings. A third-party pipeline is optional for these checks.

## Private PostgreSQL deployment on Azure

The time-boxed deployment on the existing Sweden Central VM used source commit
`60a43b41133cc52c6ddd5d262ba5943b921429d4` from a successful main workflow and
ran the resulting container by its local immutable image ID
`sha256:92facd5cc1bd6bd32700e89c49c77ba3620fc9663e2d9840c6bf40614d04c965`.
PostgreSQL 16 ran by its pulled image digest. It had no host-published port.
Sentinel's host listener was bound to loopback, and the database connection
used certificate and hostname verification. Application and schema migration
used separate database roles.

- Unauthenticated incident access returned 401. An authenticated viewer could
  read the test incident, a different tenant received 404, and monitor-only
  mode blocked remediation.
- A PostgreSQL logical backup restored into a separate database. A second
  instance of the same application read the incident, evidence, and audit
  history using its restricted database role.
- The original application container restarted and read the same incident
  from the original database.

This deployment used Docker on one Azure VM. Kubernetes pod replacement was
verified independently in CI. The live Edit Pulse and Slack checks ran on the
earlier pilot. A continuous private release still needs an operating window,
a durable off-host backup destination, and live workload and alert checks on
the PostgreSQL-backed configuration.

## Azure security and performance recheck

The private PostgreSQL deployment rejected unauthenticated incident requests and
cross-tenant reads. It retained monitor-only mode, browser isolation headers,
a loopback application binding, an unpublished PostgreSQL port, TLS on
application database sessions, and forced row-level security on the incident,
evidence, and audit tables. Configuration and backup files were root-only.

Set each container to one vCPU, with 512 MiB for Sentinel and 768 MiB for
PostgreSQL. Each round ran 240 authenticated, read-only requests at concurrency
eight against incident summary, list, and detail. Endpoint p95 was 42.0–59.4 ms
before changes and 34.9–46.0 ms after both patched images were in service.
All requests in those rounds succeeded. These were same-VM measurements on
the small validation database.

Updated the PostgreSQL operating-system packages, removed the unused gosu
binary, and started PostgreSQL directly as postgres. Removed pip from the
Sentinel runtime. The exact-image Trivy rescan reported no findings with a
published fix in either image. Sentinel had no high or critical findings.
PostgreSQL retained 3 critical and 91 high findings without a published fix in
the scan. Track those findings before an always-on release.

## Readiness workbook

All 230 original items remain accounted for. The [readiness workbook](DataOps-Sentinel-Production-Readiness-Audit.xlsx) now records 74 Pass, 8 Fail, 132 Needs Review and 16 N/A. The four newly verified checks cover public isolation of internal endpoints, HTTPS redirection, operator sorting/filtering/search/pagination, and the live pilot smoke test. The pass rate excludes the 16 N/A items.

## Remaining work without a partner

- **AUD-095, AUD-097, AUD-107**. Bound internal diagnosis and legacy responses and verify total request ceilings and timeouts at the ingress.
- **AUD-112, AUD-225**. Add provider usage and cost attribution, then verify billing alerts and emergency shutdown behavior using the actual provider configuration.
- **AUD-137, AUD-157**. Define the data lifecycle and authorized export, correction and deletion procedures, including append-only audit and backup retention.
- **AUD-221**. Assign accountable owners and close or formally accept critical and high findings before a general launch.
- Collect longer-run availability and resource use, and verify alert routing and restore on the selected production deployment. The current site is a single-VM pilot and has a finite operating window.

The optional [partner invitation](https://github.com/vishnureddy2411/Data-Ops/issues/15) remains available for independent validation. It is not a dependency for the work listed above.

## Release hardening under verification

The release candidate uses Ubuntu 24.04 LTS with Python 3.12 and an explicit non-root UID. Compare the CI image scan with the earlier Debian-based scan before updating security checklist results.

Incident detail includes full inline evidence, action and audit histories only up to 1,000 entries per collection. Larger incidents return a 409 with directions to use compact detail and the paged evidence and audit endpoints. Compact diagnosis queries select the earliest breaches and matching deployment context without loading every raw observation. Analysis and recovery verification still use the full timeline.

The production Kubernetes overlay configures a 15-second PostgreSQL statement deadline for tenant transactions. This does not replace the ingress request deadline or provide a cluster-wide concurrency limit. Backup, alert routing, retention and privacy procedures must still be verified on the deployment.
