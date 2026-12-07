# DataOps Sentinel project report

December 6, 2026

## Decision

The self-operated public pilot can run within the approved Azure window. General production release remains open. The project can continue with Edit Pulse while the independent operator invitation remains optional.

| Area | Evidence |
|---|---|
| Public deployment | Azure served the live [Edit Pulse dashboard](https://edit-pulse-135-225-28-217.swedencentral.cloudapp.azure.com/) over HTTPS. HTTP redirected to HTTPS. The public hostname returned 404 for Sentinel configuration, API docs and runtime credentials. The operator API is bound to loopback. |
| Data delivery | The public snapshot contained 60 consecutive minute buckets from 10:56 a.m. to 11:55 a.m. Eastern and 8,571 edits at the time of the spot check. The final bucket was still being populated. The snapshot verifies aggregate delivery for that window. Continuous site uptime and independent visitors were not measured. |
| Detection and recovery | A controlled pause on the Azure Flink worker produced a failed-checkpoint incident. Healthy checkpoints and fresh summaries returned after the worker resumed. Sentinel recorded zero remediation actions. The collector now registers the dashboard downstream and continues measuring freshness during missing or empty snapshots. The collector update has local regression coverage. |
| Independent pipeline replay check | The [self-operated GitHub Actions live run](https://github.com/vishnureddy2411/Data-Ops/actions/runs/47583590352) processed 421 live edits, matched downstream totals exactly, detected lag at 101 against a threshold of 100, and reached zero after the worker resumed. |
| Spend | The existing VM was reused. Estimated compute for up to 23 hours is about $2, plus existing disk and IP costs and any traffic charges. The final check is scheduled for 9:10 p.m. Eastern on December 6 and Azure auto-shutdown for 9:20 p.m. Eastern. Charges and actual shutdown still need billing and state confirmation. |

## Readiness workbook

All 230 original items remain accounted for. The [readiness workbook](DataOps-Sentinel-Production-Readiness-Audit.xlsx) now records 74 Pass, 8 Fail, 132 Needs Review and 16 N/A. The four newly verified checks cover public isolation of internal endpoints, HTTPS redirection, operator sorting/filtering/search/pagination, and the live pilot smoke test. The pass rate excludes the 16 N/A items.

## Remaining work without a partner

- **AUD-095, AUD-097, AUD-107**. Bound internal diagnosis and legacy responses and verify total request ceilings and timeouts at the ingress.
- **AUD-112, AUD-225**. Add provider usage and cost attribution, then verify billing alerts and emergency shutdown behavior using the actual provider configuration.
- **AUD-137, AUD-157**. Define the data lifecycle and authorized export, correction and deletion procedures, including append-only audit and backup retention.
- **AUD-221**. Assign accountable owners and close or formally accept critical and high findings before a general launch.
- Collect longer-run availability, resource use, alert delivery, backup restore, and actual visitor evidence. The current site is a single-VM pilot and has a finite operating window.

The optional [partner invitation](https://github.com/vishnureddy2411/Data-Ops/issues/15) remains available for independent validation. It is not a dependency for the work listed above.

## Release hardening under verification

The release candidate uses Ubuntu 24.04 LTS with Python 3.12 and an explicit non-root UID. Compare the CI image scan with the earlier Debian-based scan before updating security checklist results.

Incident detail includes full inline evidence, action and audit histories only up to 1,000 entries per collection. Larger incidents return a 409 with directions to use compact detail and the paged evidence and audit endpoints. Compact diagnosis queries select the earliest breaches and matching deployment context without loading every raw observation. Analysis and recovery verification still use the full timeline.

The production Kubernetes overlay configures a 15-second PostgreSQL statement deadline for tenant transactions. This does not replace the ingress request deadline or provide a cluster-wide concurrency limit. Backup, alert routing, retention and privacy procedures must still be verified on the deployment.
