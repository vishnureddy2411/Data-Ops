# DataOps Sentinel product and engineering audit

Sentinel addresses a specific operator problem. An alert may show Kafka lag without showing the related Flink behavior, the downstream impact, or whether a response restored the pipeline. The evidence timeline, lineage, and approval history give the operator a single record for those questions. The first production milestone should be monitor-only on one known pipeline. Measure detection delay, missed incidents, unnecessary alerts, and agreement with the operator's dashboard before enabling live remediation.

## Findings addressed in this pass

| Finding | Change and verification |
|---|---|
| A quiet incident queue could be mistaken for healthy telemetry | The Telemetry page lists the latest health observation by pipeline and source, including observations that did not trigger an incident. It distinguishes recent from stale at a displayed five-minute threshold. Results are tenant-scoped and paginated. |
| Requests could accumulate while uploading a body or waiting on the API | Each application worker defaults to 64 in-flight API requests and returns HTTP 503 with `Retry-After` when full. Uploads for POST, PUT, and PATCH have a 10-second deadline and retain the existing 256-KiB limit. Liveness and readiness endpoints are served outside API admission. Set `SENTINEL_API_CONCURRENCY` to tune per-worker capacity. |

These controls contribute evidence for AUD-095, AUD-097, and AUD-107. The workbook statuses stay open pending the remaining scope described below.

## Monitor-only follow-up implemented

The [pilot overlay and competitive comparison](monitor-only-pilot.md) describe the new deployment mode, expected-source configuration, and audited manual closure. These changes are awaiting verification.

## Remaining risks and acceptance criteria

| Priority | Risk | Evidence needed to close |
|---|---|---|
| High | Expected readings can show missing and stale data in the dashboard. Alert delivery and source error classification are still open. | Configure and verify expected readings, then implement and validate unattended alert routing with the pilot operator. |
| High | Monitor-only incidents can be closed by an operator with an audited outcome. | Verify manual closure, subsequent breach handling, and the distinction between closure and verified remediation. |
| High | Diagnostic scores are rule rankings. Accuracy on representative incidents is unknown. | Compare ranked hypotheses and downstream impact with confirmed incidents on an operator-approved corpus, including failures with no recent deployment. |
| High | The dashboard pages evidence and audit history. Incident diagnosis still reads the full evidence timeline, and the compatibility API can return complete histories. Telemetry groups stored evidence when queried. The API limit is per worker. | Bound evidence, audit, and analysis reads while retaining correct verification. Test query plans and workload growth on PostgreSQL, and verify aggregate edge limits and end-to-end request deadlines on the chosen ingress. |
| High | Production identity, backup recovery, notifications, and operating ownership have only been rehearsed or specified. | Exercise the actual identity provider, restore, alert routing, and escalation on the approved deployment. Obtain sign-off from its operator. |
| High | Privacy handling and provider spend controls remain incomplete. | Verify authorized access, correction, export, deletion, and retention procedures. Reconcile optional AI usage and spend with provider billing and test alerts and emergency controls. |

The Azure staging replay establishes that Sentinel can detect a controlled interruption on a real public-data sample. Sustained production monitoring and independent operator validation remain open.
