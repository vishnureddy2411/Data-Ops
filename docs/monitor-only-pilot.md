# Monitor-only pilot

Use the [monitor-only deployment overlay](../deploy/pilot) for an initial operator pilot. It inherits the production placeholders. Supply the approved image digest, ingress hostname, TLS, database, identity, and runtime settings described in the [operator runbook](operator-runbook.md). Run the normal schema migration before deploying. Use one tenant, one pipeline, a collector with read-only source access, and a human operator account. Use a viewer account for participants who only need to inspect incidents. Omit Kubernetes mutation permissions, live remediation target policies, and optional AI provider credentials for this pilot.

`SENTINEL_MONITOR_ONLY=1` blocks new plans, approvals, and execution at the API. An operator can reject a pending plan or read verification results. When converting an existing instance, reconcile already-approved or in-flight actions before switching. Keep the collector on its own tenant-scoped ingestion identity.

Set `SENTINEL_EXPECTED_SOURCES` to the JSON in [expected-sources.json](../examples/expected-sources.json), adjusted to the actual tenant, pipeline, source, resource, and signal values emitted by the collector. Base each maximum age on its polling interval and expected delays. The configuration accepts up to 100 expected readings per tenant. On **Telemetry**, expected readings appear as **Missing**, **Stale**, or **Recent**. This is a dashboard view and a tenant-scoped API. The pilot still needs alert routing and evaluation for absent data before relying on it for unattended response.

An operator can close an **Investigating** incident as **Recovered outside Sentinel** or **False positive** and record a short reason. The audit trail records the decision. A manual closure stays out of **Verified recoveries** and the recovery memory. Repeated new breaches can open a new incident. Keep customer data and secrets out of closure notes.

## Market comparison

| Reference product | Documented workflow | What Sentinel implements |
|---|---|---|
| Datadog Data Streams Monitoring | Kafka lag monitors use topic and consumer-group context and can feed a response workflow. | Pilot configuration binds expected readings to explicit pipeline resources. The API blocks remediation during the initial monitoring period. [Datadog monitors and automation](https://docs.datadoghq.com/data_streams/kafka/monitors_and_automation/) |
| Grafana Alerting | No Data and Error are distinct alert evaluation states. | The dashboard separates missing observations and stale data from recent observations. Collector errors and scheduled no-data notifications remain separate work. [Grafana No Data and Error states](https://grafana.com/docs/grafana/latest/alerting/fundamentals/alert-rule-evaluation/nodata-and-error-states/) |
| Monte Carlo | Operators triage incidents in the context of data freshness, lineage, and downstream impact. | Sentinel links streaming evidence to downstream assets and records an operator disposition when the incident ends outside of Sentinel. [Monte Carlo data observability](https://info.montecarlo.ai/solutions/data-observability-platform) |

## Evidence to collect when testing resumes

Agree on alert and downstream freshness thresholds with the pipeline owner. Use the operator's dashboard or incident log as a reference. For each reference incident, record its start, Sentinel's detection time, the signals and assets it identified, and the operator's outcome. Count missed incidents against the reference and false positives against Sentinel's detections. Report the total observation window and incident count with the results. A quiet window is evidence about routine operation and alert volume. Live detection and recovery need an observed incident or an approved rehearsal.

## Private first release

Use [deploy/private](../deploy/private) for the first Edit Pulse release. The
overlay keeps Sentinel monitor-only and removes the public Ingress. The Service
is reachable inside the cluster. For interactive access, an authorized operator
can forward the Service to loopback from an authenticated Kubernetes session.
The public Edit Pulse dashboard is a separate workload.

Before applying, use a deployment-specific overlay to pin the verified image
digest and provision the runtime Secret and PostgreSQL connection with
certificate verification. Apply the schema migration first. Run server-side
preflight, then verify authenticated access, Slack receipt, a restore into an
isolated PostgreSQL database, and recovery after restarting an application pod.
Use the approved Azure spending limit and retain the shutdown schedule for
time-boxed trials.
