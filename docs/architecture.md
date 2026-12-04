# DataOps Sentinel architecture

The collector runs alongside the systems it reads. It uses a tenant-specific credential to post normalized observations to Sentinel. The API and database own incident state. The dashboard reads the same API and uses the same approval controls as automation.

```mermaid
flowchart LR
    Kafka --> Collector
    Flink --> Collector
    Kubernetes --> Collector
    Prometheus --> Collector
    Iceberg --> Collector
    Collector --> API
    OpenLineage --> API
    API <--> Database[(SQLite or PostgreSQL)]
    Dashboard <--> API
    API --> Advisory[Opt-in diagnosis and embeddings]
    API --> Rollback[Approved Kubernetes rollback]
    Database --> Workers[Verification and notifications]
    Workers --> Slack
```

## Incident state

```mermaid
stateDiagram-v2
    [*] --> investigating: threshold breach
    investigating --> awaiting_approval: plan
    awaiting_approval --> investigating: reject
    awaiting_approval --> approved: approve
    approved --> investigating: stale deployment or policy
    approved --> verifying: action accepted
    verifying --> investigating: failed or timed out
    verifying --> resolved: rollout and telemetry verified
    resolved --> [*]
```

Tenant IDs are derived from the credential and applied to incident, evidence, lineage, action, history, and notification queries. SQLite serializes state-changing transactions. PostgreSQL serializes that work per tenant using transaction-scoped advisory locks. Migration and audit checks run against both stores. PostgreSQL applies forced row-level security as a second layer under a non-superuser application role. Request transactions set the authenticated tenant, and trusted maintenance transactions opt in to system scope.

Live rollback is an optional Kubernetes image-operation adapter. Its plan binds the exact tenant, pipeline, Deployment, container, approved image digests, and configured policy. Kubernetes resource-version tests and a marker make mutations conditional and let operators recheck uncertain outcomes. The verification step reads Kubernetes rollout status and evaluates post-action telemetry. The advisory model does not have approval or execution credentials.

## Implementation status

| Area | Implemented | Still open |
|---|---|---|
| Foundations and collection | SQLite and PostgreSQL, local Compose, CI, Kafka, Flink, Kubernetes, Prometheus, Iceberg and deployment evidence ingestion | Validation against the target organization's credentials, brokers, exporters, and catalog configuration |
| Detection and diagnosis | Tenant-scoped incident grouping, timeline, deterministic ranking, opt-in evidence-linked model suggestions | Historical benchmark corpus and formal accuracy targets |
| Lineage | OpenLineage-compatible input, downstream graph traversal, snapshot freshness | Live producer and catalog onboarding |
| Policy and remediation | Operator approval, simulated execution, allowlisted Kubernetes image rollback and stateful Flink restart | Additional action catalog, production policy integration, and customer staging sign-off |
| Verification and memory | Time windows, background checks, recovery history, feature similarity, optional embedding search | Consolidation jobs and measured gains from historical incidents |
| Enterprise and release | OIDC bearer validation and browser sign-in, audit triggers, shared PostgreSQL, Kubernetes deployment base and HTTPS ingress template, staging recovery drill and load checks | Target IdP and secrets integration, persistent production rollout, workload-specific capacity and recovery targets, and pilot sign-off |
