CREATE TABLE IF NOT EXISTS incidents (
    tenant TEXT, id INTEGER, pipeline TEXT NOT NULL, status TEXT NOT NULL,
    opened TEXT NOT NULL, updated TEXT NOT NULL, cycle INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS active_pipeline
    ON incidents(tenant,pipeline) WHERE status <> 'resolved';
CREATE TABLE IF NOT EXISTS evidence (
    tenant TEXT, event_id TEXT, incident INTEGER, pipeline TEXT NOT NULL,
    timestamp TEXT NOT NULL, source TEXT NOT NULL, signal TEXT NOT NULL,
    resource TEXT NOT NULL, value DOUBLE PRECISION NOT NULL, threshold DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (tenant,event_id),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE INDEX IF NOT EXISTS evidence_timeline ON evidence(tenant,incident,timestamp);
CREATE INDEX IF NOT EXISTS evidence_timeline_cursor ON evidence(tenant,incident,timestamp,event_id);
CREATE INDEX IF NOT EXISTS pipeline_evidence ON evidence(tenant,pipeline,timestamp);
CREATE INDEX IF NOT EXISTS expected_source_evidence
    ON evidence(tenant,pipeline,source,resource,signal,timestamp);
CREATE TABLE IF NOT EXISTS lineage (
    tenant TEXT, upstream TEXT, downstream TEXT,
    PRIMARY KEY (tenant,upstream,downstream)
);
CREATE TABLE IF NOT EXISTS actions (
    tenant TEXT, incident INTEGER, cycle INTEGER, kind TEXT NOT NULL,
    state TEXT NOT NULL, actor TEXT, executed TEXT, expected TEXT NOT NULL,
    PRIMARY KEY (tenant,incident,cycle),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE TABLE IF NOT EXISTS incident_memory (
    tenant TEXT, incident INTEGER, pipeline TEXT NOT NULL, resolved TEXT NOT NULL,
    diagnosis TEXT NOT NULL, action TEXT NOT NULL, evidence TEXT NOT NULL,
    PRIMARY KEY (tenant,incident),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE INDEX IF NOT EXISTS memory_recent ON incident_memory(tenant,resolved DESC);

CREATE TABLE IF NOT EXISTS incident_analyses (
    tenant TEXT, incident INTEGER, generated TEXT NOT NULL, snapshot_size INTEGER NOT NULL,
    hypotheses TEXT NOT NULL,
    PRIMARY KEY (tenant,incident),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);

CREATE TABLE IF NOT EXISTS notification_outbox (
    delivery_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, incident INTEGER NOT NULL,
    event TEXT NOT NULL, pipeline TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    due TEXT NOT NULL, delivered TEXT,
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE INDEX IF NOT EXISTS notification_due ON notification_outbox(due) WHERE delivered IS NULL;

CREATE TABLE IF NOT EXISTS memory_vectors (
    tenant TEXT NOT NULL, incident INTEGER NOT NULL, model TEXT NOT NULL, vector TEXT NOT NULL,
    PRIMARY KEY (tenant,incident,model),
    FOREIGN KEY (tenant,incident) REFERENCES incident_memory(tenant,incident)
);

CREATE TABLE IF NOT EXISTS action_requests (
    tenant TEXT NOT NULL, incident INTEGER NOT NULL, cycle INTEGER NOT NULL, actor TEXT NOT NULL,
    PRIMARY KEY (tenant,incident,cycle),
    FOREIGN KEY (tenant,incident,cycle) REFERENCES actions(tenant,incident,cycle)
);

CREATE TABLE IF NOT EXISTS ai_request_budget (
    tenant TEXT NOT NULL, actor TEXT NOT NULL, day TEXT NOT NULL,
    calls INTEGER NOT NULL CHECK (calls > 0),
    PRIMARY KEY (tenant,actor,day)
);
CREATE INDEX IF NOT EXISTS ai_budget_day ON ai_request_budget(day);

CREATE TABLE IF NOT EXISTS request_rate (
    tenant TEXT NOT NULL, actor TEXT NOT NULL, bucket TEXT NOT NULL,
    period BIGINT NOT NULL, requests INTEGER NOT NULL CHECK (requests > 0),
    PRIMARY KEY (tenant,actor,bucket)
);

CREATE TABLE IF NOT EXISTS incident_redactions (
    tenant TEXT NOT NULL, incident INTEGER NOT NULL, redacted_at TEXT NOT NULL,
    PRIMARY KEY (tenant,incident),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
