PRAGMA foreign_keys = ON;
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
    resource TEXT NOT NULL, value REAL NOT NULL, threshold REAL NOT NULL,
    PRIMARY KEY (tenant,event_id),
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE INDEX IF NOT EXISTS evidence_timeline ON evidence(tenant,incident,timestamp);
CREATE INDEX IF NOT EXISTS pipeline_evidence ON evidence(tenant,pipeline,timestamp);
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
CREATE TABLE IF NOT EXISTS audit (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT NOT NULL,
    incident INTEGER NOT NULL, timestamp TEXT NOT NULL, actor TEXT NOT NULL,
    event TEXT NOT NULL,
    FOREIGN KEY (tenant,incident) REFERENCES incidents(tenant,id)
);
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit
BEGIN SELECT RAISE(ABORT,'audit is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit
BEGIN SELECT RAISE(ABORT,'audit is append-only'); END;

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
