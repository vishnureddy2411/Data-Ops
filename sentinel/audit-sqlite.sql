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
