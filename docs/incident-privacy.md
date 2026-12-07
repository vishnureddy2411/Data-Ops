# Incident data requests

Use Sentinel's offline maintenance command to export one incident or redact its mutable payload. Run it in the approved maintenance environment with tenant-scoped database credentials. The HTTP application has no redaction endpoint. The production runtime database role should retain its existing permission limits.

Before acting on a real request, verify the requester's identity, tenant and incident scope through your support process. Record the approval under a case reference, check legal holds and applicable retention, and restrict access to the resulting archive. Use a protected location for exports and follow the approved delivery and disposal procedure.

```bash
python -m sentinel.privacy --tenant TENANT --incident 42 export --output /protected/incident-42.jsonl
python -m sentinel.privacy --tenant TENANT --incident 42 redact --actor PRIVACY_OPERATOR --case CASE_ID
```

The export creates a new owner-only JSON Lines file. The redaction command previews the affected row counts by default. After authorization, add `--apply` to redact a resolved incident. On PostgreSQL the maintenance identity needs SELECT on the scoped tables, DELETE on evidence, analyses, recovery memory and vectors, INSERT on redaction markers and audit, and sequence USAGE. On SQLite the maintenance operator needs file access. Apply the schema migration first.

Redaction removes evidence linked to the incident, advisory diagnosis, recovery memory and derived vectors in one transaction. It preserves the incident shell, action metadata and append-only audit trail. A redaction marker prevents restart backfill from recreating the payload. The procedure does not remove unrelated pipeline evidence, provider records, logs, exported copies or backups. If those items are in scope, resolve them under the approved retention and backup policy. Keep real names or private data out of case references and audit text.

After a restore, reconcile approved redactions before opening access. This command is one part of a data-request workflow. Production identity verification, correction procedures, retention rules and obligations must be approved for the target deployment.
