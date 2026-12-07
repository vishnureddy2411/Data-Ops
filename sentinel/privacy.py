"""Export or redact the mutable payload of a single tenant's resolved incident."""

import argparse
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path

from .storage import database

PAYLOAD_TABLES = ("memory_vectors", "incident_memory", "incident_analyses", "evidence")
EXPORT_TABLES = ("actions", "action_requests", "audit", "incident_redactions", *PAYLOAD_TABLES)


def incident_row(db, tenant, incident):
    row = db.execute("SELECT * FROM incidents WHERE tenant=? AND id=?", (tenant, incident)).fetchone()
    if not row:
        raise ValueError("Incident not found in this tenant")
    return dict(row)


def export_incident(tenant, incident, destination):
    with database(tenant) as db:
        db.lock(tenant)
        entry = incident_row(db, tenant, incident)
        # Exclusive creation prevents overwriting a file or following a destination symlink.
        descriptor = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as output:
                write_record(output, "incidents", entry)
                for table in EXPORT_TABLES:
                    for row in db.execute(f"SELECT * FROM {table} WHERE tenant=? AND incident=?",
                                          (tenant, incident)):
                        write_record(output, table, dict(row))
        except BaseException:
            destination.unlink(missing_ok=True)
            raise


def write_record(output, table, record):
    output.write(json.dumps({"table": table, "record": record}) + "\n")


def redact_incident(tenant, incident, *, actor, case, apply=False):
    if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,99}", item) for item in (actor, case)):
        raise ValueError("Use a short actor ID and case reference without spaces")
    key = (tenant, incident)
    with database(tenant) as db:
        db.lock(tenant)
        entry = incident_row(db, tenant, incident)
        if entry["status"] != "resolved":
            raise ValueError("Only resolved incidents are eligible for payload redaction")
        existing = db.execute("SELECT 1 FROM incident_redactions WHERE tenant=? AND incident=?", key).fetchone()
        if existing:
            return {"status": "already_redacted", "removed": {}}
        counts = {
            table: db.execute(f"SELECT COUNT(*) AS count FROM {table} WHERE tenant=? AND incident=?", key)
            .fetchone()["count"] for table in PAYLOAD_TABLES
        }
        if not apply:
            return {"status": "dry_run", "eligible_rows": counts}
        stamp = datetime.now(UTC).isoformat(timespec="microseconds")
        for table in PAYLOAD_TABLES:
            db.execute(f"DELETE FROM {table} WHERE tenant=? AND incident=?", key)
        db.execute("INSERT INTO incident_redactions VALUES (?,?,?)", (*key, stamp))
        db.execute("INSERT INTO audit(tenant,incident,timestamp,actor,event) VALUES (?,?,?,?,?)",
                   (*key, stamp, actor, f"Incident payload redacted per privacy case {case}"))
        return {"status": "redacted", "removed": counts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--incident", required=True, type=int)
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export")
    export.add_argument("--output", required=True, type=Path)
    redact = commands.add_parser("redact")
    redact.add_argument("--actor", required=True)
    redact.add_argument("--case", required=True)
    redact.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        if args.command == "export":
            export_incident(args.tenant, args.incident, args.output)
        else:
            print(json.dumps(redact_incident(args.tenant, args.incident,
                                            actor=args.actor, case=args.case, apply=args.apply)))
    except (ValueError, FileExistsError) as error:
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    main()
