import json
import os
import stat
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi.testclient import TestClient

from sentinel.app import app
from sentinel.privacy import export_incident, redact_incident
from sentinel.storage import database
from test_workflow import IncidentFixture


class IncidentPrivacy(IncidentFixture):
    def test_export_and_redaction_retains_audit_and_survives_restart(self):
        incident = int(self.incident.rsplit("/", 1)[1])
        kwargs = dict(actor="privacy-operator", case="CASE-231")
        with self.assertRaisesRegex(ValueError, "Only resolved"):
            redact_incident("sandbox", incident, **kwargs, apply=True)
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        self.client.post("/api/demo/recovery").raise_for_status()
        self.post("verify", "resolved")
        with database("sandbox") as db:
            db.execute("INSERT INTO memory_vectors VALUES (?,?,?,?)", ("sandbox", incident, "fixture", "[1]"))
        with self.assertRaisesRegex(ValueError, "not found"):
            redact_incident("other", incident, **kwargs, apply=True)

        with TemporaryDirectory() as directory:
            path = Path(directory) / "incident.jsonl"
            export_incident("sandbox", incident, path)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            records = [json.loads(line) for line in path.read_text().splitlines()]
            self.assertTrue(all(row["record"]["tenant"] == "sandbox" for row in records))
            self.assertIn("evidence", {row["table"] for row in records})
            self.assertIn("audit", {row["table"] for row in records})
            with self.assertRaises(FileExistsError):
                export_incident("sandbox", incident, path)

        preview = redact_incident("sandbox", incident, **kwargs)
        self.assertGreater(preview["eligible_rows"]["evidence"], 0)
        self.assertEqual(preview["eligible_rows"]["memory_vectors"], 1)
        self.assertTrue(self.client.get(self.incident).json()["evidence"])
        result = redact_incident("sandbox", incident, **kwargs, apply=True)
        self.assertEqual(result["removed"], preview["eligible_rows"])
        self.assertEqual(redact_incident("sandbox", incident, **kwargs, apply=True)["status"], "already_redacted")
        detail = self.client.get(self.incident).json()
        self.assertEqual(detail["evidence"], [])
        self.assertIn("CASE-231", detail["audit"][-1]["event"])
        self.assertFalse(detail["manually_closed"])
        self.assertFalse(self.client.get("/api/incidents").json()[0]["manually_closed"])
        self.assertEqual(self.client.get("/api/incidents/summary").json()["resolved"], 1)
        self.assertEqual(self.client.get("/api/memory").json(), [])

        if not os.getenv("SENTINEL_TEST_POSTGRES"):
            with TestClient(app) as restarted:
                restarted.headers["Authorization"] = "Bearer sentinel-demo-local"
                self.assertEqual(restarted.get("/api/memory").json(), [])
