import json
import os
from concurrent.futures import ThreadPoolExecutor
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import TestCase, skipUnless
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient

from sentinel.app import app
from sentinel.storage import database, server_pool


class IncidentFixture(TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        test_url = os.getenv("SENTINEL_TEST_POSTGRES")
        database_url = ""
        if test_url:
            import psycopg
            from psycopg import sql
            from psycopg.conninfo import make_conninfo

            schema = "sentinel_test_" + uuid4().hex
            with psycopg.connect(test_url) as connection:
                connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

            def drop_schema():
                with psycopg.connect(test_url) as connection:
                    connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))

            self.addCleanup(drop_schema)
            database_url = make_conninfo(test_url, options=f"-csearch_path={schema}")
        self.enterContext(patch.dict(os.environ, {
            "SENTINEL_DATABASE_URL": database_url,
            "SENTINEL_DB": str(Path(directory) / "tests.db"),
            "SENTINEL_DEMO": "1",
            "SENTINEL_ACCOUNTS": """{
               "viewer":{"tenant":"sandbox","actor":"viewer","role":"viewer"},
               "other":{"tenant":"other","actor":"second","role":"operator"}
            }""",
        }))
        self.client = self.enterContext(TestClient(app))
        self.client.headers["Authorization"] = "Bearer sentinel-demo-local"
        result = self.client.post("/api/demo/incident")
        self.assertEqual(result.status_code, 200, result.text)
        self.incident = f"/api/incidents/{result.json()['incident_id']}"

    def post(self, operation, expected):
        if operation in {"approve", "reject", "execute"}:
            action = self.client.get(self.incident).json()["actions"][0]
            operation = f"{operation}?cycle={action['cycle']}"
        response = self.client.post(f"{self.incident}/{operation}")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["status"], expected)

    def signal(self, source, signal, resource, value, threshold, event_id):
        payload = dict(source=source, signal=signal, resource=resource, value=value,
                       threshold=threshold, event_id=event_id, pipeline="payments-enrichment",
                       timestamp=datetime.now(UTC).isoformat())
        response = self.client.post("/api/evidence", json=payload)
        self.assertEqual(response.status_code, 202, response.text)
        return payload


class Workflow(IncidentFixture):
    def test_demo_recovers_and_can_replay(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)
        before = self.client.get(self.incident).json()
        self.assertEqual(len(before["evidence"]), 4)
        self.assertEqual(before["evidence"][0]["signal"], "deployment")
        self.assertIn("dashboard/Payments health", before["impact"])
        self.assertEqual(len(before["hypotheses"][0]["evidence"]), 2)
        self.assertEqual(self.client.post(self.incident + "/execute").status_code, 409)
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        self.post("execute", "verifying")
        self.assertEqual(self.client.post(self.incident + "/verify").status_code, 409)
        self.assertEqual(self.client.post("/api/demo/recovery").status_code, 200)
        self.assertEqual(self.client.post("/api/demo/recovery").status_code, 200)
        self.post("verify", "resolved")
        self.post("verify", "resolved")
        result = self.client.get(self.incident).json()
        self.assertEqual(len(result["audit"]), 5)
        self.assertEqual(len(result["evidence"]), 10)
        memory = self.client.get("/api/memory", params={"q": "deployment"}).json()
        self.assertEqual([item["incident"] for item in memory], [result["id"]])
        self.assertEqual(self.client.get("/api/memory", params={"q": "%"}).json(), [])
        self.client.headers["Authorization"] = "Bearer other"
        self.assertEqual(self.client.get("/api/memory").json(), [])
        self.client.headers["Authorization"] = "Bearer sentinel-demo-local"
        new_incident = self.client.post("/api/demo/incident").json()["incident_id"]
        self.assertNotEqual(new_incident, result["id"])
        related = self.client.get(f"/api/incidents/{new_incident}").json()["related_recoveries"]
        self.assertEqual([entry["incident"] for entry in related], [result["id"]])

    def test_role_and_tenant_boundaries(self):
        self.post("plan", "awaiting_approval")
        self.client.headers["Authorization"] = "Bearer viewer"
        self.assertEqual(self.client.get(self.incident).status_code, 200)
        self.assertEqual(self.client.post(self.incident + "/approve").status_code, 403)
        self.client.headers["Authorization"] = "Bearer other"
        self.assertEqual(self.client.get("/api/incidents").json(), [])
        self.assertEqual(self.client.get(self.incident).status_code, 404)
        self.assertEqual(self.client.post(self.incident + "/approve").status_code, 404)
        del self.client.headers["Authorization"]
        self.assertEqual(self.client.get("/api/incidents").status_code, 401)

    def test_stale_revision_returns_to_investigation(self):
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.signal("git", "deployment", "k8s/payments-enrichment", 32, 0, "new-deploy")
        self.post("execute", "investigating")
        self.assertEqual(self.client.get(self.incident).json()["actions"][0]["state"], "stale")

    def test_failed_verification_and_event_deduplication(self):
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        signal = self.signal("kafka", "consumer_lag", "kafka/payments.raw", 25000, 10000, "persistent-lag")
        self.assertEqual(self.client.post("/api/evidence", json=signal).status_code, 202)
        self.assertEqual(self.client.post("/api/evidence", json={**signal, "value": 0}).status_code, 409)
        self.post("verify", "investigating")
        result = self.client.get(self.incident).json()
        self.assertEqual(len(result["evidence"]), 5)
        self.assertEqual(result["actions"][0]["state"], "failed")

    def test_advisory_analysis_requires_valid_evidence_and_is_audited(self):
        result = {"hypotheses": [{"title": "Recent deployment", "explanation": "Timing aligns",
                                  "evidence": ["fabricated"]}]}
        with patch.dict(os.environ, {"SENTINEL_REASONING_KEY": "test", "SENTINEL_REASONING_MODEL": "test"}):
            with patch("sentinel.reasoning.request_json") as provider:
                import json

                def response(*_):
                    return {"choices": [{"message": {"content": json.dumps(result)}}]}

                provider.side_effect = response
                self.assertEqual(self.client.post(self.incident + "/analyze").status_code, 502)
                result["hypotheses"][0]["evidence"] = ["demo-1-deployment"]
                self.assertEqual(self.client.post(self.incident + "/analyze").status_code, 200)
        detail = self.client.get(self.incident).json()
        self.assertEqual(detail["advisory"]["hypotheses"], result["hypotheses"])
        self.assertEqual(detail["status"], "investigating")
        self.assertEqual(detail["audit"][-1]["event"], "Generated advisory diagnosis")

    def test_incident_queue_pages_without_changing_totals(self):
        self.client.post("/api/evidence", json={
            "source": "kafka", "signal": "consumer_lag", "resource": "kafka/another", "value": 2,
            "threshold": 1, "event_id": "new-queue-item", "pipeline": "another-pipeline",
            "timestamp": datetime.now(UTC).isoformat(),
        }).raise_for_status()
        first = self.client.get("/api/incidents?limit=1")
        first.raise_for_status()
        first_id = first.json()[0]["id"]
        self.assertEqual(first.headers["x-next-before"], str(first_id))
        second = self.client.get(f"/api/incidents?limit=1&before={first_id}")
        self.assertEqual(len(second.json()), 1)
        self.assertLess(second.json()[0]["id"], first_id)
        self.assertNotIn("x-next-before", second.headers)
        summary = self.client.get("/api/incidents/summary").json()
        self.assertEqual(summary, {"open": 2, "awaiting_approval": 0, "resolved": 0})
        self.assertEqual(self.client.get("/api/incidents?limit=201").status_code, 422)

    def test_telemetry_paginates_latest_health_observations_by_tenant(self):
        reading = self.signal("kafka", "consumer_lag", "kafka/payments.raw", 0, 10000, "healthy-lag")
        response = self.client.get("/api/telemetry?limit=1")
        self.assertEqual(response.status_code, 200)
        report = response.json()
        self.assertEqual([item["source"] for item in report["observations"]], ["flink"])
        cursor = report["next"]
        report = self.client.get("/api/telemetry?limit=1", params={
            "after_pipeline": cursor["pipeline"], "after_source": cursor["source"],
        }).json()
        self.assertEqual(report["observations"], [{
            "pipeline": "payments-enrichment", "source": "kafka",
            "last_observed": datetime.fromisoformat(reading["timestamp"]).isoformat(timespec="microseconds"),
        }])
        self.assertIsNone(report["next"])
        self.assertEqual(self.client.get("/api/telemetry?after_pipeline=payments").status_code, 400)
        self.assertEqual(self.client.get("/api/telemetry", headers={
            "Authorization": "Bearer other",
        }).json()["observations"], [])

    def test_monitor_only_blocks_actions_and_audits_manual_closure(self):
        self.post("plan", "awaiting_approval")
        with patch.dict(os.environ, {"SENTINEL_MONITOR_ONLY": "1"}):
            for operation in ("plan", "approve", "execute"):
                self.assertEqual(self.client.post(self.incident + "/" + operation).status_code, 403)
            self.post("reject", "investigating")
            payload = {"outcome": "recovered_externally", "reason": "Operator observed normal throughput"}
            for account, status in (("viewer", 403), ("other", 404)):
                denied = self.client.post(self.incident + "/close", json=payload,
                                          headers={"Authorization": "Bearer " + account})
                self.assertEqual(denied.status_code, status)
            closed = self.client.post(self.incident + "/close", json=payload)
            self.assertEqual(closed.json(), {"status": "resolved", "manually_closed": True})
            self.assertEqual(self.client.post(self.incident + "/close", json=payload).status_code, 409)
            self.assertTrue(self.client.get(self.incident).json()["manually_closed"])
            self.assertTrue(self.client.get("/api/incidents").json()[0]["manually_closed"])
            self.assertEqual(self.client.get("/api/incidents/summary").json()["resolved"], 0)
            self.assertEqual(self.client.get("/api/memory").json(), [])
            self.assertIn(payload["reason"], self.client.get(self.incident + "/audit").json()["items"][0]["event"])
            next_id = self.client.post("/api/demo/incident").json()["incident_id"]
            self.assertNotEqual(self.incident, f"/api/incidents/{next_id}")

    def test_expected_telemetry_distinguishes_missing_stale_and_recent(self):
        expected = [
            {"pipeline": "payments-enrichment", "source": "kafka", "signal": "consumer_lag",
             "resource": resource, "max_age_seconds": 120}
            for resource in ("kafka/payments.raw", "kafka/old", "kafka/missing")
        ]
        older = (datetime.now(UTC) - timedelta(minutes=6)).isoformat()
        result = self.client.post("/api/evidence", json={
            **{key: value for key, value in expected[1].items() if key != "max_age_seconds"},
            "event_id": "old-observation", "value": 0, "threshold": 1, "timestamp": older,
        })
        self.assertEqual(result.status_code, 202)
        with patch.dict(os.environ, {"SENTINEL_EXPECTED_SOURCES": json.dumps({"sandbox": expected})}):
            response = self.client.get("/api/telemetry/expected").json()
            self.assertEqual([row["state"] for row in response], ["recent", "stale", "missing"])
            self.assertIsNone(response[-1]["last_observed"])
            other = self.client.get("/api/telemetry/expected", headers={"Authorization": "Bearer other"})
            self.assertEqual(other.json(), [])

    def test_incident_history_pages_preserve_full_detail_for_existing_clients(self):
        self.post("plan", "awaiting_approval")
        self.post("reject", "investigating")
        full = self.client.get(self.incident).json()
        compact = self.client.get(self.incident + "?include_history=false").json()
        self.assertEqual(compact["evidence"], [])
        self.assertEqual(compact["audit"], [])
        self.assertEqual(compact["hypotheses"], full["hypotheses"])

        for section in ("audit", "evidence"):
            with self.subTest(section=section):
                route = self.incident + "/" + section
                items = []
                parameters = {"limit": 1}
                for _ in full[section]:
                    response = self.client.get(route, params=parameters)
                    self.assertEqual(response.status_code, 200)
                    page = response.json()
                    items.extend(page["items"])
                    parameters.update(page["next"] or {})
                self.assertIsNone(page["next"])
                self.assertEqual([{k: v for k, v in item.items() if k != "sequence"} for item in items],
                                 list(reversed(full[section])))
                self.assertEqual(self.client.get(route, headers={"Authorization": "Bearer other"}).status_code, 404)

    def test_large_incident_requires_paging_and_keeps_compact_diagnosis(self):
        original = self.client.get(self.incident).json()
        identity = int(self.incident.rsplit("/", 1)[1])
        stamp = datetime.now(UTC).isoformat(timespec="microseconds")
        with database("sandbox") as db:
            db.executemany("INSERT INTO evidence VALUES (?,?,?,?,?,?,?,?,?,?)", [
                ("sandbox", f"long-history-{index:04}", identity, original["pipeline"], stamp,
                 "flink", "backpressure", "flink/payments-enrichment", 0.1, 0.65)
                for index in range(1000)
            ])
        legacy = self.client.get(self.incident)
        self.assertEqual(legacy.status_code, 409)
        self.assertIn("include_history=false", legacy.json()["detail"])
        compact = self.client.get(self.incident + "?include_history=false").json()
        self.assertEqual(compact["hypotheses"], original["hypotheses"])
        self.assertEqual(compact["impact"], original["impact"])
        self.assertEqual(compact["evidence"], [])
        self.assertEqual(len(self.client.get(self.incident + "/evidence").json()["items"]), 50)

    def test_rate_limit_resets_and_covers_operator_routes(self):
        with patch.dict(os.environ, {"SENTINEL_ACTION_PER_MINUTE": "1"}), \
                patch("sentinel.rate_limit.time") as clock:
            clock.time.return_value = 120
            self.post("plan", "awaiting_approval")
            denied = self.client.post(self.incident + "/approve")
            self.assertEqual(denied.status_code, 429)
            self.assertEqual(denied.headers["Retry-After"], "60")
            clock.time.return_value = 180
            self.post("approve", "approved")

    def test_ai_budget_reserves_before_provider_call(self):
        with patch.dict(os.environ, {"SENTINEL_REASONING_KEY": "test", "SENTINEL_REASONING_MODEL": "test",
                                     "SENTINEL_AI_CALLS_GLOBAL_DAY": "2", "SENTINEL_AI_CALLS_PER_ACTOR_DAY": "1"}), \
                patch("sentinel.reasoning.request_json", return_value={}) as provider:
            route = self.incident + "/analyze"
            self.assertEqual(self.client.post(route).status_code, 502)
            limited = self.client.post(route)
            self.assertEqual(limited.status_code, 429)
            self.assertGreater(int(limited.headers["Retry-After"]), 0)
            provider.assert_called_once()
            from sentinel.ai_budget import reserve
            from fastapi import HTTPException

            reserve({"tenant": "second", "actor": "another"})
            with self.assertRaises(HTTPException) as exhausted:
                reserve({"tenant": "third", "actor": "different"})
            self.assertEqual(exhausted.exception.status_code, 429)

    def test_concurrent_ingestion_groups_incident_and_audit_is_append_only(self):
        observed = datetime.now(UTC).isoformat()
        payload = dict(source="kafka", signal="consumer_lag", resource="kafka/topic", value=12500,
                       threshold=10000, pipeline="separate-pipeline", timestamp=observed)

        def send(index):
            return self.client.post("/api/evidence", json={**payload, "event_id": f"parallel-{index}"})

        with ThreadPoolExecutor(max_workers=6) as pool:
            responses = list(pool.map(send, range(12)))
        self.assertEqual([response.status_code for response in responses], [202] * 12)
        self.assertEqual(len({response.json()["incident_id"] for response in responses}), 1)
        with self.assertRaisesRegex(Exception, "append-only"):
            with database() as db:
                db.execute("DELETE FROM audit")

    def test_background_verification_waits_for_healthy_window_and_times_out(self):
        from sentinel.app import verify_pending

        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        self.assertEqual(self.client.post("/api/demo/recovery").status_code, 200)
        with patch.dict(os.environ, {"SENTINEL_VERIFY_MIN_SECONDS": "15"}):
            verify_pending()
        self.assertEqual(self.client.get(self.incident).json()["status"], "verifying")
        with database() as db:
            db.execute("UPDATE actions SET executed=? WHERE tenant=?",
                       ("2020-01-01T00:00:00+00:00", "sandbox"))
        with patch.dict(os.environ, {"SENTINEL_VERIFY_TIMEOUT_SECONDS": "30"}):
            verify_pending()
        detail = self.client.get(self.incident).json()
        self.assertEqual(detail["status"], "investigating")
        self.assertEqual(detail["audit"][-1]["actor"], "sentinel-verifier")
        self.assertEqual(detail["audit"][-1]["event"], "Recovery verification timed out")

    def test_metrics_report_tenant_scoped_counts(self):
        self.assertEqual(self.client.get("/ready").json(), {"status": "ready"})
        self.assertIn('sentinel_incidents{status="investigating"} 1', self.client.get("/api/metrics").text)
        self.client.headers["Authorization"] = "Bearer other"
        self.assertIn('sentinel_incidents{status="investigating"} 0', self.client.get("/api/metrics").text)
        del self.client.headers["Authorization"]
        self.assertEqual(self.client.get("/api/metrics").status_code, 401)

    def test_slack_notifications_are_retried_and_sent_once_after_success(self):
        from urllib.error import URLError

        from sentinel.notifications import flush

        with patch.dict(os.environ, {
            "SENTINEL_SLACK_WEBHOOKS": '{"sandbox":"SLACK_TEST"}',
            "SLACK_TEST": "https://hooks.slack.com/services/test",
        }), patch("sentinel.notifications.deliver") as deliver:
            self.post("plan", "awaiting_approval")
            self.post("plan", "awaiting_approval")
            deliver.side_effect = URLError("timeout")
            with self.assertLogs("sentinel.notifications", "WARNING"):
                flush()
            flush()
            self.assertEqual(deliver.call_count, 1)
            with database() as db:
                db.execute("UPDATE notification_outbox SET due=?", ("2020-01-01T00:00:00+00:00",))
            deliver.side_effect = None
            flush()
            flush()
            self.assertEqual(deliver.call_count, 2)
            self.assertEqual(deliver.call_args.args[1]["event"], "awaiting_approval")

    def test_semantic_search_only_uses_the_current_tenant_index(self):
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        self.assertEqual(self.client.post("/api/demo/recovery").status_code, 200)
        self.post("verify", "resolved")
        response = {"data": [{"index": 0, "embedding": [3, 4]}]}
        with patch.dict(os.environ, {"SENTINEL_EMBEDDING_KEY": "test", "SENTINEL_EMBEDDING_MODEL": "test"}), \
                patch("sentinel.embeddings.request_json", return_value=response) as provider:
            self.assertEqual(self.client.post("/api/memory/index").json(), {"indexed": 1})
            self.assertEqual(self.client.post("/api/memory/index").json(), {"indexed": 0})
            results = self.client.get("/api/memory/semantic?q=slowdown").json()
            self.assertEqual(results[0]["similarity"], 1)
            self.client.headers["Authorization"] = "Bearer other"
            self.assertEqual(self.client.get("/api/memory/semantic?q=slowdown").json(), [])
            self.assertEqual(provider.call_count, 2)

    def test_postgres_denies_unscoped_reads_and_cross_tenant_writes(self):
        if not os.getenv("SENTINEL_TEST_POSTGRES"):
            self.skipTest("PostgreSQL integration instance not configured")

        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo

        owner_url = os.environ["SENTINEL_DATABASE_URL"]
        role_name = "sentinel_test_role_" + uuid4().hex
        role = sql.Identifier(role_name)
        with psycopg.connect(owner_url) as admin:
            schema_name = admin.execute("SELECT current_schema()").fetchone()[0]
            schema = sql.Identifier(schema_name)
            admin.execute(sql.SQL("CREATE ROLE {} NOLOGIN NOSUPERUSER NOBYPASSRLS").format(role))
            admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, role))
            admin.execute(sql.SQL("GRANT SELECT, INSERT ON {}.incidents TO {}").format(schema, role))

        def drop_access():
            with psycopg.connect(owner_url) as admin:
                admin.execute(sql.SQL("DROP OWNED BY {}").format(role))
                admin.execute(sql.SQL("DROP ROLE {}").format(role))

        self.addCleanup(drop_access)
        options = f"-csearch_path={schema_name} -crole={role_name}"
        with patch.dict(os.environ, {"SENTINEL_DATABASE_URL": make_conninfo(owner_url, options=options)}):
            for tenant, count in ((None, 0), ("sandbox", 1), ("other", 0)):
                with database(tenant) as db:
                    result = db.execute("SELECT count(*) AS total FROM incidents").fetchone()
                    self.assertEqual(result["total"], count)
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                with database("sandbox") as db:
                    db.execute("INSERT INTO incidents VALUES (?,?,?,?,?,?,0)",
                               ("other", 100, "wrong-tenant", "investigating", "now", "now"))

    def test_request_log_uses_route_template_and_redacts_query(self):
        import json

        with self.assertLogs("uvicorn.error.sentinel.requests", level="INFO") as captured:
            response = self.client.get(self.incident + "?secret=should-never-be-logged")
        self.assertEqual(response.status_code, 200)
        event = json.loads(captured.records[-1].getMessage())
        self.assertEqual(event["request_id"], response.headers["x-request-id"])
        self.assertEqual(event["route"], "/api/incidents/{incident}")
        self.assertEqual(event["status"], 200)
        self.assertNotIn("should-never-be-logged", captured.records[-1].getMessage())

    def test_http_security_headers_and_streamed_body_limit(self):
        home = self.client.get("/")
        self.assertIn("frame-ancestors 'none'", home.headers["content-security-policy"])
        self.assertEqual(home.headers["x-content-type-options"], "nosniff")
        self.assertEqual(self.client.get(self.incident).headers["cache-control"], "no-store")
        route = "/api/evidence"
        oversized = b"x" * (256 * 1024 + 1)
        self.assertEqual(self.client.post(route, content=oversized).status_code, 413)
        stream = (b"x" * 1024 for _ in range(257))
        self.assertEqual(self.client.post(route, content=stream).status_code, 413)
        self.assertEqual(self.client.post(route, headers={"Content-Length": "not-a-size"}).status_code, 400)
        self.assertEqual(self.client.get(self.incident, headers={
            "Authorization": "Bearer " + "x" * 16_385,
        }).status_code, 401)

    def test_stale_approval_cannot_approve_a_replacement_plan(self):
        self.post("plan", "awaiting_approval")
        self.post("reject", "investigating")
        self.post("plan", "awaiting_approval")
        self.assertEqual(self.client.post(self.incident + "/approve?cycle=1").status_code, 409)
        self.assertEqual(self.client.get(self.incident).json()["status"], "awaiting_approval")
        self.post("approve", "approved")

    def test_recovery_rejects_raising_the_lag_threshold(self):
        self.post("plan", "awaiting_approval")
        self.post("approve", "approved")
        self.post("execute", "verifying")
        for index in range(2):
            self.signal("kafka", "consumer_lag", "kafka/payments.raw", 25000, 99999, f"raised-{index}")
        self.post("verify", "investigating")
        detail = self.client.get(self.incident).json()
        self.assertIn("Recovery check failed for consumer_lag", detail["audit"][-1]["event"])


class PostgreSQLPool(TestCase):
    @skipUnless(os.getenv("SENTINEL_TEST_POSTGRES"), "Disposable PostgreSQL is required")
    def test_checkout_ceiling_and_connection_recovery(self):
        from psycopg_pool import PoolTimeout

        with patch.dict(os.environ, {
            "SENTINEL_DATABASE_URL": os.environ["SENTINEL_TEST_POSTGRES"],
            "SENTINEL_DB_POOL_SIZE": "1", "SENTINEL_DB_POOL_WAIT_SECONDS": "1",
        }), server_pool():
            with database("first") as db:
                pid = db.execute("SELECT pg_backend_pid() AS pid").fetchone()["pid"]
                with self.assertRaises(PoolTimeout), database("second"):
                    self.fail("A second connection exceeded the pool ceiling")
            with database("second") as db:
                actual = db.execute("SELECT current_setting('sentinel.tenant') AS tenant").fetchone()
                self.assertEqual(actual["tenant"], "second")

            # End only the session acquired above in the disposable test database.
            import psycopg

            with psycopg.connect(os.environ["SENTINEL_TEST_POSTGRES"]) as control:
                terminated, = control.execute("SELECT pg_terminate_backend(%s, 3000)", (pid,)).fetchone()
                self.assertTrue(terminated)
            with database("third") as db:
                replacement = db.execute("SELECT pg_backend_pid() AS pid").fetchone()["pid"]
                self.assertNotEqual(replacement, pid)
