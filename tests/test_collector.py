from datetime import UTC, datetime
from unittest import TestCase
from unittest.mock import patch

from sentinel.collector import Settings, collect


class CollectorTests(TestCase):
    def settings(self, **monitor):
        return Settings.model_validate({
            "sentinel": {"url": "http://sentinel.test", "token_env": "SENTINEL_WRITE_TOKEN"},
            "monitors": [{
                "url": "http://metrics.test", "pipeline": "payments",
                "resource": "kafka/payments.raw", **monitor,
            }],
        })

    def test_prometheus_query_to_evidence(self):
        settings = self.settings(kind="prometheus", source="kafka", metric="consumer_lag",
                                 query='sum(lag{group="payments"})', threshold=10000)
        response = {"status": "success", "data": {"resultType": "vector", "result": [
            {"value": [1, "125000"]},
        ]}}
        with patch.dict("os.environ", {"SENTINEL_WRITE_TOKEN": "test"}):
            with patch("sentinel.collector.request_json", side_effect=[response, {}]) as http:
                self.assertFalse(collect(settings))
        self.assertIn("/api/v1/query?query=", http.call_args_list[0].args[0])
        target, token, reading = http.call_args.args
        self.assertEqual(target, "http://sentinel.test/api/evidence")
        self.assertEqual(token, "test")
        self.assertEqual(reading["value"], 125000)
        self.assertEqual(reading["threshold"], 10000)

    def test_flink_checkpoint_repoll_uses_original_identity(self):
        monitor = self.settings(kind="flink", job_id="a" * 32).monitors[0]
        responses = [
            {"history": [{"status": "COMPLETED", "latest_ack_timestamp": 1740000000000}]},
            {"vertices": [{"id": "task"}]},
            {"status": "ok", "subtasks": [{"ratio": 0.84}, {"ratio": 0.10}]},
        ]
        with patch("sentinel.collector.request_json", side_effect=responses * 2):
            first = list(monitor.poll(datetime(2025, 3, 1, tzinfo=UTC)))
            second = list(monitor.poll(datetime(2025, 3, 2, tzinfo=UTC)))
        self.assertEqual(first[0], second[0])
        self.assertEqual(first[0]["signal"], "checkpoint_failures")
        self.assertEqual(first[0]["value"], 0)
        self.assertEqual(first[1]["value"], 0.84)
        self.assertNotEqual(first[1]["event_id"], second[1]["event_id"])

    def test_prometheus_missing_data_does_not_publish_healthy_reading(self):
        settings = self.settings(kind="prometheus", source="kafka", metric="consumer_lag",
                                 query="sum(lag)", threshold=10000)
        empty = {"status": "success", "data": {"resultType": "vector", "result": []}}
        with patch("sentinel.collector.request_json", return_value=empty) as http:
            with self.assertLogs("sentinel.collector", level="ERROR"):
                self.assertTrue(collect(settings))
        self.assertEqual(http.call_count, 1)

    def test_kubernetes_collector_uses_owned_replicaset_creation_time(self):
        monitor = self.settings(kind="kubernetes", namespace="staging", deployment="payments").monitors[0]
        revision = "deployment.kubernetes.io/revision"
        deployment = {
            "metadata": {"uid": "deployment-id", "annotations": {revision: "4"}},
            "spec": {"selector": {"matchLabels": {"app": "payments"}}},
        }
        replicas = {"items": [
            {"metadata": {"annotations": {revision: "4"}, "ownerReferences": [
                {"controller": True, "uid": "different-deployment"},
            ], "creationTimestamp": "2025-02-01T12:00:00Z"}},
            {"metadata": {"annotations": {revision: "4"}, "ownerReferences": [
                {"controller": True, "uid": "deployment-id"},
            ], "creationTimestamp": "2025-03-01T12:00:00Z"}},
        ]}
        with patch("sentinel.collector.request_json", side_effect=[deployment, replicas]) as http:
            reading, = monitor.poll(datetime(2025, 3, 2, tzinfo=UTC))
        self.assertIn("labelSelector=app%3Dpayments", http.call_args.args[0])
        self.assertEqual(reading["timestamp"], "2025-03-01T12:00:00.000000+00:00")
        self.assertEqual(reading["value"], 4)

    def test_iceberg_freshness_uses_the_current_snapshot(self):
        monitor = self.settings(kind="iceberg", namespace=["business", "payments"],
                                table="enriched", freshness_threshold_seconds=180).monitors[0]
        observed = datetime(2026, 12, 3, 12, 5, tzinfo=UTC)
        body = {"metadata": {"current-snapshot-id": 41, "snapshots": [
            {"snapshot-id": 40, "timestamp-ms": (observed.timestamp() - 10) * 1000},
            {"snapshot-id": 41, "timestamp-ms": (observed.timestamp() - 300) * 1000},
        ]}}
        with patch("sentinel.collector.request_json", return_value=body) as http:
            reading, = monitor.poll(observed)
        self.assertIn("/v1/namespaces/business%1Fpayments/tables/enriched", http.call_args.args[0])
        self.assertEqual(reading["value"], 300)
        self.assertEqual(reading["threshold"], 180)
