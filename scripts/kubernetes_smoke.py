"""Exercise the public remediation workflow against a disposable Kubernetes Deployment."""

import json
import os
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient

from sentinel.app import app


def main():
    with tempfile.TemporaryDirectory() as directory:
        token = uuid4().hex
        os.environ.update({
            "SENTINEL_DEMO": "0", "SENTINEL_DB": str(Path(directory) / "staging.db"),
            "SENTINEL_DATABASE_URL": "",
            "SENTINEL_ACCOUNTS": json.dumps({token: {
                "tenant": "smoke", "role": "operator", "actor": "ci-operator",
            }}),
            "SENTINEL_ROLLBACK_TARGETS": json.dumps([{
                "tenant": "smoke", "pipeline": "payments", "resource": "k8s/staging/payments",
                "cluster": os.environ["SENTINEL_STAGING_URL"], "token_env": "SENTINEL_STAGING_TOKEN",
                "namespace": "staging", "deployment": "payments", "container": "worker",
                "current_image": os.environ["SENTINEL_STAGING_CURRENT"],
                "previous_image": os.environ["SENTINEL_STAGING_PREVIOUS"],
            }]),
        })
        with TestClient(app, headers={"Authorization": f"Bearer {token}"}) as client:
            exercise(client)


def exercise(client):
    def post(path, expected=200, data=None):
        result = client.post(path, json=data)
        assert result.status_code == expected, result.text
        return result.json()

    def evidence(signal, source, resource, value, threshold, timestamp):
        return post("/api/evidence", 202, {
            "event_id": uuid4().hex, "pipeline": "payments", "signal": signal,
            "source": source, "resource": resource, "value": value, "threshold": threshold,
            "timestamp": timestamp.isoformat(),
        })

    observed = datetime.now(UTC)
    evidence("deployment", "kubernetes", "k8s/staging/payments", int(os.environ["SENTINEL_STAGING_REVISION"]),
             0, observed - timedelta(seconds=1))
    incident = evidence("consumer_lag", "kafka", "kafka/payments", 5, 2, observed)["incident_id"]
    route = f"/api/incidents/{incident}/"
    post(route + "plan?live=true")
    post(route + "execute?cycle=1", expected=409)
    post(route + "approve?cycle=1")
    assert post(route + "execute?cycle=1")["status"] == "verifying"
    for _ in range(2):
        for signal, source, resource in (
            ("consumer_lag", "kafka", "kafka/payments"),
            ("backpressure", "flink", "flink/payments"),
            ("checkpoint_failures", "flink", "flink/payments"),
        ):
            evidence(signal, source, resource, 0, 0, datetime.now(UTC))
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        response = client.post(route + "verify")
        if response.status_code == 200:
            assert response.json()["status"] == "resolved", response.text
            print("Verified a real Kubernetes image rollback with staging telemetry fixtures")
            return
        assert response.status_code == 409 and "rollout" in response.json()["detail"], response.text
        time.sleep(2)
    raise RuntimeError("Kubernetes rollout did not complete before the smoke-test deadline")


if __name__ == "__main__":
    main()
