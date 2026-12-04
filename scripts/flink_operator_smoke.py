"""Exercise approval, savepoint restart, and verification against a real Flink operator."""

import json
import os
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient

from sentinel.app import app
from sentinel.kubernetes import target_for


def exercise(client):
    def send(signal, source, resource, value):
        result = client.post("/api/evidence", json={
            "event_id": uuid4().hex, "pipeline": "flink-staging", "signal": signal,
            "source": source, "resource": resource, "value": value, "threshold": 0,
            "timestamp": datetime.now(UTC).isoformat(),
        })
        result.raise_for_status()
        return result.json()["incident_id"]

    resource = "flink/sentinel-job"
    target = target_for("smoke", "flink-staging", resource, restart=True)
    before = target.read()
    incident = send("backpressure", "flink", resource, 0.9)
    route = f"/api/incidents/{incident}/"
    client.post(route + "plan", params={"restart_resource": resource}).raise_for_status()
    assert client.post(route + "execute?cycle=1").status_code == 409
    client.post(route + "approve?cycle=1").raise_for_status()
    response = client.post(route + "execute?cycle=1")
    response.raise_for_status()
    assert response.json()["status"] == "verifying", response.text
    for _ in range(2):
        send("consumer_lag", "kafka", "kafka/staging", 0)
        send("backpressure", "flink", resource, 0)
        send("checkpoint_failures", "flink", resource, 0)
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        response = client.post(route + "verify")
        if response.status_code == 200:
            assert response.json()["status"] == "resolved", response.text
            after = target.read()
            assert before["spec"].get("restartNonce") != after["spec"]["restartNonce"]
            print("Verified live Flink operator restart in savepoint mode")
            return
        assert response.status_code == 409 and "rollout" in response.json()["detail"], response.text
        time.sleep(3)
    snapshot = target.read()
    fields = snapshot.get("status", {})
    print(json.dumps({key: fields.get(key) for key in ("jobStatus", "reconciliationStatus")}, indent=2))
    raise RuntimeError("Flink operator restart did not become stable")


def main():
    with tempfile.TemporaryDirectory() as directory:
        token = uuid4().hex
        os.environ.update({
            "SENTINEL_DEMO": "0", "SENTINEL_DB": str(Path(directory) / "operator.db"),
            "SENTINEL_DATABASE_URL": "",
            "SENTINEL_ACCOUNTS": json.dumps({token: {"tenant": "smoke", "role": "operator", "actor": "ci"}}),
            "SENTINEL_FLINK_RESTART_TARGETS": json.dumps([{
                "tenant": "smoke", "pipeline": "flink-staging", "resource": "flink/sentinel-job",
                "cluster": os.environ["SENTINEL_STAGING_URL"], "token_env": "SENTINEL_STAGING_TOKEN",
                "namespace": "flink-staging", "deployment": "sentinel-job", "upgrade_mode": "savepoint",
            }]),
        })
        with TestClient(app, headers={"Authorization": f"Bearer {token}"}) as client:
            exercise(client)


if __name__ == "__main__":
    main()
