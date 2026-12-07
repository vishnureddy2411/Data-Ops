"""HTTP probe executed inside a deployed Sentinel application pod."""

import json
import os
import sys
from datetime import UTC, datetime, timedelta
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ACCOUNTS = {account["actor"]: token for token, account in json.loads(os.environ["SENTINEL_ACCOUNTS"]).items()}


def request(path, actor="operator", method="GET", payload=None, expected=200):
    headers = {"Authorization": f"Bearer {ACCOUNTS[actor]}", "Content-Type": "application/json"}
    data = json.dumps(payload).encode() if payload is not None else None
    http_request = Request(os.getenv("SENTINEL_PROBE_URL", "http://127.0.0.1:3000") + path, data=data, method=method, headers=headers)
    try:
        with urlopen(http_request, timeout=8) as response:
            assert response.status == expected, response.status
            return json.load(response)
    except HTTPError as error:
        if expected < 400 or error.code != expected:
            raise
        return json.load(error)


config = request("/api/config")
assert config["monitor_only"] and not config["demo"]

if sys.argv[1] == "create":
    assert request("/ready")["status"] == "ready"
    observed = datetime.now(UTC)
    common = {"pipeline": "staging-failover", "resource": "k8s/staging-payments", "threshold": 0}
    request("/api/evidence", method="POST", expected=202, payload={
        **common, "source": "kubernetes", "signal": "deployment", "value": 2,
        "event_id": "staging-deployment", "timestamp": (observed - timedelta(seconds=2)).isoformat(),
    })
    incident = request("/api/evidence", method="POST", expected=202, payload={
        **common, "source": "kafka", "signal": "consumer_lag", "value": 3,
        "event_id": "staging-lag", "timestamp": observed.isoformat(),
    })["incident_id"]
    request(f"/api/incidents/{incident}/plan", method="POST", expected=403)
    request(f"/api/incidents/{incident}/execute", method="POST", expected=403)
    print(incident)
else:
    incident = sys.argv[2]
    route = f"/api/incidents/{incident}"
    record = request(route, actor="viewer")
    assert record["pipeline"] == "staging-failover"
    assert record["status"] == "investigating" and record["actions"] == []
    assert len(record["evidence"]) == 2 and len(record["audit"]) == 1
    request(route, actor="other", expected=404)
    request(route + "/approve", actor="viewer", method="POST", expected=403)
