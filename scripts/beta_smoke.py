"""Verify DataOps Sentinel's sample incident against a fresh demo instance."""

import argparse
import json
import time
from http.client import RemoteDisconnected
from urllib.error import URLError
from urllib.request import Request, urlopen


def verify(base_url):
    def call(path, method="GET"):
        request = Request(base_url + path, method=method, headers={
            "Authorization": "Bearer sentinel-demo-local",
        })
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    deadline = time.monotonic() + 30
    while True:
        try:
            assert call("/ready") == {"status": "ready"}
            break
        except (URLError, RemoteDisconnected, ConnectionResetError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)

    incident = call("/api/demo/incident", "POST")["incident_id"]
    route = f"/api/incidents/{incident}"
    found = call(route)
    assert found["status"] == "investigating"
    assert found["hypotheses"] and found["impact"] and found["evidence"]
    for operation, expected in (
        ("plan", "awaiting_approval"), ("approve", "approved"), ("execute", "verifying"),
    ):
        assert call(f"{route}/{operation}", "POST")["status"] == expected
    call("/api/demo/recovery", "POST")
    assert call(f"{route}/verify", "POST")["status"] == "resolved"
    assert any(record["incident"] == incident for record in call("/api/memory"))
    print(f"Beta smoke passed. Incident #{incident} reached verified recovery and was saved to memory.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    verify(parser.parse_args().url.rstrip("/"))
