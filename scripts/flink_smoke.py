"""Check the collector against a real running Flink job with streaming checkpoints."""

import time
from datetime import UTC, datetime

from sentinel.collector import Flink, request_json


def main():
    url = "http://127.0.0.1:51881"
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        jobs = request_json(url + "/jobs/overview")["jobs"]
        job = next((entry for entry in jobs if entry["state"] == "RUNNING"), None)
        if job:
            monitor = Flink(
                kind="flink", url=url, job_id=job["jid"],
                pipeline="sentinel-test", resource="flink/sentinel-test",
            )
            readings = list(monitor.poll(datetime.now(UTC)))
            signals = {reading["signal"] for reading in readings if reading["value"] <= reading["threshold"]}
            if signals >= {"checkpoint_failures", "backpressure"}:
                print("Verified live Flink checkpoint and backpressure readings")
                return
        time.sleep(2)
    raise RuntimeError("Flink did not publish healthy checkpoint and backpressure observations")


if __name__ == "__main__":
    main()
