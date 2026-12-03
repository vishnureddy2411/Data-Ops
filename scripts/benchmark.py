"""Replay concurrent synthetic incidents and report throughput and diagnostic accuracy."""

import argparse
import json
import os
import statistics
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient

from sentinel.app import app


def replay(client, index):
    observed = datetime.now(UTC)
    pipeline = f"benchmark-pipeline-{index}"
    expected = ("Recent deployment may have reduced throughput"
                if index % 2 == 0 else "Pipeline processing is degraded")
    timings = []

    def send(signal, source, value, threshold, timestamp):
        payload = {
            "source": source, "signal": signal, "pipeline": pipeline,
            "resource": f"{source}/{pipeline}", "value": value, "threshold": threshold,
            "event_id": f"{pipeline}/{signal}", "timestamp": timestamp.isoformat(),
        }
        start = time.perf_counter()
        response = client.post("/api/evidence", json=payload)
        timings.append(time.perf_counter() - start)
        response.raise_for_status()
        return response.json()["incident_id"]

    if index % 2 == 0:
        send("deployment", "git", 32, 0, observed - timedelta(seconds=40))
    incident = send("consumer_lag", "kafka", 25000, 10000, observed)
    correlated = send("backpressure", "flink", 0.91, 0.65, observed)
    if not incident or incident != correlated:
        raise RuntimeError(f"Unexpected incident grouping for {pipeline}")
    result = client.get(f"/api/incidents/{incident}")
    result.raise_for_status()
    return result.json()["hypotheses"][0]["title"] == expected, timings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipelines", type=int, default=50)
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()
    if args.pipelines < 2 or not 1 <= args.workers <= 32:
        parser.error("Use at least two pipelines and one to 32 workers")

    with tempfile.TemporaryDirectory() as directory:
        os.environ.update({
            "SENTINEL_DATABASE_URL": "", "SENTINEL_DB": str(Path(directory) / "benchmark.db"),
            "SENTINEL_DEMO": "1", "SENTINEL_ACCOUNTS": "{}", "SENTINEL_SLACK_WEBHOOKS": "", "SENTINEL_VERIFY_POLL_SECONDS": "0",
        })
        with TestClient(app, headers={"Authorization": "Bearer sentinel-demo-local"}) as client:
            start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                results = list(pool.map(lambda index: replay(client, index), range(args.pipelines)))
            elapsed = time.perf_counter() - start
            incidents = client.get("/api/incidents").json()
    if len(incidents) != args.pipelines:
        raise RuntimeError("The number of incidents does not match the number of synthetic pipelines")
    accuracy = sum(correct for correct, _ in results) / len(results)
    latencies = sorted(duration for _, timings in results for duration in timings)
    percentile_index = (len(latencies) * 95 + 99) // 100 - 1
    print(json.dumps({
        "synthetic_pipelines": args.pipelines, "workers": args.workers, "top_1_accuracy": accuracy,
        "evidence_requests": len(latencies), "evidence_p50_ms": round(statistics.median(latencies) * 1000, 1),
        "evidence_p95_ms": round(latencies[percentile_index] * 1000, 1),
        "workload_seconds": round(elapsed, 2),
    }, indent=2))
    return int(accuracy != 1)


if __name__ == "__main__":
    raise SystemExit(main())
