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
from uuid import uuid4

import httpx

from fastapi.testclient import TestClient

from sentinel.app import app


def replay(client, index, prefix):
    observed = datetime.now(UTC) - timedelta(seconds=3)
    pipeline = f"{prefix}-{index}"
    scenario = index % 4
    expected = ("Recent deployment may have reduced throughput"
                if scenario == 0 else "Pipeline processing is degraded")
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

    if scenario == 0:
        send("deployment", "git", 32, 0, observed - timedelta(seconds=40))
    if scenario == 1:
        send("deployment", "git", 32, 0, observed - timedelta(minutes=6))
    if scenario == 3:
        incident = send("checkpoint_failures", "flink", 4, 0, observed)
        correlated = send("freshness_delay", "iceberg", 300, 60, observed)
    else:
        incident = send("consumer_lag", "kafka", 25000, 10000, observed)
        correlated = send("backpressure", "flink", 0.91, 0.65, observed)
    if scenario == 2:
        send("deployment", "git", 32, 0, observed + timedelta(seconds=1))
    if not incident or incident != correlated:
        raise RuntimeError(f"Unexpected incident grouping for {pipeline}")
    result = client.get(f"/api/incidents/{incident}")
    result.raise_for_status()
    record = result.json()
    if record["pipeline"] != pipeline or record["status"] != "investigating":
        raise RuntimeError(f"Unexpected incident state for {pipeline}")
    return record["hypotheses"][0]["title"] == expected, timings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipelines", type=int, default=50)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--url", help="Disposable staging API URL. Benchmark evidence persists in this tenant.")
    parser.add_argument("--max-p95-ms", type=float, help="Fail if the evidence request p95 exceeds this limit")
    args = parser.parse_args()
    if args.max_p95_ms is not None and args.max_p95_ms <= 0:
        parser.error("The p95 limit must be positive")
    if args.pipelines < 2 or not 1 <= args.workers <= 32:
        parser.error("Use at least two pipelines and one to 32 workers")

    if args.url:
        token = os.environ.get("SENTINEL_BENCHMARK_TOKEN")
        if not token:
            parser.error("Set SENTINEL_BENCHMARK_TOKEN for the staging API")
        with httpx.Client(base_url=args.url, headers={"Authorization": f"Bearer {token}"}, timeout=15) as client:
            results, elapsed = run(client, args)
    else:
        with tempfile.TemporaryDirectory() as directory:
            os.environ.update({
                "SENTINEL_DATABASE_URL": "", "SENTINEL_DB": str(Path(directory) / "benchmark.db"),
                "SENTINEL_DEMO": "1", "SENTINEL_ACCOUNTS": "{}", "SENTINEL_SLACK_WEBHOOKS": "",
                "SENTINEL_VERIFY_POLL_SECONDS": "0",
            })
            with TestClient(app, headers={"Authorization": "Bearer sentinel-demo-local"}) as client:
                results, elapsed = run(client, args)
                if client.get("/api/incidents/summary").json()["open"] != args.pipelines:
                    raise RuntimeError("The incident count does not match the synthetic pipeline count")
    accuracy = sum(correct for correct, _ in results) / len(results)
    latencies = sorted(duration for _, timings in results for duration in timings)
    percentile_index = (len(latencies) * 95 + 99) // 100 - 1
    p95_ms = latencies[percentile_index] * 1000
    print(json.dumps({
        "synthetic_pipelines": args.pipelines, "workers": args.workers, "top_1_accuracy": accuracy,
        "evidence_requests": len(latencies), "evidence_p50_ms": round(statistics.median(latencies) * 1000, 1),
        "evidence_p95_ms": round(p95_ms, 1),
        "workload_seconds": round(elapsed, 2), "evidence_requests_per_second": round(len(latencies) / elapsed, 1),
    }, indent=2))
    return int(accuracy != 1 or (args.max_p95_ms is not None and p95_ms > args.max_p95_ms))


def run(client, args):
    prefix = f"benchmark-{uuid4().hex[:12]}"
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        results = list(pool.map(lambda index: replay(client, index, prefix), range(args.pipelines)))
    return results, time.perf_counter() - start


if __name__ == "__main__":
    raise SystemExit(main())
