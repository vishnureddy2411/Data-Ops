"""Run the synthetic Kafka-to-Flink pilot against deployed Sentinel."""

import argparse
import os
import subprocess
import time
from datetime import UTC, datetime
from urllib.error import URLError

from confluent_kafka import KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from sentinel.collector import Flink, Kafka, request_json

PIPELINE = "sentinel-staging-pilot"
TOPIC = "sentinel-pilot-input"
OUTPUT = "sentinel-pilot-output"
BROKER = "127.0.0.1:59092"
FLINK = "http://127.0.0.1:51881"
SENTINEL = "http://127.0.0.1:31104"
COMPOSE = ["docker", "compose", "-p", "sentinel-pilot", "-f", "compose.yaml",
           "-f", "scripts/staging-pipeline.compose.yaml", "--profile", "streaming"]


def wait_until(label, check, timeout=100):
    deadline = time.monotonic() + timeout
    failure = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (KafkaException, URLError, ValueError, ConnectionError, TimeoutError) as error:
            failure = error
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {label}") from failure


def admin():
    return AdminClient({"bootstrap.servers": BROKER, "log_level": 0})


def produce(start, count):
    producer = Producer({"bootstrap.servers": BROKER})
    for index in range(start, start + count):
        producer.produce(TOPIC, value=f"synthetic-pilot-{index}".encode())
    if producer.flush(15):
        raise RuntimeError("Pilot records did not reach Kafka")


def prepare():
    client = admin()

    def broker_ready():
        cluster = client.describe_cluster(request_timeout=5).result(6)
        return cluster.controller and cluster.nodes

    wait_until("Kafka controller", broker_ready)
    for future in client.create_topics(
        [NewTopic(name, num_partitions=1, replication_factor=1) for name in (TOPIC, OUTPUT)],
        request_timeout=20,
    ).values():
        future.result(21)
    produce(0, 16)
    wait_until("Flink task manager", lambda: request_json(FLINK + "/taskmanagers")["taskmanagers"])


def observe():
    write_token = os.environ["SENTINEL_PILOT_COLLECTOR"]
    read_token = os.environ["SENTINEL_PILOT_VIEWER"]
    wait_until("Sentinel readiness", lambda: request_json(SENTINEL + "/ready")["status"] == "ready")

    def running_job():
        jobs = request_json(FLINK + "/jobs/overview")["jobs"]
        return next((job["jid"] for job in jobs if job["state"] == "RUNNING"), None)

    job = wait_until("running Flink pipeline", running_job)
    kafka = Kafka(kind="kafka", bootstrap_servers=BROKER, group="sentinel-pilot-flink",
                  topic=TOPIC, pipeline=PIPELINE, resource=f"kafka/{TOPIC}", threshold=0)
    flink = Flink(kind="flink", url=FLINK, job_id=job,
                  pipeline=PIPELINE, resource=f"flink/{PIPELINE}")
    partition = TopicPartition(OUTPUT, 0)
    client = admin()

    def output_offset():
        return client.list_offsets({partition: OffsetSpec.latest()}, request_timeout=5)[partition].result(6).offset

    def lag_reading():
        reading, = kafka.poll(datetime.now(UTC))
        return reading

    wait_until("16 outputs produced by Flink", lambda: output_offset() >= 16)
    wait_until("Flink to commit the initial Kafka offsets", lambda: lag_reading()["value"] == 0)

    def flink_signals():
        readings = list(flink.poll(datetime.now(UTC)))
        healthy = {reading["signal"] for reading in readings if reading["value"] <= reading["threshold"]}
        return readings if healthy >= {"checkpoint_failures", "backpressure"} else None

    baseline = wait_until("live Flink checkpoint and backpressure telemetry", flink_signals)
    request_json(SENTINEL + "/api/lineage", write_token, {
        "job": {"namespace": "flink", "name": PIPELINE},
        "inputs": [{"namespace": "kafka", "name": TOPIC}],
        "outputs": [{"namespace": "kafka", "name": OUTPUT}],
    })
    subprocess.run([*COMPOSE, "pause", "flink-taskmanager"], check=True)
    try:
        produce(16, 64)
        breach = lag_reading()
        assert breach["value"] >= 64, breach
        incident = request_json(SENTINEL + "/api/evidence", write_token, breach)["incident_id"]
    finally:
        subprocess.run([*COMPOSE, "unpause", "flink-taskmanager"], check=True)
    assert incident, "Sentinel did not open an incident for the lag breach"
    for observation in baseline:
        request_json(SENTINEL + "/api/evidence", write_token, observation)
    wait_until("the complete stream to reach the Kafka output topic", lambda: output_offset() >= 80)
    wait_until("live Kafka lag to recover", lambda: lag_reading()["value"] == 0)
    request_json(SENTINEL + "/api/evidence", write_token, lag_reading())
    detail = request_json(SENTINEL + f"/api/incidents/{incident}", read_token)
    assert detail["pipeline"] == PIPELINE and detail["status"] == "investigating", detail
    assert f"kafka/{OUTPUT}" in detail["impact"], detail
    assert {item["source"] for item in detail["evidence"]} >= {"kafka", "flink"}, detail
    assert any(item["signal"] == "consumer_lag" and item["value"] == 0 for item in detail["evidence"]), detail
    print(f"Staging pilot passed. Kafka → Flink → Kafka delivered 80 records, "
          f"Sentinel recorded {breach['value']:.0f} lag and downstream impact, and lag returned to zero.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare", "observe"))
    {"prepare": prepare, "observe": observe}[parser.parse_args().phase]()
