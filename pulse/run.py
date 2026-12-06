"""Feed the private Edit Pulse pipeline and publish aggregate snapshots."""
import argparse
import json
import logging
import os
import time
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from urllib.error import URLError

from confluent_kafka import Consumer, KafkaException, Producer
from scripts.staging_pipeline import BROKER, FLINK, wait_until
from scripts.wikimedia_live import read_feed
from sentinel.collector import Flink, Kafka, Monitor, request_json

PIPELINE = "wikipedia-edit-pulse"
INPUT = "pulse-edits"
OUTPUT = "pulse-summaries"
LOG = logging.getLogger(__name__)


def produce():
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    recent = deque()
    seen = set()
    errors = []
    delay = 2

    def delivery(error, _message):
        if error:
            errors.append(str(error))

    while True:
        try:
            for row in read_feed(Event()):
                if row.get("wiki") != "enwiki" or row.get("type") != "edit":
                    continue
                sizes = row.get("length") or {}
                old, new, stamp, identifier = sizes.get("old"), sizes.get("new"), row.get("timestamp"), row.get("id")
                if (any(type(value) is not int for value in (old, new, stamp, identifier))
                        or not (0 <= old <= 1_000_000_000 and 0 <= new <= 1_000_000_000)
                        or not -180 <= stamp - time.time() <= 10):
                    continue
                if identifier in seen:
                    continue
                producer.produce(INPUT, value=json.dumps({
                    "minute_epoch": stamp // 60 * 60, "old_bytes": old, "new_bytes": new,
                }), on_delivery=delivery)
                producer.poll(0)
                if errors:
                    raise RuntimeError("Kafka delivery failed")
                seen.add(identifier)
                recent.append(identifier)
                if len(recent) > 50_000:
                    seen.remove(recent.popleft())
                delay = 2
        except (URLError, OSError, TimeoutError, RuntimeError):
            if errors:
                raise
            LOG.warning("Live feed disconnected, retrying in %d seconds", delay)
            time.sleep(delay)
            delay = min(60, delay * 2)


def snapshot(path):
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": "pulse-public-projection",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([OUTPUT])
    minutes = {}
    last_write = 0.0
    try:
        while True:
            message = consumer.poll(1)
            if message is not None and not message.error() and message.value():
                row = json.loads(message.value())
                stamp = row["minute_epoch"]
                minutes[stamp] = {key: row[key] for key in ("minute_epoch", "edits", "bytes_added", "bytes_removed")}
            if time.monotonic() - last_write < 5:
                continue
            minutes = {key: row for key, row in minutes.items() if key >= time.time() - 3600}
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps({"minutes": [minutes[key] for key in sorted(minutes)]}))
            temporary.replace(path)
            last_write = time.monotonic()
    finally:
        consumer.close()


def output_age(path, observed, last_output):
    """Keep measuring freshness while the projection is empty or unavailable."""
    try:
        minutes = json.loads(path.read_text())["minutes"]
        if minutes:
            last_output = max(last_output, min(observed, minutes[-1]["minute_epoch"] + 59))
    except (OSError, ValueError, KeyError, IndexError, TypeError):
        LOG.warning("No readable public snapshot")
    return last_output, max(0, observed - last_output)


def monitor(path):
    url = os.environ["PULSE_SENTINEL_URL"]
    token = os.environ["PULSE_COLLECTOR_TOKEN"]
    config = request_json(url + "/api/config")
    if not config["monitor_only"] or config["demo"]:
        raise RuntimeError("Pulse requires a private monitor-only Sentinel instance")
    job = wait_until("running Pulse Flink job", lambda: next(
        (row["jid"] for row in request_json(FLINK + "/jobs/overview")["jobs"]
         if row["name"] == PIPELINE and row["state"] == "RUNNING"), None,
    ))
    kafka = Kafka(kind="kafka", bootstrap_servers=BROKER, group="pulse-flink", topic=INPUT,
                  pipeline=PIPELINE, resource=f"kafka/{INPUT}", threshold=100)
    flink = Flink(kind="flink", url=FLINK, job_id=job, pipeline=PIPELINE, resource=f"flink/{PIPELINE}")
    freshness = Monitor(pipeline=PIPELINE, resource=f"kafka/{OUTPUT}")
    request_json(url + "/api/lineage", token, {
        "job": {"namespace": "flink", "name": PIPELINE},
        "inputs": [{"namespace": "kafka", "name": INPUT}],
        "outputs": [{"namespace": "kafka", "name": OUTPUT}],
    })
    request_json(url + "/api/lineage", token, {
        "job": {"namespace": "web", "name": PIPELINE},
        "inputs": [{"namespace": "kafka", "name": OUTPUT}],
        "outputs": [],
    })
    last_output = time.time()
    while True:
        observed = datetime.now(UTC)
        for source in (kafka, flink):
            try:
                for signal in source.poll(observed):
                    request_json(url + "/api/evidence", token, signal)
            except (KafkaException, URLError, RuntimeError, ValueError, TimeoutError, KeyError):
                LOG.warning("Could not read or submit telemetry for %s", source.resource)
        last_output, age = output_age(path, observed.timestamp(), last_output)
        try:
            request_json(url + "/api/evidence", token,
                         freshness.signal("kafka", "freshness_delay", 120, age, observed))
        except (URLError, TimeoutError, ValueError):
            LOG.warning("Could not submit dashboard freshness telemetry")
        time.sleep(10)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("produce", "snapshot", "monitor"))
    parser.add_argument("--snapshot", type=Path, default=Path("pulse/public/data.json"))
    args = parser.parse_args()
    if args.mode == "produce":
        produce()
    elif args.mode == "snapshot":
        snapshot(args.snapshot)
    else:
        monitor(args.snapshot)
