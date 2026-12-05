"""Exercise monitor-only Sentinel against our pipeline consuming Wikimedia EventStreams."""

import json
import os
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from urllib.request import Request, urlopen

from confluent_kafka import Consumer, KafkaException, OFFSET_BEGINNING, Producer, TopicPartition

from scripts.staging_pipeline import BROKER, COMPOSE, FLINK, OUTPUT, SENTINEL, TOPIC, wait_until
from sentinel.collector import Flink, Kafka, request_json

FEED = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "DataOpsSentinel/0.4 (https://github.com/vishnureddy2411/Data-Ops)"
PIPELINE = "sentinel-wikimedia-live"
LAG_LIMIT = 100


def read_feed(stop):
    request = Request(FEED, headers={"User-Agent": USER_AGENT, "Accept": "text/event-stream"})
    with urlopen(request, timeout=10) as response:
        if response.headers.get_content_type() != "text/event-stream":
            raise RuntimeError("Wikimedia did not return an event stream")
        data = []
        size = 0
        while not stop.is_set():
            line = response.readline(256_001)
            if not line:
                if stop.is_set():
                    return
                raise RuntimeError("Wikimedia disconnected during the observation window")
            if line in (b"\n", b"\r\n"):
                if data:
                    yield json.loads(b"\n".join(data))
                data.clear()
                size = 0
            elif line.startswith(b"data:"):
                size += len(line)
                if size > 256_000:
                    raise RuntimeError("Wikimedia event exceeded the maximum expected size")
                data.append(line[5:].strip())


def publish(stop):
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    ids = set()
    counts, totals = Counter(), Counter()
    errors = []
    first_source = last_source = None

    def delivered(error, _message):
        if error:
            errors.append(str(error))

    try:
        for change in read_feed(stop):
            if change.get("wiki") != "enwiki" or change.get("type") != "edit":
                continue
            lengths = change.get("length") or {}
            old, new = lengths.get("old"), lengths.get("new")
            event_id = change.get("id")
            source_time = change.get("timestamp")
            if (event_id is None or type(source_time) is not int or
                    any(type(value) is not int or not 0 <= value <= 1_000_000_000 for value in (old, new))):
                continue
            if event_id in ids:
                continue
            if len(ids) >= 500_000:
                raise RuntimeError("Live pilot exceeded its event budget")
            ids.add(event_id)
            first_source = source_time if first_source is None else first_source
            last_source = source_time
            producer.produce(TOPIC, value=json.dumps({"old_bytes": old, "new_bytes": new}),
                             on_delivery=delivered)
            producer.poll(0)
            if errors:
                raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
            delta = new - old
            category = "growth" if delta > 0 else "shrink" if delta < 0 else "unchanged"
            counts[category] += 1
            totals[category] += abs(delta)
    finally:
        if producer.flush(15) or errors:
            raise RuntimeError("Kafka did not acknowledge every selected event")
    expected = {key: {"edit_count": counts[key], "total_bytes": totals[key]} for key in counts}
    return expected, first_source, last_source


def check_sink(expected):
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": "sentinel-live-reference",
                         "enable.auto.commit": False})
    totals = {}
    try:
        consumer.assign([TopicPartition(OUTPUT, 0, OFFSET_BEGINNING)])

        def matches():
            for message in consumer.consume(num_messages=1000, timeout=1):
                if message.error():
                    raise KafkaException(message.error())
                key = json.loads(message.key())["category"]
                payload = json.loads(message.value())
                totals[key] = {name: payload[name] for name in ("edit_count", "total_bytes")}
            return totals == expected

        wait_until("exact Kafka output counts and byte totals", matches, timeout=120)
    finally:
        consumer.close()


def run():
    healthy_seconds = int(os.getenv("SENTINEL_LIVE_HEALTHY_SECONDS", "180"))
    if not 60 <= healthy_seconds <= 86_400:
        raise ValueError("The healthy window must be between 60 seconds and 24 hours")
    collector = os.environ["SENTINEL_PILOT_COLLECTOR"]
    viewer = os.environ["SENTINEL_PILOT_VIEWER"]
    operator = os.environ["SENTINEL_PILOT_OPERATOR"]
    config = request_json(SENTINEL + "/api/config")
    assert config["monitor_only"] and not config["demo"], config
    assert request_json(SENTINEL + "/api/incidents/summary", viewer)["open"] == 0
    job = wait_until("running Flink job", lambda: next(
        (item["jid"] for item in request_json(FLINK + "/jobs/overview")["jobs"]
         if item["state"] == "RUNNING"), None,
    ))
    kafka = Kafka(kind="kafka", bootstrap_servers=BROKER, group="sentinel-pilot-flink",
                  topic=TOPIC, pipeline=PIPELINE, resource=f"kafka/{TOPIC}", threshold=LAG_LIMIT)
    flink = Flink(kind="flink", url=FLINK, job_id=job, pipeline=PIPELINE, resource=f"flink/{PIPELINE}")
    request_json(SENTINEL + "/api/lineage", collector, {
        "job": {"namespace": "flink", "name": PIPELINE},
        "inputs": [{"namespace": "kafka", "name": TOPIC}],
        "outputs": [{"namespace": "kafka", "name": OUTPUT}],
    })
    started = datetime.now(UTC)
    stop = Event()
    healthy_samples = 0
    peak_lag = 0
    with ThreadPoolExecutor(max_workers=1) as pool:
        source = pool.submit(publish, stop)

        def lag():
            if source.done() and not stop.is_set():
                source.result()
                raise RuntimeError("Live producer stopped unexpectedly")
            reading, = kafka.poll(datetime.now(UTC))
            return reading

        def record(reading):
            return request_json(SENTINEL + "/api/evidence", collector, reading)["incident_id"]

        def observe_flink():
            readings = list(flink.poll(datetime.now(UTC)))
            for reading in readings:
                record(reading)
            return {reading["signal"] for reading in readings}

        try:
            wait_until("initial Kafka offsets and healthy Flink checkpoints",
                       lambda: lag() and observe_flink() >= {"backpressure", "checkpoint_failures"})
            deadline = time.monotonic() + healthy_seconds
            while time.monotonic() < deadline:
                assert record(lag()) is None, "Unexpected incident during the healthy window"
                observe_flink()
                healthy_samples += 1
                time.sleep(6)
            assert request_json(SENTINEL + "/api/incidents/summary", viewer)["open"] == 0
            print(f"Healthy window passed with {healthy_samples} lag samples and zero incidents.", flush=True)
            subprocess.run([*COMPOSE, "pause", "flink-taskmanager"], check=True)
            paused = time.monotonic()
            try:
                def breach_reading():
                    reading = lag()
                    return reading if reading["value"] > LAG_LIMIT else None

                breach = wait_until("live events to build a Kafka backlog", breach_reading, timeout=120)
                peak_lag = int(breach["value"])
                incident = record(breach)
                assert incident, "Sentinel failed to open an incident"
                detected_seconds = round(time.monotonic() - paused, 2)
            finally:
                subprocess.run([*COMPOSE, "unpause", "flink-taskmanager"], check=True)
            resumed = time.monotonic()
            route = f"/api/incidents/{incident}"
            detail = request_json(SENTINEL + route, viewer)
            assert f"kafka/{OUTPUT}" in detail["impact"] and not detail["actions"], detail

            def recover():
                reading = lag()
                record(reading)
                return reading["value"] <= LAG_LIMIT

            wait_until("Kafka backlog to fall below the threshold under live input", recover, timeout=120)
            recovered_seconds = round(time.monotonic() - resumed, 2)
            observe_flink()
        finally:
            stop.set()
        expected, first_source, last_source = source.result(timeout=30)

    assert expected and last_source - first_source >= healthy_seconds - 10, (first_source, last_source)
    assert abs(started.timestamp() - first_source) < 180, "Initial events were outside the live freshness window"
    assert abs(datetime.now(UTC).timestamp() - last_source) < 180, "Final events were outside the live freshness window"
    wait_until("Kafka to commit every delivered offset", lambda: lag()["value"] == 0, timeout=120)
    record(lag())
    check_sink(expected)
    closed = request_json(SENTINEL + route + "/close", operator, {
        "outcome": "recovered_externally",
        "reason": "Pilot operator resumed our Flink worker and confirmed zero lag and exact downstream totals.",
    })
    assert closed["manually_closed"]
    assert request_json(SENTINEL + "/api/incidents/summary", viewer) == {
        "open": 0, "awaiting_approval": 0, "resolved": 0,
    }
    print(json.dumps({
        "result": "passed", "pipeline": PIPELINE, "incident": incident,
        "started_utc": started.isoformat(), "finished_utc": datetime.now(UTC).isoformat(),
        "source_span_seconds": last_source - first_source,
        "edits": sum(item["edit_count"] for item in expected.values()),
        "aggregates": expected, "healthy_lag_samples": healthy_samples,
        "healthy_incidents": 0, "lag_threshold": LAG_LIMIT, "lag_at_detection": peak_lag,
        "seconds_pause_to_incident": detected_seconds, "seconds_resume_to_below_threshold": recovered_seconds,
        "final_lag": 0, "downstream_impact": f"kafka/{OUTPUT}", "remediation_actions": 0,
        "operator_closure": "recovered_externally",
    }, sort_keys=True), flush=True)


if __name__ == "__main__":
    run()
