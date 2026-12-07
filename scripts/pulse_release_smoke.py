"""Validate the deployable Edit Pulse projection against a disposable Kafka/Flink stack."""
import json
import os
import signal
from pathlib import Path
import time

from confluent_kafka import Producer
from playwright.sync_api import expect, sync_playwright

from pulse.run import INPUT
from scripts.staging_pipeline import BROKER, wait_until
from sentinel.collector import request_json


def main():
    public = os.environ["PULSE_PUBLIC_URL"]
    sentinel = os.environ["PULSE_SENTINEL_URL"]
    viewer = os.environ["PULSE_VIEWER_TOKEN"]
    now = int(time.time()) // 60 * 60
    rows = [(now - 60, 10, 25), (now - 60, 20, 11), (now, 10, 30), (now, 8, 8)]
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    failed = []
    for stamp, old, new in rows:
        producer.produce(INPUT, value=json.dumps({"minute_epoch": stamp, "old_bytes": old, "new_bytes": new}),
                         on_delivery=lambda error, _: failed.append(str(error)) if error else None)
    assert producer.flush(15) == 0 and not failed, failed
    expected = [
        {"minute_epoch": now - 60, "edits": 2, "bytes_added": 15, "bytes_removed": 9},
        {"minute_epoch": now, "edits": 2, "bytes_added": 20, "bytes_removed": 0},
    ]
    wait_until("exact public minute aggregates", lambda: request_json(public + "/data.json")["minutes"] == expected)
    wait_until("Kafka, Flink, and freshness observations", lambda: {
        item["signal"] for item in request_json(sentinel + "/api/telemetry/expected", viewer) if item["state"] == "recent"
    } == {"consumer_lag", "checkpoint_failures", "freshness_delay"})
    assert request_json(sentinel + "/api/config")["monitor_only"]
    assert request_json(sentinel + "/api/incidents/summary", viewer)["open"] == 0

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")
        for width in (375, 1440):
            page = browser.new_page(viewport={"width": width, "height": 800})
            page.goto(public)
            expect(page.get_by_role("heading", name="Wikipedia Edit Pulse")).to_be_visible()
            expect(page.locator("#status")).to_have_text("Live")
            expect(page.locator("#count")).to_have_text("4")
            expect(page.locator("#added")).to_have_text("35")
            expect(page.locator("#removed")).to_have_text("9")
            assert page.evaluate("document.documentElement.scrollWidth === window.innerWidth")
            for route in ("/api/config", "/docs", "/runtime.env"):
                assert page.request.get(public + route).status == 404
            page.close()
        browser.close()
    snapshot_pid = int(os.environ["PULSE_SNAPSHOT_PID"])
    snapshot_path = Path(os.environ["PULSE_PUBLIC_SNAPSHOT"])
    os.kill(snapshot_pid, signal.SIGSTOP)
    try:
        empty = snapshot_path.with_suffix(".drill")
        empty.write_text('{"minutes":[]}')
        empty.replace(snapshot_path)

        def freshness_incident():
            rows = request_json(sentinel + "/api/incidents", viewer)
            return rows[0]["id"] if rows else None

        incident = wait_until("incident for missing public output", freshness_incident, timeout=215)
        detail = request_json(sentinel + f"/api/incidents/{incident}", viewer)
        assert detail["pipeline"] == "wikipedia-edit-pulse" and not detail["actions"]
        assert "web/wikipedia-edit-pulse" in detail["impact"]
        assert any(row["signal"] == "freshness_delay" and row["value"] > row["threshold"]
                   for row in detail["evidence"])
    finally:
        os.kill(snapshot_pid, signal.SIGCONT)

    stamp = int(time.time()) // 60 * 60
    producer.produce(INPUT, value=json.dumps({"minute_epoch": stamp, "old_bytes": 10, "new_bytes": 19}),
                     on_delivery=lambda error, _: failed.append(str(error)) if error else None)
    assert producer.flush(15) == 0 and not failed, failed
    wait_until("fresh public output after projection resumes", lambda: any(
        row["minute_epoch"] == stamp and row["edits"] == 1
        for row in request_json(public + "/data.json")["minutes"]
    ))
    wait_until("healthy freshness telemetry after the breach", lambda: (
        (observations := [item for item in request_json(
            sentinel + f"/api/incidents/{incident}", viewer
        )["evidence"] if item["signal"] == "freshness_delay"])
        and observations[-1]["value"] <= observations[-1]["threshold"]
    ))
    print("Missing output opened an incident; public aggregates recovered without a remediation action.")
    print("Edit Pulse release smoke passed: exact Flink aggregates, fresh monitor-only telemetry, mobile and desktop UI, private endpoints absent.")


if __name__ == "__main__":
    main()
