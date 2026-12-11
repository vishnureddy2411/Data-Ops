"""Exercise incident pagination and simulation in a fresh disposable demo."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from shutil import which
from urllib.request import Request, urlopen

from playwright.sync_api import expect, sync_playwright


def verify(origin):
    def post(path, payload=None):
        request = Request(origin + path, method="POST", data=json.dumps(payload).encode(), headers={
            "Authorization": "Bearer sentinel-demo-local", "Content-Type": "application/json",
        })
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    for index in range(51):
        observed = datetime.now(UTC) - timedelta(minutes=6 if index == 0 else 0)
        post("/api/evidence", {
            "pipeline": f"browser-check-{index:03}", "event_id": f"browser-test-{index}",
            "resource": f"kafka/browser-test-{index}", "source": "kafka", "signal": "consumer_lag",
            "timestamp": observed.isoformat(), "value": 4, "threshold": 1,
        })

    chrome = which("google-chrome") or which("chromium")
    if not chrome:
        raise RuntimeError("Chrome or Chromium is required for the browser smoke test")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chrome)
        for width in (1280, 375):
            page = browser.new_page(viewport={"width": width, "height": 800})
            page.goto(origin)
            older = page.get_by_role("button", name="Older incidents")
            newer = page.get_by_role("button", name="Newer incidents")
            expect(page.locator("#stats")).to_contain_text("51")
            page.get_by_role("link", name="View incident queue").click()
            expect(page.get_by_role("heading", name="browser-check-050")).to_be_visible()
            expect(page.locator("#queue .queue-entry")).to_have_count(50)

            page.route("**/api/incidents?**", lambda route: route.abort())
            older.focus()
            older.press("Enter")
            expect(page.locator("#notice")).to_be_visible()
            expect(page.get_by_role("heading", name="browser-check-050")).to_be_visible()
            page.unroute("**/api/incidents?**")

            older.focus()
            older.press("Enter")
            expect(page.get_by_role("heading", name="browser-check-000")).to_be_visible()
            expect(page.locator("#queue .queue-entry")).to_have_count(1)
            expect(older).to_be_hidden()
            newer.click()
            expect(page.get_by_role("heading", name="browser-check-050")).to_be_visible()
            page.close()

        page = browser.new_page()
        page.goto(origin)
        page.get_by_role("button", name="Run sample incident").click()
        expect(page.get_by_role("heading", name="Root cause hypotheses")).to_be_visible()
        page.get_by_role("link", name="Telemetry", exact=True).click()
        expect(page.get_by_role("row").filter(has_text="browser-check-000")).to_contain_text("Stale")
        page.get_by_role("button", name="Next", exact=True).click()
        expect(page.get_by_role("row").filter(has_text="payments-enrichment").first).to_contain_text("Recent")
        page.go_back()
        expect(page.get_by_role("heading", name="Root cause hypotheses")).to_be_visible()
        page.get_by_role("link", name="Evidence", exact=True).click()
        expect(page.get_by_role("heading", name="Evidence timeline")).to_be_visible()
        expect(page.get_by_role("heading", name="Remediation")).to_have_count(0)
        page.reload()
        expect(page.get_by_role("heading", name="Evidence timeline")).to_be_visible()
        page.get_by_role("link", name="Remediation", exact=True).click()
        page.get_by_role("button", name="Plan simulated rollback").click()
        expect(page.locator("#detail .badge")).to_have_text("awaiting approval")
        page.get_by_role("link", name="Approvals", exact=True).click()
        expect(page.locator("#queue .queue-entry")).to_have_count(1)
        page.get_by_role("button", name="Approve simulation").click()
        expect(page.locator("#detail .badge")).to_have_text("approved")
        page.get_by_role("button", name="Run simulation").click()
        expect(page.locator("#detail .badge")).to_have_text("verifying")
        page.get_by_role("button", name="Ingest sample recovery").click()
        page.get_by_role("button", name="Verify recovery").click()
        expect(page.locator("#detail .badge")).to_have_text("resolved")
        page.get_by_role("link", name="Audit history", exact=True).click()
        expect(page.get_by_text("Post-action telemetry verified recovery")).to_be_visible()
        page.get_by_role("link", name="Recovery history", exact=True).click()
        page.get_by_label("Search verified recoveries").fill("payments")
        page.get_by_role("button", name="Search", exact=True).click()
        page.get_by_role("link", name="payments-enrichment").click()
        expect(page.locator("#detail .badge")).to_have_text("resolved")
        expect(page.get_by_role("heading", name="Root cause hypotheses")).to_be_visible()
        with page.expect_response("**/api/demo/incident") as created:
            page.get_by_role("button", name="Run sample incident").click()
        incident = created.value.json()["incident_id"]
        page.wait_for_url(f"**/#incidents/{incident}/diagnosis")
        expect(page.locator("#detail .badge")).to_have_text("investigating")
        page.get_by_role("link", name="Remediation", exact=True).click()
        page.get_by_label("Outcome", exact=True).select_option("false_positive")
        page.get_by_label("Reason recorded in audit history").fill("Sample alert was reviewed")
        page.get_by_role("button", name="Close incident", exact=True).click()
        expect(page.locator("#detail .badge")).to_have_text("Closed by operator")
        expect(page.get_by_text("Operator closed incident (false positive): Sample alert was reviewed")).to_be_visible()
        browser.close()

    print("Browser smoke passed on desktop and mobile viewports. Pagination, keyboard retry and incident recovery verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    verify(parser.parse_args().url.rstrip("/"))
