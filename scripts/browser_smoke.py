"""Exercise incident pagination and simulation in a fresh disposable demo."""

import argparse
import json
from datetime import UTC, datetime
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
        post("/api/evidence", {
            "pipeline": f"browser-check-{index:03}", "event_id": f"browser-test-{index}",
            "resource": f"kafka/browser-test-{index}", "source": "kafka", "signal": "consumer_lag",
            "timestamp": datetime.now(UTC).isoformat(), "value": 4, "threshold": 1,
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
            expect(page.get_by_role("heading", name="browser-check-050")).to_be_visible()
            expect(page.locator("#stats")).to_contain_text("51")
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
            expect(page.locator("#stats")).to_contain_text("51")
            expect(older).to_be_hidden()
            newer.click()
            expect(page.get_by_role("heading", name="browser-check-050")).to_be_visible()
            page.close()

        page = browser.new_page()
        page.goto(origin)
        page.get_by_role("button", name="Run sample incident").click()
        for label, expected in (
            ("Plan simulated rollback", "awaiting approval"),
            ("Approve simulation", "approved"),
            ("Run simulation", "verifying"),
        ):
            page.get_by_role("button", name=label).click()
            expect(page.locator("#detail .badge")).to_have_text(expected)
        post("/api/demo/recovery")
        page.get_by_role("button", name="Verify recovery").click()
        expect(page.locator("#detail .badge")).to_have_text("resolved")
        browser.close()

    print("Browser smoke passed on desktop and mobile viewports. Pagination, keyboard retry and incident recovery verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    verify(parser.parse_args().url.rstrip("/"))
