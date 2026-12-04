"""Deliver tenant-configured Slack notifications with durable retry state."""

import asyncio
import json
import logging
import os
from datetime import UTC, datetime, timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, build_opener
from uuid import uuid4

from .collector import NoRedirect
from .storage import database

LOG = logging.getLogger(__name__)
EVENTS = {"investigating", "awaiting_approval", "resolved"}


def configured_webhooks():
    settings = json.loads(os.getenv("SENTINEL_SLACK_WEBHOOKS") or "{}")
    if not isinstance(settings, dict) or any(not isinstance(key, str) or not key for key in settings.values()):
        raise ValueError("Slack webhook configuration must map tenants to environment variable names")
    return settings


def webhook_for(tenant):
    key = configured_webhooks().get(tenant)
    url = os.getenv(key) if key else None
    if not url:
        return None
    endpoint = urlsplit(url)
    if (endpoint.scheme != "https" or endpoint.hostname not in {"hooks.slack.com", "hooks.slack-gov.com"}
            or endpoint.username or endpoint.password or not endpoint.path.startswith("/services/")):
        raise ValueError("Slack webhook must use the configured Slack HTTPS service")
    return url


def queue(db, tenant, incident, pipeline, event):
    if event not in EVENTS:
        return
    if tenant not in configured_webhooks():
        return
    db.execute(
        """INSERT INTO notification_outbox(delivery_id,tenant,incident,event,pipeline,due)
           VALUES (?,?,?,?,?,?)""",
        (uuid4().hex, tenant, incident, event, pipeline, datetime.now(UTC).isoformat()),
    )


def deliver(url, entry):
    pipeline = entry["pipeline"].replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    event = entry["event"].replace("_", " ")
    body = json.dumps({
        "text": f"DataOps Sentinel incident #{entry['incident']} ({pipeline}) is {event}.",
        "unfurl_links": False, "unfurl_media": False,
    }).encode()
    request = Request(url, body, {"Content-Type": "application/json"}, method="POST")
    with build_opener(NoRedirect()).open(request, timeout=10) as response:
        if response.read(128).strip() != b"ok":
            raise ValueError("Unexpected Slack response")


def flush():
    observed = datetime.now(UTC)
    with database(system=True) as db:
        events = db.execute(
            """SELECT delivery_id,tenant FROM notification_outbox WHERE delivered IS NULL AND due<=?
               AND attempts<8 ORDER BY due,delivery_id LIMIT 20""",
            (observed.isoformat(),),
        ).fetchall()
    for entry in events:
        send_one(entry["delivery_id"], entry["tenant"])


def send_one(delivery_id, tenant):
    with database(tenant) as db:
        db.lock(tenant)
        item = db.execute(
            """SELECT * FROM notification_outbox WHERE delivery_id=? AND delivered IS NULL AND due<=?
               AND attempts<8""", (delivery_id, datetime.now(UTC).isoformat()),
        ).fetchone()
        if not item:
            return
        try:
            url = webhook_for(tenant)
            if not url:
                raise ValueError("Slack webhook secret is unavailable")
            deliver(url, item)
        except (URLError, TimeoutError, ValueError) as error:
            attempts = item["attempts"] + 1
            delay = min(3600, 15 * 2 ** (attempts - 1))
            if isinstance(error, HTTPError) and (error.headers.get("Retry-After") or "").isdigit():
                delay = max(delay, int(error.headers["Retry-After"]))
            due = (datetime.now(UTC) + timedelta(seconds=delay)).isoformat()
            db.execute("UPDATE notification_outbox SET attempts=?,due=? WHERE delivery_id=?",
                       (attempts, due, delivery_id))
            LOG.warning("Slack delivery failed for notification %s (%s)", delivery_id, type(error).__name__)
        else:
            db.execute("UPDATE notification_outbox SET delivered=? WHERE delivery_id=?",
                       (datetime.now(UTC).isoformat(), delivery_id))


async def worker():
    while True:
        await asyncio.sleep(5)
        try:
            await asyncio.to_thread(flush)
        except Exception:
            LOG.exception("Slack notification worker failed")
