"""Limit API request bodies and set browser isolation headers."""

import asyncio
import json
import os
import logging
import time
from datetime import UTC, datetime
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

MAX_API_BODY = 256 * 1024
BODY_TIMEOUT_SECONDS = 10
UI_POLICY = (
    "default-src 'none'; script-src 'self'; style-src 'self'; "
    "connect-src 'self'; img-src 'self'; base-uri 'none'; "
    "form-action 'self'; frame-ancestors 'none'"
)


REQUEST_LOG = logging.getLogger("uvicorn.error.sentinel.requests")


class RequestLog:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = uuid4().hex
        started = time.monotonic()
        status = 500

        async def tagged_send(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["x-request-id"] = request_id
            await send(message)

        try:
            await self.app(scope, receive, tagged_send)
        finally:
            level = logging.ERROR if status >= 500 else logging.INFO
            route = getattr(scope.get("route"), "path", None)
            REQUEST_LOG.log(level, json.dumps({
                "timestamp": datetime.now(UTC).isoformat(),
                "level": logging.getLevelName(level),
                "event": "http_request",
                "request_id": request_id,
                "route": route,
                "status": status,
                "duration_ms": round((time.monotonic() - started) * 1000, 1),
            }))


class HTTPSecurity:
    def __init__(self, app):
        self.app = app
        self.api_limit = int(os.getenv("SENTINEL_API_CONCURRENCY", "64"))
        if self.api_limit < 1:
            raise ValueError("SENTINEL_API_CONCURRENCY must be positive")
        self.api_in_flight = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope["path"]
        api = path.startswith("/api/")

        async def protected_send(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["x-content-type-options"] = "nosniff"
                headers["x-frame-options"] = "DENY"
                headers["referrer-policy"] = "no-referrer"
                if api:
                    headers["cache-control"] = "no-store"
                if path == "/":
                    headers["content-security-policy"] = UI_POLICY
            await send(message)

        if not api:
            await self.app(scope, receive, protected_send)
            return
        if self.api_in_flight >= self.api_limit:
            await JSONResponse({"detail": "API is temporarily busy"}, status_code=503,
                               headers={"Retry-After": "3"})(scope, receive, protected_send)
            return
        self.api_in_flight += 1
        try:
            await self.handle_api(scope, receive, protected_send)
        finally:
            self.api_in_flight -= 1

    async def handle_api(self, scope, receive, protected_send):
        if scope["method"] in {"POST", "PUT", "PATCH"}:
            headers = Headers(scope=scope)
            size_headers = headers.getlist("content-length")
            if size_headers and (len(size_headers) != 1 or not size_headers[0].isascii()
                                 or not size_headers[0].isdigit() or len(size_headers[0]) > 20):
                await JSONResponse({"detail": "Invalid content length"}, status_code=400)(
                    scope, receive, protected_send,
                )
                return
            size = int(size_headers[0]) if size_headers else 0
            if size > MAX_API_BODY:
                await self.reject(scope, receive, protected_send)
                return

            body = bytearray()
            more = True
            try:
                async with asyncio.timeout(BODY_TIMEOUT_SECONDS):
                    while more:
                        event = await receive()
                        if event["type"] == "http.disconnect":
                            return
                        chunk = event.get("body", b"")
                        if len(body) + len(chunk) > MAX_API_BODY:
                            await self.reject(scope, receive, protected_send)
                            return
                        body.extend(chunk)
                        more = event.get("more_body", False)
            except TimeoutError:
                await JSONResponse({"detail": "Request body upload timed out"}, status_code=408)(
                    scope, receive, protected_send,
                )
                return

            replayed = False

            async def replay():
                nonlocal replayed
                if replayed:
                    return await receive()
                replayed = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}

            await self.app(scope, replay, protected_send)
            return

        await self.app(scope, receive, protected_send)

    @staticmethod
    async def reject(scope, receive, send):
        await JSONResponse({"detail": "Request body exceeds 256 KiB"}, status_code=413)(scope, receive, send)
