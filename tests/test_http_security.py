import asyncio
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from starlette.responses import JSONResponse

from sentinel.http_security import HTTPSecurity


class RequestAdmission(IsolatedAsyncioTestCase):
    async def test_overload_preserves_health_and_releases_capacity(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def app(scope, receive, send):
            if scope["path"] == "/api/work":
                entered.set()
                await release.wait()
            await JSONResponse({})(scope, receive, send)

        with patch.dict("os.environ", {"SENTINEL_API_CONCURRENCY": "1"}):
            middleware = HTTPSecurity(app)

        first = asyncio.create_task(self.request(middleware, "/api/work"))
        await asyncio.wait_for(entered.wait(), timeout=1)
        try:
            status, headers = await self.request(middleware, "/api/work")
            self.assertEqual(status, 503)
            self.assertEqual(headers[b"retry-after"], b"3")
            self.assertEqual(headers[b"cache-control"], b"no-store")
            self.assertEqual((await self.request(middleware, "/health"))[0], 200)
        finally:
            release.set()
            self.assertEqual((await first)[0], 200)
        self.assertEqual((await self.request(middleware, "/api/work"))[0], 200)

    async def test_slow_body_times_out_without_running_handler(self):
        async def app(_scope, _receive, _send):
            self.fail("A timed-out upload must not reach the handler")

        middleware = HTTPSecurity(app)
        with patch("sentinel.http_security.BODY_TIMEOUT_SECONDS", 0.01):
            status, _ = await self.request(middleware, "/api/write", method="POST")
        self.assertEqual(status, 408)
        self.assertEqual(middleware.api_in_flight, 0)

    @staticmethod
    async def request(middleware, path, method="GET"):
        messages = []

        async def receive():
            await asyncio.Event().wait()

        async def send(message):
            messages.append(message)

        await middleware({"type": "http", "path": path, "method": method, "headers": []}, receive, send)
        return messages[0]["status"], dict(messages[0]["headers"])
