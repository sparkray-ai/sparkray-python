from __future__ import annotations

import asyncio
import json
import unittest

from sparkray import AsyncSparkRayClient


class AsyncSparkRayClientTest(unittest.TestCase):
    def test_async_context_manager_and_balance(self) -> None:
        seen: list[tuple[str, str]] = []

        def transport(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
            seen.append((method, url))
            payload = {
                "code": 200,
                "msg": "ok",
                "data": {"availableUsd": "12.50", "currency": "USD"},
                "request_id": "req_async_1",
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(payload).encode("utf-8")

        async def run() -> dict[str, object]:
            async with AsyncSparkRayClient("sk-sr-test", transport=transport) as client:
                self.assertEqual(client.base_url, "https://api.sparkray.ai/api/v1")
                return await client.get_balance()

        result = asyncio.run(run())
        self.assertEqual(result["availableUsd"], "12.50")
        self.assertEqual(seen, [("GET", "https://api.sparkray.ai/api/v1/chat/credit")])


if __name__ == "__main__":
    unittest.main()
