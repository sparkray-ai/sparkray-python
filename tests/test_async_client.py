from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
import urllib.parse

import sparkray
from sparkray import AsyncSparkRayClient, SparkRayClient

KEY = "sk-sr-test_0000"


def envelope(data: object) -> tuple[int, dict[str, str], bytes]:
    return 200, {}, json.dumps({"code": 200, "msg": "success", "data": data}).encode()


def bare(data: object, status: int = 200) -> tuple[int, dict[str, str], bytes]:
    return status, {}, json.dumps(data).encode()


def task(task_id: str = "sr_1", state: str = "succeeded") -> dict[str, object]:
    return {"taskId": task_id, "model": "m/x/y", "state": state, "cost": "0.05",
            "settled": state != "running", "createdAt": "2026-12-12T10:00:00Z",
            "deadlineAt": "2026-12-12T10:20:00Z", "contentState": "present",
            "retention": {"source": "platform"}}


class Recorder:
    """Answers by request path, so sync and async runs can be compared call for call."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def __call__(self, method, url, headers, body, timeout):
        parsed = json.loads(body) if body and headers.get("Content-Type") == "application/json" \
            else body
        self.calls.append((method, url, parsed))
        path = urllib.parse.urlparse(url).path
        if path == "/v1/models":
            return bare({"object": "list", "data": []})
        if path == "/v1/tasks" and method == "POST":
            return bare({"taskId": "sr_1", "id": "sr_1", "model": "m/x/y", "state": "queued",
                         "estimatedCost": "0.05", "createdAt": "2026-12-12T10:00:00Z"}, 202)
        if path == "/v1/tasks":
            return bare({"object": "list", "data": [task()], "has_more": False,
                         "next_cursor": ""})
        if path.endswith("/content"):
            return bare({"taskId": "sr_1", "contentState": "purged", "billingRetained": True})
        if path.startswith("/v1/tasks/"):
            return bare(task())
        if path == "/api/v1/jobs/quote":
            return envelope({"amountUsd": "0.05", "amount": "0.05", "currency": "USD"})
        if path == "/api/v1/jobs/retry":
            return envelope({"taskId": "sr_2", "sourceTaskId": "sr_1", "state": "queued",
                             "estimatedCost": "0.05"})
        if path == "/api/v1/common/upload-url":
            return envelope({"fileId": "fil_1", "uploadUrl": "https://storage.example/u",
                             "method": "PUT", "headers": {}, "maxBytes": 100})
        if path == "/u":
            return 200, {}, b""
        if path.endswith("/commit") or path == "/api/v1/files/import":
            return envelope({"fileId": "fil_1", "status": "ready", "uri": "sparkray://f/fil_1"})
        if path == "/api/v1/common/download-url":
            return envelope({"key": "k", "url": "https://cdn.example/x", "expiresAt": "z"})
        if path == "/api/v1/chat/credit":
            return envelope({"balance": "1", "available": "1", "held": "0", "currency": "USD"})
        if path == "/api/v1/usage":
            return envelope({"totalCalls": 0})
        if path.startswith("/api/v1/models"):
            return envelope({"items": []})
        if path.startswith("/api/v1/assets"):
            return envelope({"items": [{"id": "ast_1"}], "id": "ast_1"})
        raise AssertionError(f"unexpected {method} {url}")


def exercise_sync(client: SparkRayClient, path: str) -> list[object]:
    return [
        client.list_model_ids(),
        client.list_models(modality="image"),
        client.get_model("m/x/y"),
        client.quote_task(model="m/x/y", input_data={"prompt": "p"}),
        client.create_task(model="m/x/y", idempotency_key="k1", expected_cost="0.05"),
        client.get_task("sr_1"),
        client.list_tasks(state="succeeded"),
        [item["taskId"] for item in client.iter_tasks(limit=5)],
        client.retry_task("sr_1", "k2"),
        client.purge_task("sr_1"),
        client.wait_for_terminal("sr_1"),
        client.run(model="m/x/y", max_cost_usd="1", idempotency_key="k3"),
        client.upload_bytes(b"abcd", content_type="image/png"),
        client.upload_file(path),
        client.import_file("https://weights.example/w.safetensors"),
        client.create_download_url("sr_1", "k", download=True),
        client.get_balance(),
        client.get_usage(from_date="2026-12-01"),
        client.assets.list(kind="image", tag=["a", "b"]),
        [item["id"] for item in client.assets.iter_all()],
        client.assets.get("ast_1"),
        client.assets.create(source="upload", file_id="fil_1", idempotency_key="k4"),
        client.assets.update("ast_1", name="n", tags=["t"]),
        client.assets.delete("ast_1"),
        client.assets.upload_file(path, name="n"),
    ]


async def exercise_async(client: AsyncSparkRayClient, path: str) -> list[object]:
    return [
        await client.list_model_ids(),
        await client.list_models(modality="image"),
        await client.get_model("m/x/y"),
        await client.quote_task(model="m/x/y", input_data={"prompt": "p"}),
        await client.create_task(model="m/x/y", idempotency_key="k1", expected_cost="0.05"),
        await client.get_task("sr_1"),
        await client.list_tasks(state="succeeded"),
        [item["taskId"] async for item in client.iter_tasks(limit=5)],
        await client.retry_task("sr_1", "k2"),
        await client.purge_task("sr_1"),
        await client.wait_for_terminal("sr_1"),
        await client.run(model="m/x/y", max_cost_usd="1", idempotency_key="k3"),
        await client.upload_bytes(b"abcd", content_type="image/png"),
        await client.upload_file(path),
        await client.import_file("https://weights.example/w.safetensors"),
        await client.create_download_url("sr_1", "k", download=True),
        await client.get_balance(),
        await client.get_usage(from_date="2026-12-01"),
        await client.assets.list(kind="image", tag=["a", "b"]),
        [item["id"] async for item in client.assets.iter_all()],
        await client.assets.get("ast_1"),
        await client.assets.create(source="upload", file_id="fil_1", idempotency_key="k4"),
        await client.assets.update("ast_1", name="n", tags=["t"]),
        await client.assets.delete("ast_1"),
        await client.assets.upload_file(path, name="n"),
    ]


class AsyncSparkRayClientTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = os.path.join(directory.name, "photo.png")
        with open(self.path, "wb") as handle:
            handle.write(b"\x89PNG")

    def test_async_context_manager_and_balance(self) -> None:
        seen: list[tuple[str, str]] = []

        def transport(method: str, url: str, headers: dict[str, str], body: bytes | None,
                      timeout: float):
            seen.append((method, url))
            payload = {
                "code": 200,
                "msg": "ok",
                "data": {"balance": "12.50", "available": "12.50", "held": "0",
                         "currency": "USD"},
                "request_id": "req_async_1",
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(payload).encode("utf-8")

        async def run() -> dict[str, object]:
            async with AsyncSparkRayClient(KEY, transport=transport) as client:
                self.assertEqual(client.base_url, "https://api.sparkray.ai")
                return await client.get_balance()

        result = asyncio.run(run())
        self.assertEqual(result["available"], "12.50")
        self.assertEqual(seen, [("GET", "https://api.sparkray.ai/api/v1/chat/credit")])

    def test_every_async_method_sends_what_the_sync_method_sends(self) -> None:
        sync_transport, async_transport = Recorder(), Recorder()
        sync_client = SparkRayClient(KEY, transport=sync_transport, sleep=lambda _: None)
        sync_results = exercise_sync(sync_client, self.path)

        async def go() -> list[object]:
            async with AsyncSparkRayClient(KEY, transport=async_transport,
                                           sleep=lambda _: None) as client:
                return await exercise_async(client, self.path)

        async_results = asyncio.run(go())
        self.assertEqual(async_results, sync_results)
        self.assertEqual(async_transport.calls, sync_transport.calls)
        self.assertGreater(len(sync_transport.calls), 25)

    def test_the_async_wait_times_out_with_the_task_id(self) -> None:
        clock = [0.0]

        def transport(method, url, headers, body, timeout):
            return bare(task(state="running"))

        def sleep(seconds: float) -> None:
            clock[0] += seconds

        async def go() -> None:
            client = AsyncSparkRayClient(KEY, transport=transport, sleep=sleep,
                                         monotonic=lambda: clock[0])
            await client.wait_for_terminal("sr_1", timeout_seconds=6.0)

        with self.assertRaises(sparkray.SparkRayWaitTimeoutError) as raised:
            asyncio.run(go())
        self.assertEqual(raised.exception.task_id, "sr_1")

    def test_the_default_async_sleep_does_not_block_the_event_loop(self) -> None:
        responses = [bare(task(state="running")), bare(task(state="succeeded"))]

        def transport(method, url, headers, body, timeout):
            return responses.pop(0)

        ticks: list[int] = []

        async def ticker() -> None:
            for index in range(3):
                ticks.append(index)
                await asyncio.sleep(0)

        async def go() -> dict[str, object]:
            client = AsyncSparkRayClient(KEY, transport=transport, random_value=lambda: 0.0)
            # Poll interval 2 s with jitter factor 0.8 -> 1.6 s, slept with asyncio.sleep.
            client._sync.wait_timeout_seconds = 30.0
            waited, _ = await asyncio.gather(client.wait_for_terminal("sr_1"), ticker())
            return waited

        self.assertEqual(asyncio.run(go())["state"], "succeeded")
        self.assertEqual(ticks, [0, 1, 2])


if __name__ == "__main__":
    unittest.main()
