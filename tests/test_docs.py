"""The README's Python blocks and the examples, executed against a local fake of the API.

The default transports are replaced, so the documented code runs exactly as written - same imports,
same calls, key read from the environment - without touching the network or spending anything.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import io
import json
import os
import pathlib
import re
import runpy
import sys
import tempfile
import time
import unittest
import urllib.parse
from unittest import mock

ROOT = pathlib.Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "src"))

import sparkray  # noqa: E402
from sparkray import _client  # noqa: E402

MODEL = "publisher/model/text-to-image"
OUTPUT_URL = "https://cdn.example/out/1.png"


class FakeApi:
    """Answers the routes the documentation uses, and records every request."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object]] = []

    def record(self, task_id: str = "sr_doc1") -> dict[str, object]:
        return {
            "taskId": task_id, "model": MODEL, "state": "succeeded", "cost": "0.040000000",
            "settled": True, "createdAt": "2026-12-12T10:00:00Z",
            "deadlineAt": "2026-12-12T10:20:00Z", "contentState": "present",
            "retention": {"source": "platform"},
            "output": {"assets": [{"key": "outputs/0", "url": OUTPUT_URL}]},
        }

    @staticmethod
    def envelope(data: object) -> tuple[int, dict[str, str], bytes]:
        body = {"code": 200, "msg": "success", "data": data, "request_id": "req_doc"}
        return 200, {"Content-Type": "application/json"}, json.dumps(body).encode()

    @staticmethod
    def bare(data: object, status: int = 200) -> tuple[int, dict[str, str], bytes]:
        return status, {"Content-Type": "application/json"}, json.dumps(data).encode()

    def __call__(self, method, url, headers, body, timeout):
        parsed = urllib.parse.urlparse(url)
        decoded = json.loads(body) if body and headers.get("Content-Type") == \
            "application/json" else body
        self.calls.append((method, parsed.path, decoded))
        if parsed.hostname == "storage.example":
            return 200, {}, b""
        assert headers["Authorization"] == "Bearer sk-sr-test_0000"
        path = parsed.path
        if path == "/v1/models":
            return self.bare({"object": "list", "data": [
                {"id": MODEL, "object": "model", "created": 1, "owned_by": "publisher"},
                {"id": "publisher/model/chat", "object": "model", "created": 1,
                 "owned_by": "publisher"},
            ]})
        if path.startswith("/api/v1/models/"):
            return self.envelope({"model": MODEL, "inputSchema": {"type": "object"},
                                  "examples": [{"id": "e1", "input": {"prompt": "a fox"}}]})
        if path == "/api/v1/jobs/quote":
            return self.envelope({
                "serverTime": "2026-12-12T10:00:00Z", "model": MODEL,
                "amountUsd": "0.040000000", "amount": "0.040000000", "currency": "USD",
                "unit": "image", "quantity": "1", "priceType": "estimate",
            })
        if path == "/v1/tasks" and method == "POST":
            return self.bare({"taskId": "sr_doc1", "id": "sr_doc1", "model": MODEL,
                              "state": "queued", "estimatedCost": "0.040000000",
                              "createdAt": "2026-12-12T10:00:00Z"}, 202)
        if path == "/v1/tasks":
            return self.bare({"object": "list", "data": [self.record()], "has_more": False,
                              "next_cursor": ""})
        if path.startswith("/v1/tasks/"):
            return self.bare(self.record(path.rsplit("/", 1)[1]))
        if path == "/api/v1/common/download-url":
            return self.envelope({"key": "outputs/0", "url": OUTPUT_URL,
                                  "expiresAt": "2026-12-12T10:10:00Z"})
        if path == "/api/v1/common/upload-url":
            return self.envelope({"fileId": "fil_doc", "key": "tmp/fil_doc",
                                  "uploadUrl": "https://storage.example/put/fil_doc",
                                  "method": "PUT", "headers": {"Content-Type": "image/png"},
                                  "expiresAt": "2026-12-12T10:10:00Z", "maxBytes": 1024})
        if path == "/api/v1/files/fil_doc/commit":
            return self.envelope({"fileId": "fil_doc", "status": "ready", "bytes": 4,
                                  "contentType": "image/png", "sha256": "0" * 64,
                                  "uri": "sparkray://f/fil_doc",
                                  "expiresAt": "2026-12-13T10:00:00Z"})
        if path == "/api/v1/assets":
            return self.envelope({"id": "ast_doc", "uri": "sparkray://a/ast_doc",
                                  "name": "Reference"})
        if path == "/api/v1/chat/credit":
            return self.envelope({"balance": "10.00", "available": "10.00", "held": "0.04",
                                  "currency": "USD"})
        if path == "/api/v1/usage":
            return self.envelope({"from": "2026-12-01", "to": "2026-12-12", "timeZone": "UTC",
                                  "totalCalls": 1, "totalSpend": "0.04", "pendingCalls": 0,
                                  "heldUsd": "0", "days": [], "models": [], "origins": [],
                                  "keys": []})
        raise AssertionError(f"the fake API has no route for {method} {path}")

    def stream(self, method, url, headers, body, timeout):
        self.calls.append((method, urllib.parse.urlparse(url).path, json.loads(body)))
        lines = [
            b'data: {"choices":[{"delta":{"content":"Hello"}}]}\n\n',
            b'data: {"choices":[{"delta":{"content":"!"}}]}\n\n',
            b"data: [DONE]\n\n",
        ]
        return 200, {"Content-Type": "text/event-stream", "X-SparkRay-Task-Id": "sr_s"}, \
            iter(lines)

    def creates(self) -> list[object]:
        return [call for call in self.calls if call[:2] == ("POST", "/v1/tasks")]


class DocsTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.api = FakeApi()
        patches = [
            mock.patch.object(_client, "_urllib_transport", self.api),
            mock.patch.object(_client, "_urllib_stream_transport", self.api.stream),
            mock.patch.dict(os.environ, {"SPARKRAY_API_KEY": "sk-sr-test_0000",
                                         "SPARKRAY_WEBHOOK_SECRET": "whsec_test_0000"}),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.cwd = os.getcwd()
        os.chdir(directory.name)
        self.addCleanup(os.chdir, self.cwd)
        pathlib.Path("photo.png").write_bytes(b"\x89PNG")


def signed(body: bytes) -> dict[str, str]:
    timestamp = str(int(time.time()))
    digest = hmac.new(b"whsec_test_0000", timestamp.encode() + b"." + body, hashlib.sha256)
    return {"X-SparkRay-Timestamp": timestamp, "X-SparkRay-Signature": "v1=" + digest.hexdigest(),
            "X-SparkRay-Delivery": "whd_doc", "X-SparkRay-Event": "task.succeeded"}


class ReadmeTests(DocsTestCase):
    def test_every_python_block_runs_in_order(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        blocks = re.findall(r"```python\n(.*?)```", readme, re.DOTALL)
        self.assertGreaterEqual(len(blocks), 8)
        namespace: dict[str, object] = {"__name__": "readme"}
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            for index, block in enumerate(blocks, start=1):
                with self.subTest(block=index):
                    exec(compile(block, f"README.md block {index}", "exec"), namespace)

        printed = output.getvalue()
        self.assertIn(MODEL, printed)
        self.assertIn("would reserve 0.040000000 USD", printed)
        self.assertIn(OUTPUT_URL, printed)
        self.assertIn("Hello!", printed)
        self.assertIn("sparkray://a/ast_doc", printed)
        # Quote and run send exactly the quoted amount as expectedCost.
        for create in self.api.creates():
            self.assertEqual(create[2]["expectedCost"], "0.040000000")

        # The webhook handler block accepts a signed delivery once and rejects a forged one.
        handle = namespace["handle_webhook"]
        body = b'{"event":"task.succeeded","taskId":"sr_doc1","state":"succeeded"}'
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(handle(body, signed(body)), 200)
            self.assertEqual(handle(body, signed(body)), 200)
        self.assertEqual(namespace["seen_deliveries"], {"whd_doc"})
        forged = signed(body)
        forged["X-SparkRay-Signature"] = "v1=" + "0" * 64
        self.assertEqual(handle(body, forged), 400)

    def test_the_readme_uses_no_stale_identifiers(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        for stale in ("quoteId", "quote_id", "maxCharge", "estimatedCost\"]",
                      "X-Webhook-", "payload_version", "retention_seconds", "characters",
                      "assets.usage", "/api/v1/jobs/createTask"):
            self.assertNotIn(stale, readme)
        manifest = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
        self.assertIn('name = "sparkray"', manifest)
        self.assertIn("pip install sparkray", readme)


class ExampleTests(DocsTestCase):
    def run_example(self, name: str, *argv: str) -> tuple[int, str]:
        output = io.StringIO()
        with mock.patch.object(sys, "argv", [name, *argv]), \
                contextlib.redirect_stdout(output), \
                self.assertRaises(SystemExit) as exited:
            runpy.run_path(str(ROOT / "examples" / name), run_name="__main__")
        return int(exited.exception.code or 0), output.getvalue()

    def test_check_connection_is_read_only(self):
        code, printed = self.run_example("check_connection.py")
        self.assertEqual(code, 0)
        self.assertIn(MODEL, printed)
        self.assertIn("Available balance: 10.00 USD", printed)
        self.assertEqual({call[0] for call in self.api.calls}, {"GET"})

    def test_quote_uses_the_catalog_example_and_creates_nothing(self):
        code, printed = self.run_example("quote.py", MODEL)
        self.assertEqual(code, 0)
        self.assertIn("Would reserve 0.040000000 USD", printed)
        quote = [call for call in self.api.calls if call[1] == "/api/v1/jobs/quote"]
        self.assertEqual(quote[0][2], {"model": MODEL, "input": {"prompt": "a fox"}})
        self.assertEqual(self.api.creates(), [])
        code, printed = self.run_example("quote.py", MODEL, "--max-cost", "0.01")
        self.assertEqual(code, 1)
        self.assertIn("Not safe to run", printed)

    def test_guarded_run_spends_only_with_the_explicit_flag(self):
        code, printed = self.run_example("guarded_run.py", MODEL, "--max-cost", "0.50")
        self.assertEqual(code, 0)
        self.assertIn("Dry run: nothing was created", printed)
        self.assertEqual(self.api.creates(), [])

        code, printed = self.run_example("guarded_run.py", MODEL, "--max-cost", "0.01",
                                         "--yes-spend")
        self.assertEqual(code, 1)
        self.assertEqual(self.api.creates(), [], "over the ceiling, even with --yes-spend")

        code, printed = self.run_example("guarded_run.py", MODEL, "--max-cost", "0.50",
                                         "--yes-spend")
        self.assertEqual(code, 0)
        self.assertEqual(len(self.api.creates()), 1)
        self.assertEqual(self.api.creates()[0][2]["expectedCost"], "0.040000000")
        self.assertIn("0.040000000 USD charged", printed)
        self.assertIn(OUTPUT_URL, printed)

    def test_webhook_receiver_verifies_and_dedupes(self):
        receiver = runpy.run_path(str(ROOT / "examples" / "webhook_receiver.py"),
                                  run_name="example")
        handle = receiver["handle_delivery"]
        body = b'{"event":"task.failed","taskId":"sr_doc1","state":"expired"}'
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            self.assertEqual(handle(body, signed(body), "whsec_test_0000"), 200)
            self.assertEqual(handle(body, signed(body), "whsec_test_0000"), 200)
            self.assertEqual(handle(body, signed(body), "whsec_test_wrong"), 400)
        self.assertEqual(printed.getvalue().count("sr_doc1"), 1, "the duplicate is dropped")

    def test_examples_never_hard_code_a_key(self):
        for path in (ROOT / "examples").glob("*.py"):
            source = path.read_text(encoding="utf-8")
            self.assertNotRegex(source, r"sk-sr-[A-Za-z0-9]", path.name)


class PublicSurfaceTests(unittest.TestCase):
    def test_the_package_reexports_the_module(self):
        self.assertIs(sparkray.SparkRayClient, _client.SparkRayClient)


if __name__ == "__main__":
    unittest.main()
