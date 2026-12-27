"""Regression tests for Wave 2B optimizations: E-01 polling/Retry-After/jitter/hint,
E-02 persistent connection pool/proxy/gzip/streaming upload/dedicated async executor,
and E-05 sliding concurrency pool in run_batch."""

from __future__ import annotations

import asyncio
import base64
import contextvars
import gzip
import http.server
import json
import os
import pathlib
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import sparkray
from sparkray import AsyncSparkRayClient, SparkRayClient, _client

KEY = "sk-sr-test_0000"


def bare(data: object, status: int = 200, headers: dict[str, str] | None = None):
    return status, headers or {}, json.dumps(data).encode()


def envelope(data: object, status: int = 200, headers: dict[str, str] | None = None):
    body = {"code": 200, "msg": "success", "data": data, "request_id": "req_env"}
    return status, headers or {}, json.dumps(body).encode()


def record(task_id: str = "sr_1", state: str = "running", **extra: object) -> dict[str, object]:
    task: dict[str, object] = {
        "taskId": task_id,
        "model": "publisher/model/text-to-video",
        "state": state,
        "cost": "0.100000000",
        "settled": state in {"succeeded", "failed", "expired", "canceled"},
        "createdAt": "2026-12-26T10:00:00Z",
        "deadlineAt": "2026-12-26T10:20:00Z",
        "contentState": "present",
    }
    task.update(extra)
    return task


class QueueTransport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append((method, url, dict(headers), body, timeout))
        if not self.responses:
            raise AssertionError(f"unexpected request: {method} {url}")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class PollingWave2Tests(unittest.IsolatedAsyncioTestCase):
    def test_wait_disables_inner_get_task_retries_on_429_and_503(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport([
            (429, {"Retry-After": "120"}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            (503, {}, b'{"error":{"code":"unavailable"}}'),
            bare(record("sr_1", "succeeded")),
        ])

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        # max_retries=2 by default: wait must NOT amplify each failed poll into 3 requests!
        client = SparkRayClient(
            KEY,
            transport=transport,
            max_retries=2,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        result = client.wait_for_terminal("sr_1", timeout_seconds=600.0)
        self.assertEqual(result["state"], "succeeded")
        # Exactly 3 calls total (1 for 429, 1 for 503, 1 for 200), not 3+3+1=7.
        self.assertEqual(len(transport.calls), 3)
        # Retry-After: 120 honoured with positive jitter (+0..20% -> 132.0 at random=0.5).
        self.assertAlmostEqual(sleeps[0], 132.0)
        # Consecutive transient error #2 backs off exponentially (3 * 2^1 = 6.0).
        self.assertAlmostEqual(sleeps[1], 6.0)

    async def test_async_wait_disables_inner_retries_and_honours_retry_after_http_date(self):
        wall_now = 1_798_300_800.0  # 2026-12-26T16:00:00Z
        clock = [0.0]
        sleeps: list[float] = []
        # HTTP-date 90 seconds in the future (RFC 9110)
        http_date = "Sat, 26 Dec 2026 16:01:30 GMT"
        transport = QueueTransport([
            (429, {"Retry-After": http_date}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            bare(record("sr_async", "succeeded")),
        ])

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        async with AsyncSparkRayClient(
            KEY,
            transport=transport,
            max_retries=2,
            sleep=sleep,
            monotonic=lambda: clock[0],
            wall_time=lambda: wall_now + clock[0],
            random_value=lambda: 1.0,
        ) as client:
            result = await client.wait_for_terminal("sr_async", timeout_seconds=600.0)
        self.assertEqual(result["state"], "succeeded")
        self.assertEqual(len(transport.calls), 2)
        # 90 s with +20% positive jitter at random=1.0 -> 108.0 s.
        self.assertAlmostEqual(sleeps[0], 108.0)

    def test_retry_after_exceeding_wait_budget_does_not_violate_header(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport([
            (429, {"Retry-After": "120"}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            bare(record("sr_1", "succeeded")),
        ])
        client = SparkRayClient(
            KEY,
            transport=transport,
            sleep=sleeps.append,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        with self.assertRaises(sparkray.SparkRayWaitTimeoutError) as caught:
            client.wait_for_terminal("sr_1", timeout_seconds=30.0)
        self.assertEqual(caught.exception.task_id, "sr_1")
        # Must NOT hammer with a second call or violate Retry-After.
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])

    def test_jitter_is_not_flattened_at_poll_cap(self):
        for rv, expected_cap in ((0.0, 16.0), (0.5, 20.0), (1.0, 24.0)):
            with self.subTest(random_value=rv):
                clock = [0.0]
                sleeps: list[float] = []
                transport = QueueTransport(
                    [bare(record("sr_1", "running"))] * 8 + [bare(record("sr_1", "succeeded"))]
                )

                def sleep(s: float, _sleeps=sleeps, _clock=clock) -> None:
                    _sleeps.append(s)
                    _clock[0] += s

                client = SparkRayClient(
                    KEY,
                    transport=transport,
                    sleep=sleep,
                    monotonic=lambda _c=clock: _c[0],
                    random_value=lambda _rv=rv: _rv,
                )
                client.wait_for_terminal("sr_1", timeout_seconds=600.0)
                self.assertAlmostEqual(sleeps[-1], expected_cap)

    def test_custom_interval_and_max_interval_are_strictly_honoured(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport(
            [bare(record("sr_1", "running"))] * 5 + [bare(record("sr_1", "succeeded"))]
        )

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        client = SparkRayClient(
            KEY,
            transport=transport,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        client.wait_for_terminal("sr_1", timeout_seconds=600.0, interval=1.0, max_interval=3.0)
        self.assertEqual(sleeps, [1.0, 1.5, 2.25, 3.0, 3.0])

        # Fixed interval when interval == max_interval, ignoring server hint.
        sleeps.clear()
        clock[0] = 0.0
        hinted = QueueTransport([
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "15000"}),
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "15000"}),
            bare(record("sr_1", "succeeded")),
        ])
        client2 = SparkRayClient(
            KEY,
            transport=hinted,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        client2.wait_for_terminal("sr_1", timeout_seconds=60.0, interval=0.5, max_interval=0.5)
        self.assertEqual(sleeps, [0.5, 0.5])

        with self.assertRaises(ValueError):
            client2.wait_for_terminal("sr_1", interval=5.0, max_interval=2.0)
        with self.assertRaises(ValueError):
            client2.wait_for_terminal("sr_1", interval=0.0)

    def test_poll_after_ms_hint_header_is_honoured_and_clamped(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport([
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "12000"}),
            bare(record("sr_1", "running"), headers={"x-sparkray-poll-after-ms": "100"}),
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "999999"}),
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "not-a-number"}),
            bare(record("sr_1", "succeeded")),
        ])

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        client = SparkRayClient(
            KEY,
            transport=transport,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        client.wait_for_terminal("sr_1", timeout_seconds=600.0)
        # 12000ms -> 12.0s; 100ms clamped to 0.5s; 999999ms clamped to 30.0s; invalid falls back.
        self.assertEqual(sleeps[:3], [12.0, 0.5, 30.0])
        self.assertAlmostEqual(sleeps[3], 6.75)

    def test_custom_max_interval_ignores_hint_but_still_obeys_retry_after(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport([
            bare(record("sr_1", "running"), headers={"X-SparkRay-Poll-After-Ms": "15000"}),
            (429, {"Retry-After": "10"}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            bare(record("sr_1", "succeeded")),
        ])

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        client = SparkRayClient(
            KEY,
            transport=transport,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        result = client.wait_for_terminal("sr_1", timeout_seconds=120.0, max_interval=4.0)
        self.assertEqual(result["state"], "succeeded")
        # Poll 1 ignores 15000ms hint because max_interval was set (sleeps 2.0s).
        # Poll 2 429 Retry-After: 10 is STILL strictly obeyed with +10% jitter -> 11.0s!
        self.assertEqual(sleeps, [2.0, 11.0])

    def test_transient_html_502_503_504_during_wait_retries_and_honours_retry_after(self):
        clock = [0.0]
        sleeps: list[float] = []
        transport = QueueTransport([
            (502, {"Content-Type": "text/html"}, b"<html>Bad Gateway</html>"),
            (
                503,
                {"Content-Type": "text/html", "Retry-After": "12"},
                b"<html>Service Unavailable</html>",
            ),
            (504, {"Content-Type": "text/html"}, b"<html>Gateway Timeout</html>"),
            bare(record("sr_html", "succeeded")),
        ])

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        client = SparkRayClient(
            KEY,
            transport=transport,
            max_retries=2,
            sleep=sleep,
            monotonic=lambda: clock[0],
            random_value=lambda: 0.5,
        )
        result = client.wait_for_terminal("sr_html", timeout_seconds=300.0)
        self.assertEqual(result["state"], "succeeded")
        self.assertEqual(len(transport.calls), 4)
        # 502 error #1 -> 3.0s; 503 with Retry-After 12 -> 13.2s; 504 error #3 -> 12.0s.
        self.assertAlmostEqual(sleeps[0], 3.0)
        self.assertAlmostEqual(sleeps[1], 13.2)
        self.assertAlmostEqual(sleeps[2], 12.0)

    def test_huge_numeric_retry_after_and_poll_hint_clamp_without_overflow(self):
        huge = "9" * 400
        parsed_retry = _client._parse_retry_after(huge)
        self.assertIsNotNone(parsed_retry)
        assert parsed_retry is not None
        self.assertEqual(parsed_retry, _client._MAX_PARSED_RETRY_AFTER_SECONDS)
        self.assertEqual(_client._parse_poll_after_ms(huge), _client.POLL_HINT_MAX_SECONDS)


class _KeepAliveHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, server_address, RequestHandlerClass):
        self.accept_count = 0
        self.accept_lock = threading.Lock()
        super().__init__(server_address, RequestHandlerClass)

    def get_request(self):
        conn, addr = super().get_request()
        with self.accept_lock:
            self.accept_count += 1
        return conn, addr


class ConnectionPoolAndStreamingTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env_patch = mock.patch.dict(
            os.environ,
            {"NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost"},
        )
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)

    def _start_server(self, handler_cls, ssl_context: ssl.SSLContext | None = None):
        server = _KeepAliveHTTPServer(("127.0.0.1", 0), handler_cls)
        if ssl_context is not None:
            server.socket = ssl_context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, server.server_address[1]

    def test_persistent_connection_reuses_single_tcp_socket_and_decodes_gzip(self):
        seen_accept_encoding: list[str | None] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                seen_accept_encoding.append(self.headers.get("Accept-Encoding"))
                payload = json.dumps({"object": "list", "data": []}).encode()
                if "gzip" in (self.headers.get("Accept-Encoding") or ""):
                    body = gzip.compress(payload)
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)

        server, port = self._start_server(Handler)
        with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
            for _ in range(5):
                res = client.list_model_ids()
                self.assertEqual(res["object"], "list")
            self.assertEqual(server.accept_count, 1, "all 5 calls should reuse 1 TCP socket")
            self.assertEqual(seen_accept_encoding, ["gzip"] * 5)
            self.assertEqual(sum(len(b) for b in client._pool._idle.values()), 1)
        # Context manager teardown closed the idle socket.
        self.assertEqual(client._pool._idle, {})

    def test_gzip_zip_bomb_is_refused_at_decompressed_ceiling(self):
        # 10 MiB of zeros compresses to ~10 KiB in gzip; decompressed exceeds 8 MiB ceiling.
        bomb = gzip.compress(b"A" * (_client.MAX_RESPONSE_BYTES + 1024))
        self.assertLess(len(bomb), 100_000)

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(bomb)))
                self.end_headers()
                self.wfile.write(bomb)

        _, port = self._start_server(Handler)
        with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
            with self.assertRaises(sparkray.SparkRayApiError) as caught:
                client.list_model_ids()
            self.assertIn("ceiling", str(caught.exception))

    def test_stale_keep_alive_disconnect_triggers_1x_reconnect_for_idempotent_calls(self):
        request_num = [0]

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                request_num[0] += 1
                if request_num[0] == 2:
                    # Simulate a keep-alive socket closed mid-flight right as request 2 arrives.
                    self.close_connection = True
                    return
                body = json.dumps({"object": "list", "data": [{"n": request_num[0]}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server, port = self._start_server(Handler)
        with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
            first = client.list_model_ids()
            self.assertEqual(first["data"][0]["n"], 1)
            # Request 2 hits stale socket -> RemoteDisconnected -> 1x fresh reconnect -> succeeds!
            second = client.list_model_ids()
            self.assertEqual(second["data"][0]["n"], 3)
            self.assertEqual(server.accept_count, 2)

    def test_tls_connection_reuse_and_ssl_verification(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cert_path = os.path.join(tmpdir, "cert.pem")
            key_path = os.path.join(tmpdir, "key.pem")
            proc = subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-keyout",
                    key_path,
                    "-out",
                    cert_path,
                    "-days",
                    "1",
                    "-nodes",
                    "-subj",
                    "/CN=127.0.0.1",
                    "-addext",
                    "subjectAltName=IP:127.0.0.1",
                ],
                capture_output=True,
                check=False,
            )
            if proc.returncode != 0:
                self.skipTest("openssl unavailable for loopback TLS test")

            server_ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            server_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            server_ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)

            class Handler(http.server.BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"

                def log_message(self, format, *args):
                    return

                def do_GET(self):
                    body = b'{"object":"list","data":[]}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            server, port = self._start_server(Handler, ssl_context=server_ctx)

            # Default SSL context rejects the self-signed cert (verification preserved).
            with (
                SparkRayClient(
                    KEY, base_url=f"https://127.0.0.1:{port}", max_retries=0
                ) as untrusted,
                self.assertRaises(sparkray.SparkRayConnectionError),
            ):
                untrusted.list_model_ids()

            # Trusted SSL context succeeds and reuses 1 TLS connection across 4 calls!
            before_accepts = server.accept_count
            client_ctx = ssl.create_default_context(cafile=cert_path)
            with SparkRayClient(
                KEY,
                base_url=f"https://127.0.0.1:{port}",
                ssl_context=client_ctx,
                max_retries=0,
            ) as trusted:
                for _ in range(4):
                    self.assertEqual(trusted.list_model_ids()["object"], "list")
                self.assertEqual(server.accept_count - before_accepts, 1)

    def test_http_proxy_no_proxy_and_https_proxy_connect_tunnel(self):
        proxy_requests: list[tuple[str, str, str | None]] = []

        class ProxyHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                proxy_requests.append(
                    (self.command, self.path, self.headers.get("Proxy-Authorization"))
                )
                body = b'{"object":"list","data":[{"via":"http_proxy"}]}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_CONNECT(self):
                proxy_requests.append(
                    (self.command, self.path, self.headers.get("Proxy-Authorization"))
                )
                # Refuse after recording CONNECT so we verify set_tunnel + Proxy-Authorization.
                self.send_response(407, "Proxy Authentication Test")
                self.send_header("Content-Length", "0")
                self.end_headers()

        _, proxy_port = self._start_server(ProxyHandler)
        expected_auth = "Basic " + base64.b64encode(b"alice:secret").decode("ascii")

        # HTTP_PROXY routes plain HTTP through proxy with absolute URI & Proxy-Authorization.
        with mock.patch.dict(
            os.environ,
            {
                "HTTP_PROXY": f"http://alice:secret@127.0.0.1:{proxy_port}",
                "HTTPS_PROXY": f"http://alice:secret@127.0.0.1:{proxy_port}",
                "NO_PROXY": "",
                "no_proxy": "",
            },
            clear=False,
        ):
            with SparkRayClient(KEY, base_url="http://127.0.0.1:9999", max_retries=0) as client:
                res = client.list_model_ids()
            self.assertEqual(res["data"][0]["via"], "http_proxy")
            self.assertEqual(
                proxy_requests[0],
                ("GET", "http://127.0.0.1:9999/v1/models", expected_auth),
            )

            # HTTPS_PROXY uses set_tunnel -> sends CONNECT with Proxy-Authorization!
            with (
                SparkRayClient(KEY, base_url="https://api.sparkray.ai", max_retries=0) as client,
                self.assertRaises(sparkray.SparkRayConnectionError),
            ):
                client.list_model_ids()
            self.assertEqual(
                proxy_requests[1],
                ("CONNECT", "api.sparkray.ai:443", expected_auth),
            )

        # NO_PROXY bypasses HTTP_PROXY.
        with mock.patch.dict(
            os.environ,
            {
                "HTTP_PROXY": f"http://127.0.0.1:{proxy_port}",
                "NO_PROXY": "127.0.0.1",
            },
            clear=False,
        ):
            self.assertIsNone(_client._resolve_proxy("http", "127.0.0.1", 9999))

    def test_all_proxy_socks5_is_ignored_and_direct_http_succeeds(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                body = b'{"object":"list","data":[{"direct":true}]}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        _, port = self._start_server(Handler)
        with mock.patch.dict(
            os.environ,
            {
                "ALL_PROXY": "socks5://127.0.0.1:1080",
                "all_proxy": "socks5://127.0.0.1:1080",
                "HTTP_PROXY": "",
                "HTTPS_PROXY": "",
                "NO_PROXY": "",
                "no_proxy": "",
            },
            clear=False,
        ):
            # Remove explicit empty overrides so ALL_PROXY is actually consulted.
            os.environ.pop("HTTP_PROXY", None)
            os.environ.pop("HTTPS_PROXY", None)
            with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
                res = client.list_model_ids()
            self.assertTrue(res["data"][0]["direct"])

        # Explicit HTTPS_PROXY=socks5://user:secret@... raises clear error without leaking creds.
        with mock.patch.dict(
            os.environ,
            {
                "HTTPS_PROXY": "socks5://alice:topsecret@127.0.0.1:1080",
                "NO_PROXY": "",
                "no_proxy": "",
            },
            clear=False,
        ):
            with (
                SparkRayClient(KEY, base_url="https://api.sparkray.ai", max_retries=0) as client,
                self.assertRaises(sparkray.SparkRayConnectionError) as caught,
            ):
                client.list_model_ids()
            msg = str(caught.exception)
            self.assertIn("socks5", msg)
            self.assertNotIn("alice", msg)
            self.assertNotIn("topsecret", msg)

    def test_broken_gzip_on_502_preserves_http_status_for_wait_retry(self):
        attempts = [0]

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                attempts[0] += 1
                if attempts[0] == 1:
                    body = b"<html>plain bad gateway claiming gzip</html>"
                    self.send_response(502)
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                body = json.dumps(record("sr_gz502", "succeeded")).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        _, port = self._start_server(Handler)
        with SparkRayClient(
            KEY,
            base_url=f"http://127.0.0.1:{port}",
            sleep=lambda _: None,
            max_retries=0,
        ) as client:
            result = client.wait_for_terminal("sr_gz502", timeout_seconds=60.0)
        self.assertEqual(result["state"], "succeeded")
        self.assertEqual(attempts[0], 2)

    def test_upload_file_streams_in_bounded_chunks_without_full_ram_read(self):
        received = bytearray()
        received_headers: dict[str, str] = {}
        read_sizes: list[int | None] = []
        payload = os.urandom(256 * 1024 + 137)

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                if self.path == "/api/v1/common/upload-url":
                    ticket = {
                        "fileId": "fil_stream1",
                        "key": "tmp/fil_stream1",
                        "uploadUrl": f"http://127.0.0.1:{self.server.server_address[1]}/storage/put",
                        "method": "PUT",
                        "headers": {
                            "Content-Type": "video/mp4",
                            "X-Amz-Meta-Signed": "yes",
                        },
                        "expiresAt": "2026-12-26T12:00:00Z",
                        "maxBytes": 10 * 1024 * 1024,
                    }
                    body = json.dumps({"code": 200, "msg": "ok", "data": ticket}).encode()
                elif self.path == "/api/v1/files/fil_stream1/commit":
                    committed = {
                        "fileId": "fil_stream1",
                        "status": "ready",
                        "bytes": len(payload),
                        "contentType": "video/mp4",
                        "uri": "sparkray://f/fil_stream1",
                    }
                    body = json.dumps({"code": 200, "msg": "ok", "data": committed}).encode()
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_PUT(self):
                for key, value in self.headers.items():
                    received_headers[key.lower()] = value
                length = int(self.headers.get("Content-Length") or "0")
                received.extend(self.rfile.read(length))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

        _, port = self._start_server(Handler)
        with tempfile.TemporaryDirectory() as tmpdir:
            file_path = pathlib.Path(tmpdir) / "clip.mp4"
            file_path.write_bytes(payload)

            real_open = open

            class SpyReader:
                def __init__(self, inner):
                    self._inner = inner

                def read(self, size=-1):
                    read_sizes.append(size)
                    return self._inner.read(size)

                def seekable(self):
                    return self._inner.seekable()

                def tell(self):
                    return self._inner.tell()

                def seek(self, pos):
                    return self._inner.seek(pos)

                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    self._inner.close()

            def spy_open(path, mode="r", *args, **kwargs):
                handle = real_open(path, mode, *args, **kwargs)
                if str(path) == str(file_path) and "b" in mode:
                    return SpyReader(handle)
                return handle

            with (
                mock.patch("builtins.open", side_effect=spy_open),
                SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client,
            ):
                committed = client.upload_file(str(file_path))

        self.assertEqual(committed["uri"], "sparkray://f/fil_stream1")
        self.assertEqual(bytes(received), payload)
        # Every read must be bounded (64 KiB chunks); never read(-1) / read(None)!
        self.assertGreater(len(read_sizes), 4)
        self.assertTrue(
            all(isinstance(s, int) and 0 < s <= _client._READ_CHUNK for s in read_sizes)
        )
        self.assertEqual(received_headers.get("content-type"), "video/mp4")
        self.assertEqual(received_headers.get("x-amz-meta-signed"), "yes")
        self.assertNotIn("authorization", received_headers)
        self.assertNotIn("accept-encoding", received_headers)

    def test_stale_keep_alive_does_not_auto_retry_non_idempotent_post(self):
        post_count = [0]

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                body = b'{"object":"list","data":[]}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                post_count[0] += 1
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                # Drop connection without sending response after receiving non-idempotent POST.
                self.close_connection = True

        _, port = self._start_server(Handler)
        with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
            # Prime the pool with one keep-alive GET.
            client.list_model_ids()
            # create_upload_url is non-idempotent (retryable=False, no Idempotency-Key):
            # mid-flight RemoteDisconnected must NOT silently send a second POST.
            with self.assertRaises(sparkray.SparkRayConnectionError):
                client.create_upload_url(content_type="image/png", byte_count=4)
        self.assertEqual(post_count[0], 1)

    def test_pre_closed_idle_socket_is_discarded_before_sending(self):
        calls = [0]

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                calls[0] += 1
                body = json.dumps({"object": "list", "data": [{"n": calls[0]}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                # Close socket right after sending 1st response even without Connection: close.
                if calls[0] == 1:
                    self.close_connection = True

        server, port = self._start_server(Handler)
        with SparkRayClient(KEY, base_url=f"http://127.0.0.1:{port}", max_retries=0) as client:
            self.assertEqual(client.list_model_ids()["data"][0]["n"], 1)
            # Wait briefly so TCP FIN arrives on the pooled socket.
            threading.Event().wait(0.05)
            self.assertEqual(client.list_model_ids()["data"][0]["n"], 2)
            self.assertEqual(server.accept_count, 2)

    def test_custom_transport_injection_bypasses_pool(self):
        transport = QueueTransport([bare({"object": "list", "data": []})])
        with SparkRayClient(KEY, transport=transport, max_retries=0) as client:
            self.assertIsNone(client._pool)
            self.assertEqual(client.list_model_ids()["object"], "list")
        self.assertEqual(len(transport.calls), 1)


class DedicatedExecutorAndSlidingBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_client_uses_dedicated_executor_not_default_loop_executor(self):
        seen_threads: list[str] = []

        def transport(method, url, headers, body, timeout):
            seen_threads.append(threading.current_thread().name)
            return bare({"object": "list", "data": []})

        # Saturate the event loop's default executor with a 1-worker executor that is blocked!
        loop = asyncio.get_running_loop()
        tiny_default = ThreadPoolExecutor(max_workers=1, thread_name_prefix="default-starved")
        loop.set_default_executor(tiny_default)
        release_blocker = threading.Event()
        blocker_started = threading.Event()

        def block_default():
            blocker_started.set()
            release_blocker.wait(timeout=5.0)

        blocker_task = asyncio.create_task(asyncio.to_thread(block_default))
        try:
            await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(None, lambda: None)
                if False
                else asyncio.sleep(0.02),
                timeout=1.0,
            )
            self.assertTrue(blocker_started.wait(timeout=2.0))

            # AsyncSparkRayClient MUST complete immediately on its own dedicated executor!
            client = AsyncSparkRayClient(KEY, transport=transport, max_workers=4, max_retries=0)
            async with client:
                result = await asyncio.wait_for(client.list_model_ids(), timeout=2.0)
                self.assertEqual(result["object"], "list")
            self.assertTrue(client._executor._shutdown)
            self.assertTrue(
                all(name.startswith("sparkray-async") for name in seen_threads),
                f"unexpected thread names: {seen_threads}",
            )
            with self.assertRaises(RuntimeError):
                await client.list_model_ids()
        finally:
            release_blocker.set()
            await blocker_task
            tiny_default.shutdown(wait=True)

    async def test_aclose_does_not_freeze_event_loop_while_worker_in_flight(self):
        release_worker = threading.Event()
        worker_started = threading.Event()

        def slow_transport(method, url, headers, body, timeout):
            worker_started.set()
            release_worker.wait(timeout=3.0)
            return bare({"object": "list", "data": []})

        heartbeats = 0
        stop_heartbeat = asyncio.Event()

        async def heartbeat() -> None:
            nonlocal heartbeats
            while not stop_heartbeat.is_set():
                heartbeats += 1
                await asyncio.sleep(0.01)

        hb_task = asyncio.create_task(heartbeat())
        try:
            t0 = time.monotonic()
            with self.assertRaises(asyncio.TimeoutError):
                async with AsyncSparkRayClient(
                    KEY, transport=slow_transport, max_workers=2, max_retries=0
                ) as client:
                    await asyncio.wait_for(client.list_model_ids(), timeout=0.05)
            elapsed = time.monotonic() - t0
            # __aexit__/aclose must return promptly without waiting 3s for slow_transport!
            self.assertLess(elapsed, 0.5)
            self.assertTrue(worker_started.is_set())
            before = heartbeats
            await asyncio.sleep(0.05)
            self.assertGreater(heartbeats, before)
        finally:
            release_worker.set()
            stop_heartbeat.set()
            await hb_task

    async def test_async_client_propagates_contextvars_to_worker_thread(self):
        trace_id: contextvars.ContextVar[str] = contextvars.ContextVar("trace_id", default="unset")
        observed: list[str] = []

        def transport(method, url, headers, body, timeout):
            observed.append(trace_id.get())
            return bare({"object": "list", "data": []})

        token = trace_id.set("req-trace-42")
        try:
            async with AsyncSparkRayClient(KEY, transport=transport, max_retries=0) as client:
                await client.list_model_ids()
        finally:
            trace_id.reset(token)
        self.assertEqual(observed, ["req-trace-42"])

    def test_sync_run_batch_uses_sliding_concurrency_pool_not_chunk_barrier(self):
        # Row 0 waits until rows 1, 2, AND 3 have all finished!
        # Under chunk-barrier batching (concurrency=2), rows 2 & 3 could NEVER start until row 0
        # finished, causing a deadlock. Under a sliding pool, worker #2 drains rows 1, 2, 3 while
        # worker #1 holds row 0, then releases row 0 and preserves exact manifest order.
        rows = [{"model": "m/x/y", "input": {"index": i}} for i in range(4)]
        fast_done = 0
        fast_lock = threading.Lock()
        all_fast_finished = threading.Event()

        def transport(method, url, headers, body, timeout):
            nonlocal fast_done
            if url.endswith("/jobs/quote"):
                return envelope({"amountUsd": "0.10", "maxAmountUsd": "0.10"})
            if url.endswith("/v1/tasks"):
                idx = json.loads(body)["input"]["index"]
                return bare(record(f"sr_{idx}", state="queued"), 202)
            task_id = url.rsplit("/", 1)[-1]
            if task_id == "sr_0":
                if not all_fast_finished.wait(timeout=3.0):
                    raise TimeoutError("chunk barrier blocked fast rows behind slow row 0")
            else:
                with fast_lock:
                    fast_done += 1
                    if fast_done == 3:
                        all_fast_finished.set()
            return bare(record(task_id, state="succeeded"))

        client = SparkRayClient(KEY, transport=transport, sleep=lambda _: None)
        results = client.run_batch(rows, max_total_cost_usd="1.00", concurrency=2)
        self.assertEqual([item["taskId"] for item in results], ["sr_0", "sr_1", "sr_2", "sr_3"])

    async def test_async_run_batch_uses_sliding_concurrency_pool_not_chunk_barrier(self):
        rows = [{"model": "m/x/y", "input": {"index": i}} for i in range(4)]
        fast_done = 0
        fast_lock = threading.Lock()
        all_fast_finished = threading.Event()

        def transport(method, url, headers, body, timeout):
            nonlocal fast_done
            if url.endswith("/jobs/quote"):
                return envelope({"amountUsd": "0.10", "maxAmountUsd": "0.10"})
            if url.endswith("/v1/tasks"):
                idx = json.loads(body)["input"]["index"]
                return bare(record(f"sr_{idx}", state="queued"), 202)
            task_id = url.rsplit("/", 1)[-1]
            if task_id == "sr_0":
                if not all_fast_finished.wait(timeout=3.0):
                    raise TimeoutError("chunk barrier blocked fast rows behind slow row 0")
            else:
                with fast_lock:
                    fast_done += 1
                    if fast_done == 3:
                        all_fast_finished.set()
            return bare(record(task_id, state="succeeded"))

        async with AsyncSparkRayClient(KEY, transport=transport, sleep=lambda _: None) as client:
            results = await client.run_batch(rows, max_total_cost_usd="1.00", concurrency=2)
        self.assertEqual([item["taskId"] for item in results], ["sr_0", "sr_1", "sr_2", "sr_3"])


if __name__ == "__main__":
    unittest.main()
