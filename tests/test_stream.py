"""Streaming text: status and content type are checked before parsing, error events raise, EOF
without [DONE] raises an interrupted error with the partial text, and nothing is retried."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
import unittest

MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_stream_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
m = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = m
SPEC.loader.exec_module(m)

KEY = "sk-sr-test_0000"
SSE = {"Content-Type": "text/event-stream; charset=utf-8", "X-SparkRay-Task-Id": "sr_s1",
       "X-SparkRay-Request-Id": "req_s1"}


def chunk(text: str) -> bytes:
    payload = {"object": "chat.completion.chunk", "choices": [{"delta": {"content": text}}]}
    return f"data: {json.dumps(payload)}\n\n".encode()


class StreamTransport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.closed = 0

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append((method, url, dict(headers), body, timeout))
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        status, headers_out, parts = item
        transport = self

        def lines():
            try:
                for part in parts:
                    if isinstance(part, BaseException):
                        raise part
                    yield part
            finally:
                transport.closed += 1

        return status, headers_out, lines()


def sync_client(transport):
    return m.SparkRayClient(KEY, stream_transport=transport, transport=lambda *a: None)


def collect_sync(transport):
    stream = sync_client(transport).stream(
        model="m/chat", input_data={"messages": [{"role": "user", "content": "hi"}]}
    )
    chunks = list(stream)
    return stream, chunks


def collect_async(transport):
    async def go():
        client = m.AsyncSparkRayClient(KEY, stream_transport=transport,
                                       transport=lambda *a: None)
        stream = await client.stream(
            model="m/chat", input_data={"messages": [{"role": "user", "content": "hi"}]}
        )
        chunks = [item async for item in stream]
        return stream, chunks

    return asyncio.run(go())


RUNNERS = (("sync", collect_sync), ("async", collect_async))


class StreamTests(unittest.TestCase):
    def test_a_complete_stream_yields_chunks_and_accumulates_text(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                transport = StreamTransport([(200, SSE, [
                    b": keep-alive\n\n", chunk("Hel"), chunk("lo"),
                    # A chunk split across two reads, and CRLF line endings.
                    chunk(" wor")[:10], chunk(" wor")[10:], b"data: [DONE]\r\n\r\n",
                ])])
                stream, chunks = collect(transport)
                self.assertEqual(len(chunks), 3)
                self.assertEqual(stream.text, "Hello wor")
                self.assertTrue(stream.done)
                self.assertEqual(stream.task_id, "sr_s1")
                self.assertEqual(stream.request_id, "req_s1")
                method, url, headers, body, _ = transport.calls[0]
                self.assertEqual((method, url), ("POST",
                                                 "https://api.sparkray.ai/api/v1/jobs/stream"))
                self.assertEqual(headers["Accept"], "text/event-stream")
                self.assertEqual(headers["Authorization"], f"Bearer {KEY}")
                self.assertEqual(json.loads(body)["model"], "m/chat")
                self.assertEqual(transport.closed, 1, "the connection is released")

    def test_eof_without_done_is_interrupted_with_partial_text_and_task_id(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                transport = StreamTransport([(200, SSE, [chunk("partial "), chunk("answer")])])
                with self.assertRaises(m.SparkRayStreamInterruptedError) as raised:
                    collect(transport)
                self.assertEqual(raised.exception.partial_text, "partial answer")
                self.assertEqual(raised.exception.task_id, "sr_s1")
                self.assertEqual(len(transport.calls), 1, "a stream is never retried")

    def test_a_dropped_connection_is_interrupted(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                transport = StreamTransport([(200, SSE, [chunk("so far"),
                                                         ConnectionResetError("reset")])])
                with self.assertRaises(m.SparkRayStreamInterruptedError) as raised:
                    collect(transport)
                self.assertEqual(raised.exception.partial_text, "so far")
                self.assertEqual(len(transport.calls), 1)

    def test_an_error_event_inside_the_stream_raises(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                error_line = b'data: {"error":{"message":"model overloaded","type":"api_error",' \
                             b'"code":"upstream_error"}}\n\n'
                transport = StreamTransport([(200, SSE, [chunk("a"), error_line, chunk("b")])])
                with self.assertRaises(m.SparkRayStreamError) as raised:
                    collect(transport)
                error = raised.exception
                self.assertNotIsInstance(error, m.SparkRayStreamInterruptedError)
                self.assertEqual(str(error), "model overloaded")
                self.assertEqual(error.code, "upstream_error")
                self.assertEqual(error.type, "api_error")
                self.assertEqual(error.partial_text, "a")
                self.assertEqual(error.task_id, "sr_s1")

    def test_a_chunk_that_is_not_json_raises_a_stream_error(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                transport = StreamTransport([(200, SSE, [b"data: {broken\n\n"])])
                with self.assertRaises(m.SparkRayStreamError):
                    collect(transport)

    def test_a_json_error_before_the_stream_starts_is_a_typed_api_error(self):
        cases = [
            (402, {"code": 40201, "msg": "insufficient balance", "request_id": "req_e"},
             m.SparkRayInsufficientBalanceError),
            (403, {"code": 40301, "msg": "model not allowed"}, m.SparkRayModelNotAllowedError),
            (429, {"code": 42901, "msg": "too many active tasks"},
             m.SparkRayConcurrencyLimitError),
            (503, {"code": 503, "msg": "unavailable"}, m.SparkRayServerError),
            (502, {"code": 502, "msg": "bad gateway"}, m.SparkRayServerError),
        ]
        for name, collect in RUNNERS:
            for status, body, expected in cases:
                with self.subTest(client=name, status=status):
                    transport = StreamTransport([(status, {"Content-Type": "application/json"},
                                                  [json.dumps(body).encode()])])
                    with self.assertRaises(expected) as raised:
                        collect(transport)
                    self.assertEqual(raised.exception.status, status)
                    # Never retried: a retry is a second paid request.
                    self.assertEqual(len(transport.calls), 1)

    def test_a_200_that_is_not_a_stream_is_refused_without_a_parse_crash(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                envelope_error = StreamTransport([(200, {"Content-Type": "application/json"},
                                                   [b'{"code":40202,"msg":"spend cap"}'])])
                with self.assertRaises(m.SparkRaySpendCapExceededError):
                    collect(envelope_error)
                html = StreamTransport([(200, {"Content-Type": "text/html"}, [b"<html>"])])
                with self.assertRaises(m.SparkRayStreamError) as raised:
                    collect(html)
                self.assertIn("text/html", str(raised.exception))

    def test_a_network_failure_before_the_stream_is_not_retried(self):
        for name, collect in RUNNERS:
            with self.subTest(client=name):
                transport = StreamTransport([ConnectionRefusedError("refused"),
                                             (200, SSE, [b"data: [DONE]\n\n"])])
                with self.assertRaises(m.SparkRayConnectionError):
                    collect(transport)
                self.assertEqual(len(transport.calls), 1)
                timeout = StreamTransport([TimeoutError("slow")])
                with self.assertRaises(m.SparkRayTimeoutError):
                    collect(timeout)

    def test_read_text_and_early_close(self):
        transport = StreamTransport([(200, SSE, [chunk("one "), chunk("two"),
                                                 b"data: [DONE]\n\n"])])
        self.assertEqual(sync_client(transport).stream(model="m/chat").read_text(), "one two")

        early = StreamTransport([(200, SSE, [chunk("one "), chunk("two"), b"data: [DONE]\n\n"])])
        with sync_client(early).stream(model="m/chat") as stream:
            next(stream)
        self.assertEqual(early.closed, 1, "leaving the block releases the connection")

        async def go():
            source = StreamTransport([(200, SSE, [chunk("x"), b"data: [DONE]\n\n"])])
            client = m.AsyncSparkRayClient(KEY, stream_transport=source,
                                           transport=lambda *a: None)
            async with await client.stream(model="m/chat") as stream:
                return await stream.read_text()

        self.assertEqual(asyncio.run(go()), "x")

    def test_blank_model_sends_nothing(self):
        transport = StreamTransport([])
        with self.assertRaises(ValueError):
            sync_client(transport).stream(model=" ")
        self.assertEqual(transport.calls, [])


if __name__ == "__main__":
    unittest.main()
