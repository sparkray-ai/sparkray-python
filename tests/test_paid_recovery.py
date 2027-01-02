"""Recovering paid work: what an error says about a create, and continuing a batch without paying
twice. Every case runs on the sync and the async client against an in-memory backend that keeps
tasks by idempotency key, as the real one does."""

from __future__ import annotations

import asyncio
import hashlib
import http.server
import json
import threading
import unittest
import unittest.mock
from decimal import Decimal

import sparkray
from sparkray import AsyncSparkRayClient, SparkRayClient

KEY = "sk-sr-test_0000"
MODEL = "acme/model/text-to-image"
FORBIDDEN = (403, "forbidden", "operation not available to this API key")
LOW_BALANCE = (402, "insufficient_balance", "Your balance is too low for this request.")
LIMITED = (429, "rate_limit_exceeded", "rate limit exceeded")
UNAVAILABLE = (503, "task_creation_failed", "could not reserve task balance")
# What a proxy or CDN answers with its own 400. The request never reached the server.
PROXY_400 = (
    b"<html><body><h1>400 Bad Request</h1></body></html>",
    b"",
    b'{"message":"Bad Request"}',
    b'{"code":400,"message":"Bad Request"}',
    b'{"code":400,"msg":"Bad Request"}',
    b'{"error":"Bad Request"}',
    b'{"error":{"code":400,"message":"Bad Request","status":"INVALID_ARGUMENT"}}',
    b'{"error":{"code":"BadRequest","message":"Bad Request"}}',
    b'{"error":{"type":"BadRequest","code":"InvalidParameter"}}',
    b'{"error":{"type":"invalid_request_error","code":"400"}}',
    b'{"code":400,"msg":"Bad Request","request_id":"req_1"}',  # not the format of this endpoint
)


class Backend:
    """Creates, replays, quotes and polls. ``create_script`` overrides the next creates in order:
    an exception is raised after the task is stored, a tuple is an error before it, bytes are the
    body of a proxy's own 400, "garbled" answers 202 with a broken body, "price rose" refuses a task
    that is already stored under its key, None behaves normally."""

    def __init__(self, *, bad=(), price="0.20", create_script=(), poll_error=None):
        self.bad = set(bad)
        self.price = price
        self.create_script = list(create_script)
        self.poll_error = poll_error
        self.reject_new = False  # store a new task as failed and answer its create with a 503
        self.running: set[str] = set()
        self.tasks: dict[str, dict] = {}
        self.by_key: dict[str, tuple[str, str]] = {}
        self.creates: list[tuple[str, dict]] = []
        self.create_timeouts: list[float] = []
        self.quotes = 0
        self.lock = threading.RLock()
        self.on_poll = None

    @staticmethod
    def error(status, code, message, headers=None, reason=None):
        kind = "invalid_request_error" if status in (400, 404, 409, 413) else "api_error"
        body = {"error": {"message": message, "type": kind, "code": code, "param": None}}
        if reason:
            body["error"]["reason"] = reason
        return status, headers or {}, json.dumps(body).encode()

    def __call__(self, method, url, headers, body, timeout):
        with self.lock:
            if url.endswith("/jobs/quote"):
                self.quotes += 1
                data = {"amountUsd": self.price, "currency": "USD"}
                return 200, {}, json.dumps({"code": 200, "data": data}).encode()
            if url.endswith("/v1/tasks"):
                self.create_timeouts.append(timeout)
                return self.create(headers["Idempotency-Key"], json.loads(body))
            task_id = url.rsplit("/", 1)[1]
            if self.on_poll is not None:
                self.on_poll(task_id)
            if self.poll_error is not None:
                if isinstance(self.poll_error, BaseException):
                    raise self.poll_error
                return self.error(*self.poll_error)
            if task_id not in self.tasks:
                return self.error(404, "not_found", "task not found")
            return 200, {}, json.dumps(self.record(task_id)).encode()

    def record(self, task_id):
        task = self.tasks[task_id]
        state = "running" if task_id in self.running else task["ends"]
        return {"taskId": task_id, "model": MODEL, "state": state, "settled": state != "running",
                "cost": "0" if state == "failed" else task["cost"],
                "errorMessage": "rejected" if state == "failed" else None}

    def create(self, key, body):
        self.creates.append((key, body))
        step = self.create_script.pop(0) if self.create_script else None
        if isinstance(step, tuple):
            return self.error(*step)
        if isinstance(step, bytes):
            return 400, {}, step
        digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        if key in self.by_key:
            task_id, stored = self.by_key[key]
            if stored != digest:
                return self.error(409, "invalid_request",
                                  "use a new idempotency key for a different request")
            state = self.record(task_id)["state"]
        elif Decimal(body["expectedCost"]) < Decimal(self.price):
            return self.error(409, "invalid_request", "review the updated price")
        else:
            task_id, state = f"sr_{len(self.tasks) + 1}", "queued"
            ends = "failed" if body["input"].get("prompt") in self.bad else "succeeded"
            self.tasks[task_id] = {"ends": ends, "cost": self.price, "key": key,
                                   "prompt": body["input"].get("prompt")}
            self.by_key[key] = (task_id, digest)
            if self.reject_new:
                self.tasks[task_id]["ends"] = "failed"
                return self.error(*UNAVAILABLE)
            if step == "price rose":
                self.tasks[task_id]["ends"] = "failed"
                return self.error(409, "invalid_request", "review the updated price",
                                  {"X-SparkRay-Task-Id": task_id}, "PRICE_CHANGED")
        if isinstance(step, BaseException):
            raise step
        headers = {"X-SparkRay-Task-Id": task_id}
        if step == "garbled":
            return 202, headers, b"<html>"
        return 202, headers, json.dumps({"taskId": task_id, "state": state,
                                         "estimatedCost": self.price}).encode()

    @property
    def keys(self):
        return [key for key, _ in self.creates]

    @property
    def paid(self):
        """Prompts of the tasks that were charged for."""
        return [task["prompt"] for task in self.tasks.values() if task["ends"] == "succeeded"]


def call(client_kind, backend, method, /, *args, client_options=None, **kwargs):
    options = {"base_url": "http://127.0.0.1:1", "sleep": lambda _: None,
               "random_value": lambda: 0.5, **(client_options or {})}
    if client_kind == "sync":
        return getattr(SparkRayClient(KEY, transport=backend, **options), method)(*args, **kwargs)

    async def main():
        async with AsyncSparkRayClient(KEY, transport=backend, **options) as client:
            return await getattr(client, method)(*args, **kwargs)

    return asyncio.run(main())


class BothClients(unittest.TestCase):
    def each(self):
        for kind in ("sync", "async"):
            with self.subTest(client=kind):
                yield kind

    def failing(self, kind, backend, method, error_class, *args, **kwargs):
        with self.assertRaises(error_class) as raised:
            call(kind, backend, method, *args, **kwargs)
        self.assertIs(type(raised.exception), error_class)
        return raised.exception

    def run_fails(self, kind, backend, error_class, **kwargs):
        return self.failing(kind, backend, "run", error_class, model=MODEL,
                            input_data={"prompt": "cat"}, max_cost_usd="1", **kwargs)


class CreateErrorTests(BothClients):
    def test_a_timeout_hands_back_the_generated_key_and_the_key_finds_the_task(self):
        for kind in self.each():
            backend = Backend(create_script=[TimeoutError("slow")])
            error = self.run_fails(kind, backend, sparkray.SparkRayTimeoutError,
                                   client_options={"max_retries": 0})
            self.assertEqual([error.idempotency_key], backend.keys)
            self.assertTrue(error.outcome_unknown)
            self.assertIsNone(error.task_id)
            self.assertIn("may have been created", str(error))
            self.assertIn(error.idempotency_key, str(error))

            task = call(kind, backend, "run", model=MODEL, input_data={"prompt": "cat"},
                        max_cost_usd="1", idempotency_key=error.idempotency_key)
            self.assertEqual(task["taskId"], "sr_1")
            self.assertEqual(len(backend.tasks), 1)

    def test_network_failures_and_5xx_leave_the_outcome_unknown(self):
        for kind in self.each():
            for step, error_class in (
                (ConnectionResetError("reset"), sparkray.SparkRayConnectionError),
                (UNAVAILABLE, sparkray.SparkRayServerError),
                ((408, "timeout", "request timeout"), sparkray.SparkRayApiError),
            ):
                error = self.run_fails(kind, Backend(create_script=[step]), error_class,
                                       client_options={"max_retries": 0})
                self.assertTrue(error.outcome_unknown, step)
                self.assertIn("same idempotency_key", error.recovery)
                self.assertEqual(error.message, str(error))

    def test_one_unclear_attempt_makes_the_outcome_unknown_whatever_follows(self):
        for kind in self.each():
            for last, error_class in (
                (LIMITED, sparkray.SparkRayRateLimitError),
                ((401, "invalid_api_key", "API key revoked"),
                 sparkray.SparkRayAuthenticationError),
            ):
                backend = Backend(create_script=[ConnectionResetError("reset"), last, last])
                error = self.run_fails(kind, backend, error_class)
                self.assertTrue(error.outcome_unknown)
                self.assertEqual({error.idempotency_key}, set(backend.keys))

    def test_a_clear_refusal_carries_the_key_and_no_warning(self):
        for kind in self.each():
            for step, error_class in (
                (LIMITED, sparkray.SparkRayRateLimitError),
                (LOW_BALANCE, sparkray.SparkRayInsufficientBalanceError),
                (FORBIDDEN, sparkray.SparkRayMissingCapabilityError),
            ):
                backend = Backend(create_script=[step] * 3)
                error = self.run_fails(kind, backend, error_class)
                self.assertFalse(error.outcome_unknown)
                self.assertEqual({error.idempotency_key}, set(backend.keys))
                self.assertNotIn("may have been created", str(error))
                self.assertEqual(len(backend.keys), 3 if step is LIMITED else 1)

    def test_a_refusal_that_repeats_does_not_advise_to_send_a_lost_create_again(self):
        for kind in self.each():
            for refusal, error_class in (
                ((409, "invalid_request", "use a new idempotency key for a different request"),
                 sparkray.SparkRayIdempotencyConflictError),
                ((403, "forbidden", "This model isn't available on this account."),
                 sparkray.SparkRayModelUnavailableError),
            ):
                error = self.run_fails(kind, Backend(create_script=[refusal]), error_class)
                self.assertFalse(error.outcome_unknown)
                self.assertNotIn("earlier attempt", str(error))

                backend = Backend(create_script=[ConnectionResetError("reset"), refusal])
                error = self.run_fails(kind, backend, error_class)
                self.assertTrue(error.outcome_unknown)
                self.assertEqual(len(backend.keys), 2)
                for text in (str(error), error.message, error.recovery):
                    self.assertIn("Wait a minute, then look for it with list_tasks", text)
                    self.assertIn("with a new key", text)
                    self.assertNotIn("identical request", text)

    def test_a_price_change_leaves_an_unanswered_attempt_open(self):
        # The server looks the key up, then asks for the price. The first attempt can be accepted in
        # between, so the refusal of the second one proves nothing about it.
        for kind in self.each():
            for lost in (ConnectionResetError("reset"), UNAVAILABLE):
                backend = Backend(create_script=[
                    lost, (409, "invalid_request", "no", None, "PRICE_CHANGED"),
                ])
                error = self.run_fails(kind, backend, sparkray.SparkRayPriceChangedError)
                self.assertTrue(error.outcome_unknown)
                self.assertIsNone(error.task_id)
                self.assertEqual(error.reason, "PRICE_CHANGED")
                self.assertEqual(backend.keys, [error.idempotency_key] * 2)
                for text in (str(error), error.message, error.recovery):
                    steps = ["may have created the task", "Wait a minute", error.idempotency_key,
                             "list_tasks", "Only if there is no task", "new key"]
                    places = [text.index(step) for step in steps]
                    self.assertEqual(places, sorted(places), text)
                    self.assertNotIn("charged", text)

                # The advice: the same request and key find the task of the lost attempt, if any.
                body = backend.creates[0][1]
                again = {"model": MODEL, "input_data": body["input"],
                         "expected_cost": body["expectedCost"],
                         "idempotency_key": error.idempotency_key}
                if lost is UNAVAILABLE:
                    backend.price = "0.30"
                    settled = self.failing(kind, backend, "create_task",
                                           sparkray.SparkRayPriceChangedError, **again)
                    self.assertFalse(settled.outcome_unknown)
                    self.assertIn("new Idempotency-Key", settled.recovery)
                    self.assertIn("If an earlier call with that key got no answer, first wait a "
                                  "minute and look for its task", settled.recovery)
                else:
                    self.assertEqual(call(kind, backend, "create_task", **again)["taskId"], "sr_1")

    def test_a_413_settles_a_dropped_connection(self):
        for kind in self.each():
            keys = []

            def transport(method, url, headers, body, timeout, keys=keys):
                keys.append(headers["Idempotency-Key"])
                if len(keys) == 1:
                    raise ConnectionResetError("reset")
                return Backend.error(413, "payload_too_large", "request body too large")

            error = self.failing(kind, transport, "create_task",
                                 sparkray.SparkRayInvalidRequestError, model=MODEL,
                                 expected_cost="0.20")
            self.assertEqual(keys, [error.idempotency_key] * 2)
            self.assertFalse(error.outcome_unknown)
            self.assertNotIn("identical request", f"{error} {error.recovery}")
            self.assertIn("sparkray:// reference", error.recovery)

    def test_the_task_id_header_counts_only_on_a_2xx(self):
        for kind in self.each():
            error = self.run_fails(kind, Backend(create_script=["garbled"]),
                                   sparkray.SparkRayApiError)
            self.assertEqual(error.task_id, "sr_1")
            self.assertFalse(error.outcome_unknown)
            self.assertIn("sr_1 was created", str(error))

            refused = (*UNAVAILABLE, {"X-SparkRay-Task-Id": "sr_refused"})
            error = self.run_fails(kind, Backend(create_script=[refused] * 3),
                                   sparkray.SparkRayServerError)
            self.assertIsNone(error.task_id)
            self.assertNotIn("sr_refused", str(error))

    def test_create_task_and_retry_task_hand_back_their_keys(self):
        for kind in self.each():
            error = self.failing(kind, Backend(create_script=[LOW_BALANCE]), "create_task",
                                 sparkray.SparkRayInsufficientBalanceError, model=MODEL,
                                 idempotency_key="mine")
            self.assertEqual(error.idempotency_key, "mine")

            keys = []

            def drop(method, url, headers, body, timeout, keys=keys):
                keys.append(headers["Idempotency-Key"])
                raise ConnectionResetError("reset")

            error = self.failing(kind, drop, "retry_task", sparkray.SparkRayConnectionError,
                                 "sr_1", client_options={"max_retries": 0})
            self.assertEqual([error.idempotency_key], keys)
            self.assertTrue(error.outcome_unknown)

    def test_creating_waits_40_seconds_unless_the_caller_chose_a_timeout(self):
        for kind in self.each():
            for options, expected in (({}, 40.0), ({"request_timeout_seconds": 30.0}, 30.0),
                                      ({"request_timeout_seconds": 5}, 5.0)):
                backend = Backend()
                call(kind, backend, "create_task", model=MODEL, expected_cost="0.20",
                     client_options={"monotonic": lambda: 0.0, **options})
                self.assertEqual(backend.create_timeouts, [expected])
        client = SparkRayClient(KEY, transport=Backend())
        self.assertEqual(client.request_timeout_seconds, 30.0)


class AcceptedErrorTests(BothClients):
    def assert_recoverable(self, error, backend):
        self.assertEqual(error.task_id, "sr_1")
        self.assertEqual([error.idempotency_key], backend.keys)
        self.assertFalse(error.outcome_unknown)

    def test_every_error_after_acceptance_names_the_task(self):
        for kind in self.each():
            for poll_error, error_class in (
                (FORBIDDEN, sparkray.SparkRayMissingCapabilityError),
                ((401, "invalid_api_key", "API key revoked"),
                 sparkray.SparkRayAuthenticationError),
                ((404, "not_found", "task not found"), sparkray.SparkRayNotFoundError),
            ):
                backend = Backend(poll_error=poll_error)
                error = self.run_fails(kind, backend, error_class)
                self.assert_recoverable(error, backend)
                self.assertIn("sr_1 was created and is billed normally", str(error))
                self.assertIn("do not submit it again", error.message)

    def test_a_wait_timeout_and_a_failed_task_keep_their_text_and_gain_the_key(self):
        for kind in self.each():
            backend = Backend()
            backend.running.add("sr_1")
            error = self.run_fails(kind, backend, sparkray.SparkRayWaitTimeoutError,
                                   timeout_seconds=0.5)
            self.assert_recoverable(error, backend)
            self.assertEqual(str(error).count("billed normally"), 1)

            backend = Backend(bad=["cat"])
            error = self.run_fails(kind, backend, sparkray.SparkRayTaskFailedError)
            self.assert_recoverable(error, backend)
            self.assertEqual(str(error), "task sr_1 ended failed: rejected")


class CancellationTests(unittest.IsolatedAsyncioTestCase):
    def test_keyboard_interrupt_passes_through_unchanged(self):
        for stage in ("create", "wait"):
            with self.subTest(stage=stage):
                interrupt = KeyboardInterrupt()
                backend = Backend(create_script=[interrupt] if stage == "create" else [],
                                  poll_error=interrupt)
                with self.assertRaises(KeyboardInterrupt) as raised:
                    call("sync", backend, "run", model=MODEL, max_cost_usd="1")
                self.assertIs(raised.exception, interrupt)
                self.assertEqual(interrupt.args, ())
                self.assertEqual([interrupt.idempotency_key], backend.keys)
                self.assertEqual(interrupt.task_id, None if stage == "create" else "sr_1")
                self.assertEqual(interrupt.outcome_unknown, stage == "create")
                self.assertEqual(len(interrupt.__notes__), 1)

    async def test_cancelling_the_wait_still_cancels_and_names_the_task(self):
        backend = Backend()
        backend.running.add("sr_1")
        polled = asyncio.Event()
        loop = asyncio.get_running_loop()
        backend.on_poll = lambda _: loop.call_soon_threadsafe(polled.set)
        async with AsyncSparkRayClient(KEY, transport=backend) as client:
            running = asyncio.create_task(client.run(model=MODEL, max_cost_usd="1"))
            await polled.wait()
            running.cancel()
            with self.assertRaises(asyncio.CancelledError) as raised:
                await running
            self.assertTrue(running.cancelled())
        self.assertEqual(raised.exception.task_id, "sr_1")
        self.assertEqual([raised.exception.idempotency_key], backend.keys)

        backend.running.add("sr_2")
        async with AsyncSparkRayClient(KEY, transport=backend) as client:
            with self.assertRaises(TimeoutError) as timed_out:
                await asyncio.wait_for(client.run(model=MODEL, max_cost_usd="1"), 0.2)
        self.assertEqual(timed_out.exception.__cause__.task_id, "sr_2")

    async def test_cancelling_the_create_says_the_task_may_exist(self):
        backend = Backend()
        started, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()

        def transport(method, url, headers, body, timeout):
            answer = backend(method, url, headers, body, timeout)
            if url.endswith("/v1/tasks"):
                loop.call_soon_threadsafe(started.set)
                release.wait(5)
            return answer

        async with AsyncSparkRayClient(KEY, transport=transport) as client:
            running = asyncio.create_task(client.run(model=MODEL, max_cost_usd="1"))
            await started.wait()
            running.cancel()
            with self.assertRaises(asyncio.CancelledError) as raised:
                await running
            release.set()
        self.assertEqual([raised.exception.idempotency_key], backend.keys)
        self.assertTrue(raised.exception.outcome_unknown)
        self.assertIsNone(raised.exception.task_id)


def rows(*prompts):
    return [{"model": MODEL, "input": {"prompt": prompt}} for prompt in prompts]


class BatchTests(BothClients):
    def batch(self, kind, backend, manifest, **kwargs):
        kwargs.setdefault("max_total_cost_usd", "5")
        kwargs.setdefault("concurrency", 1)
        return call(kind, backend, "run_batch", manifest, batch_id="b1", **kwargs)

    def batch_fails(self, kind, backend, error_class, manifest, **kwargs):
        with self.assertRaises(error_class) as raised:
            self.batch(kind, backend, manifest, **kwargs)
        self.assertIs(type(raised.exception), error_class)
        return raised.exception

    def batch_fails_with(self, kind, backend, status, manifest, **kwargs):
        with self.assertRaises(sparkray.SparkRayApiError) as raised:
            self.batch(kind, backend, manifest, **kwargs)
        self.assertEqual(raised.exception.status, status)
        return raised.exception

    def statuses(self, error):
        return [row.status for row in error.rows]

    def test_first_attempt_keys_never_change(self):
        # Replaying a batch from an earlier release must find its tasks. These values were
        # produced by 0.2.2; a different value here makes every existing batch pay again.
        manifest = [{"model": "acme/model/text-to-image", "input": {"prompt": "café", "seed": 1}},
                    {"model": " acme/model/text-to-image "}]
        for batch_id, digest in (
            ("spring", "17ba6811f65932a86e11746875a624fb472577e7c4648ac0c9a01c1a1213a75c"),
            ("", "f5ba43562d73f226cb75375f556ee96e382fcb2bc6161cb232639fefd48fbb73"),
        ):
            for kind in self.each():
                backend = Backend()
                call(kind, backend, "run_batch", manifest, max_total_cost_usd="5", concurrency=1,
                     batch_id=batch_id)
                self.assertEqual(backend.keys, [f"batch-{digest}-0", f"batch-{digest}-1"])

    def test_a_failed_row_does_not_stop_the_others(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            error = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("a", "BAD", "c"))
            self.assertEqual(error.task_id, "sr_2")
            self.assertEqual(self.statuses(error), ["succeeded", "failed", "succeeded"])
            self.assertEqual([row.task_id for row in error.rows], ["sr_1", "sr_2", "sr_3"])
            self.assertEqual([item and item["taskId"] for item in error.results],
                             ["sr_1", None, "sr_3"])
            self.assertIs(error.rows[1].error, error)
            self.assertIsNone(error.rows[0].error)
            self.assertEqual([row.idempotency_key for row in error.rows], backend.keys)

    def test_a_plain_replay_reports_the_failure_again_and_creates_nothing(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            for _ in range(3):
                self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                 rows("a", "BAD", "c"))
            self.assertEqual(len(backend.tasks), 3)

    def test_retry_failed_redoes_only_the_failed_row_under_suffixed_keys(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            manifest = rows("a", "BAD", "c")
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError, manifest)
            base = first.rows[1].idempotency_key

            # Still failing: one new task per call, and it is not paid for again within the call.
            again = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError, manifest,
                                     retry_failed=True)
            self.assertEqual(again.rows[1].idempotency_key, f"{base}-r1")
            self.assertEqual(len(backend.tasks), 4)

            backend.bad.clear()
            done = self.batch(kind, backend, manifest, retry_failed=True)
            self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_5", "sr_3"])
            self.assertIn(f"{base}-r2", backend.keys)
            self.assertEqual(backend.paid, ["a", "c", "BAD"])

            # Replaying the finished batch finds the same tasks.
            self.batch(kind, backend, manifest, retry_failed=True)
            self.assertEqual(len(backend.tasks), 5)

    def test_redoing_a_row_is_bounded(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            manifest = rows("BAD")
            for _ in range(25):
                self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError, manifest,
                                 retry_failed=True)
            self.assertEqual(len(backend.tasks), 21)

    def test_correcting_one_row_does_not_pay_for_the_others_again(self):
        for kind in self.each():
            for as_json in (False, True):
                backend = Backend(bad=["BAD"])
                first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                         rows("a", "BAD", "c"))
                resume = first.rows
                if as_json:
                    resume = json.loads(json.dumps([row.to_dict() for row in first.rows]))
                creates = len(backend.creates)
                done = self.batch(kind, backend, rows("a", "good", "c", "d"), resume=resume)
                self.assertEqual([item["taskId"] for item in done],
                                 ["sr_1", "sr_4", "sr_3", "sr_5"])
                self.assertEqual(len(backend.creates), creates + 2)
                self.assertEqual(backend.paid, ["a", "c", "good", "d"])

    def test_resume_survives_a_price_change(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            manifest = rows("a", "BAD", "c")
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError, manifest)
            backend.price = "0.30"
            backend.bad.clear()
            # Without the rows a replay cannot tell a paid task from a failed one: it says so and
            # creates nothing.
            blind = self.batch_fails(kind, backend, sparkray.SparkRayIdempotencyConflictError,
                                     manifest, retry_failed=True)
            self.assertEqual(self.statuses(blind), ["unknown"] * 3)
            self.assertIn("Do not change batch_id", str(blind))
            self.assertEqual(len(backend.tasks), 3)

            done = self.batch(kind, backend, manifest, resume=first.rows, retry_failed=True)
            self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_4", "sr_3"])
            self.assertEqual(backend.creates[-1][1]["expectedCost"], "0.30")

    def test_a_row_continues_under_a_new_key_after_a_price_change(self):
        for kind in self.each():
            for as_json in (False, True):
                backend = Backend(create_script=["price rose"])
                manifest = rows("a", "b")
                first = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                         manifest)
                old = backend.keys[0]
                self.assertEqual(self.statuses(first), ["not_created", "succeeded"])
                self.assertEqual(backend.keys.count(old), 1)
                self.assertEqual(first.idempotency_key, old)
                self.assertEqual(first.rows[0].idempotency_key, f"{old}-r1")
                self.assertIn("pass these rows as resume=", first.recovery)

                # Refused once more, this time before anything is stored: the next key again.
                backend.create_script = [(409, "invalid_request", "no", None, "PRICE_CHANGED")]
                resume = [row.to_dict() for row in first.rows] if as_json else first.rows
                second = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                          manifest, resume=resume)
                self.assertEqual(self.statuses(second), ["not_created", "succeeded"])

                backend.price = "0.30"
                self.batch(kind, backend, manifest, resume=second.rows)
                self.assertEqual(backend.paid, ["b", "a"])
                self.assertEqual(backend.creates[-1][1]["expectedCost"], "0.30")
                self.assertEqual([key for key in backend.keys if key.startswith(old)],
                                 [old, f"{old}-r1", f"{old}-r2"])

    def test_a_row_keeps_its_key_when_an_attempt_got_no_answer_before_the_price_change(self):
        price_rose = (409, "invalid_request", "no", None, "PRICE_CHANGED")
        for kind in self.each():
            for as_json in (False, True):
                now = [1_000_000.0]
                options = {"client_options": {"wall_time": lambda now=now: now[0]}}

                def resume(error, as_json=as_json):
                    if as_json:
                        return json.loads(json.dumps([row.to_dict() for row in error.rows]))
                    return error.rows

                # No task: after a minute the same request settles it, and the row moves on.
                backend = Backend(create_script=[UNAVAILABLE, price_rose])
                first = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                         rows("a"), **options)
                old = first.idempotency_key
                self.assertEqual(self.statuses(first), ["unknown"])
                self.assertEqual(first.rows[0].idempotency_key, old)
                backend.price = "0.30"
                now[0] += 59
                early = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                         rows("a"), resume=resume(first), **options)
                self.assertEqual(self.statuses(early), ["unknown"])
                self.assertTrue(early.outcome_unknown)
                self.assertIn("Wait a minute, then pass these rows as resume=", early.recovery)
                self.assertNotIn("new key", early.recovery)
                self.assertEqual(early.rows[0].idempotency_key, old)
                now[0] += 1
                settled = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                           rows("a"), resume=resume(early), **options)
                self.assertEqual(self.statuses(settled), ["not_created"])
                self.assertFalse(settled.outcome_unknown)
                self.batch(kind, backend, rows("a"), resume=resume(settled), **options)
                self.assertEqual(backend.keys, [old] * 4 + [f"{old}-r1"])
                self.assertEqual([body["expectedCost"] for _, body in backend.creates],
                                 ["0.20"] * 4 + ["0.30"])
                self.assertEqual(backend.paid, ["a"])

                # The lost attempt did create the task: it is found and not paid for again.
                backend = Backend(create_script=[ConnectionResetError("reset"), price_rose])
                first = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                         rows("a"), **options)
                backend.price = "0.30"
                done = self.batch(kind, backend, rows("a"), resume=resume(first), **options)
                self.assertEqual([item["taskId"] for item in done], ["sr_1"])
                self.assertEqual(backend.paid, ["a"])

    def test_a_late_task_of_an_unanswered_create_is_not_paid_for_twice(self):
        # Continuing at once, again and again, while the lost attempt is still on its way.
        for kind in self.each():
            backend = Backend(create_script=[
                UNAVAILABLE, *[(409, "invalid_request", "no", None, "PRICE_CHANGED")] * 3,
            ])
            error = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError, rows("a"))
            for _ in range(2):
                error = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                         rows("a"), resume=error.rows)
            backend.create(*backend.creates[0])  # now it arrives, at the old price
            backend.price = "0.30"
            self.batch(kind, backend, rows("a"), resume=error.rows)
            self.assertEqual(backend.paid, ["a"])

    def test_a_slow_price_refusal_counts_the_minute_from_when_it_was_sent(self):
        # The server looks the key up when the request arrives. The lost create is stored after
        # that, while the price is still being asked for.
        for kind in self.each():
            now = [1_000_000.0]
            options = {"client_options": {"wall_time": lambda now=now: now[0], "max_retries": 0}}
            backend = Backend(create_script=[UNAVAILABLE])
            first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("a"),
                                     **options)
            lost = backend.creates[0]
            now[0] += 35

            def slow(method, url, headers, body, timeout, backend=backend, now=now):
                answer = backend(method, url, headers, body, timeout)
                if url.endswith("/v1/tasks"):
                    now[0] += 25
                return answer

            backend.create_script = [(409, "invalid_request", "no", None, "PRICE_CHANGED")]
            second = self.batch_fails(kind, slow, sparkray.SparkRayPriceChangedError, rows("a"),
                                      resume=first.rows, **options)
            self.assertEqual(self.statuses(second), ["unknown"])
            self.assertTrue(second.outcome_unknown)
            backend.create(*lost)
            backend.price = "0.30"
            self.batch(kind, backend, rows("a"), resume=second.rows, **options)
            self.assertEqual(backend.paid, ["a"])

    def test_rows_saved_without_the_time_of_the_lost_create_wait_a_minute_too(self):
        for kind in self.each():
            for late in (True, False):
                now = [1_000_000.0]
                options = {"client_options": {"wall_time": lambda now=now: now[0],
                                              "max_retries": 0}}
                backend = Backend(create_script=[UNAVAILABLE])
                first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("a"),
                                         **options)
                lost = backend.creates[0]
                saved = [{name: value for name, value in row.to_dict().items()
                          if name != "unanswered_at"} for row in first.rows]
                backend.price = "0.30"
                now[0] += 5
                second = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                          rows("a"), resume=saved, **options)
                self.assertEqual(self.statuses(second), ["unknown"])
                self.assertEqual(second.rows[0].unanswered_at, now[0])
                now[0] += 60
                if late:
                    backend.price = "0.20"
                    backend.create(*lost)
                    backend.price = "0.30"
                else:
                    second = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                              rows("a"), resume=second.rows, **options)
                    self.assertEqual(self.statuses(second), ["not_created"])
                self.batch(kind, backend, rows("a"), resume=second.rows, **options)
                self.assertEqual(backend.paid, ["a"])

    def test_an_unknown_row_without_a_task_can_be_released_by_hand(self):
        for kind in self.each():
            backend = Backend(create_script=[UNAVAILABLE])
            options = {"client_options": {"max_retries": 0}}
            first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("a"),
                                     **options)
            backend.price = "0.30"
            second = self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError,
                                      rows("a"), resume=first.rows, **options)
            self.assertEqual(self.statuses(second), ["unknown"])
            saved = [row.to_dict() for row in second.rows]
            saved[0]["status"] = "not_created"  # list_tasks showed no task
            self.batch(kind, backend, rows("a"), resume=saved, **options)
            self.assertEqual(backend.paid, ["a"])
            self.assertEqual(backend.creates[-1][1]["expectedCost"], "0.30")

    def test_a_replay_after_a_refused_task_can_be_continued_as_the_error_says(self):
        # The price rose during submission, so the key belongs to a task that failed uncharged. A
        # replay without the rows of that run cannot know this.
        for kind in self.each():
            backend = Backend(create_script=["price rose"])
            self.batch_fails(kind, backend, sparkray.SparkRayPriceChangedError, rows("a"))
            backend.price = "0.30"
            blind = self.batch_fails(kind, backend, sparkray.SparkRayIdempotencyConflictError,
                                     rows("a"))
            self.assertEqual(self.statuses(blind), ["unknown"])
            for text in (str(blind), blind.recovery):
                self.assertIn("find the task with list_tasks, set task_id on this row", text)
                self.assertNotIn("identical request", text)
            blind.rows[0].task_id, blind.rows[0].status = "sr_1", "accepted"
            self.batch(kind, backend, rows("a"), resume=blind.rows, retry_failed=True)
            self.assertEqual(backend.paid, ["a"])
            self.assertEqual(len(backend.tasks), 2)

    def test_resume_accepts_a_key_with_a_high_number(self):
        for kind in self.each():
            backend = Backend()
            backend.price = "0.20"
            first = self.batch_fails(kind, Backend(create_script=["price rose"]),
                                     sparkray.SparkRayPriceChangedError, rows("a"))
            row = first.rows[0]
            row.idempotency_key = row.idempotency_key.removesuffix("-r1") + "-r120"
            self.batch(kind, backend, rows("a"), resume=[row.to_dict()])
            self.assertEqual(backend.keys, [row.idempotency_key])

    def test_an_unclear_create_is_resent_exactly_as_it_was(self):
        for kind in self.each():
            backend = Backend(create_script=[None, ConnectionResetError("reset")])
            manifest = rows("a", "b", "c")
            options = {"client_options": {"max_retries": 0}}
            first = self.batch_fails(kind, backend, sparkray.SparkRayConnectionError, manifest,
                                     **options)
            self.assertEqual(self.statuses(first), ["succeeded", "unknown", "not_created"])

            backend.price = "0.30"
            # A refusal that says nothing about the earlier create leaves the row uncertain.
            backend.create_script = [LIMITED]
            second = self.batch_fails(kind, backend, sparkray.SparkRayRateLimitError, manifest,
                                      resume=first.rows, **options)
            self.assertEqual(self.statuses(second), ["succeeded", "unknown", "not_created"])
            self.assertEqual(second.rows[1].expected_cost, "0.20")

            done = self.batch(kind, backend, manifest, resume=second.rows, **options)
            self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_2", "sr_3"])
            self.assertEqual(len(backend.tasks), 3)

    def test_an_uncertain_row_refused_with_400_has_no_task_and_can_be_corrected(self):
        for kind in self.each():
            options = {"client_options": {"max_retries": 0}}
            backend = Backend(create_script=[None, UNAVAILABLE])
            first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("a", "b"),
                                     **options)
            self.assertEqual(self.statuses(first), ["succeeded", "unknown"])
            with self.assertRaisesRegex(ValueError, "no clear answer"):
                self.batch(kind, backend, rows("a", "B"), resume=first.rows, **options)

            # The key is looked up before the input is checked, so this answer settles it.
            backend.create_script = [(400, "invalid_request", "prompt is not allowed")]
            second = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                      rows("a", "b"), resume=first.rows, **options)
            self.assertEqual(self.statuses(second), ["succeeded", "not_created"])
            self.assertFalse(second.outcome_unknown)
            self.batch(kind, backend, rows("a", "B"), resume=second.rows, **options)
            self.assertEqual(backend.paid, ["a", "B"])

            # A 413 settles it too: the earlier create sent the same body.
            backend = Backend(create_script=[UNAVAILABLE, (413, "payload_too_large", "too large")])
            first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("b"),
                                     **options)
            second = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                      rows("b"), resume=first.rows, **options)
            self.assertEqual(self.statuses(second), ["not_created"])

            # A 400 that follows another lost answer in the same call settles nothing.
            backend = Backend(create_script=[UNAVAILABLE])
            first = self.batch_fails(kind, backend, sparkray.SparkRayServerError, rows("b"),
                                     **options)
            backend.create_script = [UNAVAILABLE, (400, "invalid_request", "prompt is not allowed")]
            second = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                      rows("b"), resume=first.rows)
            self.assertEqual(self.statuses(second), ["unknown"])

    def test_a_400_from_a_proxy_does_not_settle_an_uncertain_row(self):
        for kind in self.each():
            for body in PROXY_400:
                options = {"client_options": {"max_retries": 0}}
                backend = Backend(create_script=[TimeoutError()])  # created, but the answer is lost
                first = self.batch_fails(kind, backend, sparkray.SparkRayTimeoutError, rows("a"),
                                         **options)
                backend.create_script = [body]
                second = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                          rows("a"), resume=first.rows, **options)
                self.assertEqual(self.statuses(second), ["unknown"], body)
                with self.assertRaisesRegex(ValueError, "no clear answer"):
                    self.batch(kind, backend, rows("A"), resume=second.rows, **options)
                self.batch(kind, backend, rows("a"), resume=second.rows, **options)
                self.assertEqual(backend.paid, ["a"], body)

                # A new row that never had an unclear answer is refused as before.
                fresh = self.batch_fails(kind, Backend(create_script=[body]),
                                         sparkray.SparkRayInvalidRequestError, rows("a"), **options)
                self.assertEqual(self.statuses(fresh), ["not_created"], body)

    def test_a_400_from_a_proxy_does_not_hide_the_task_of_an_earlier_run(self):
        for kind in self.each():
            for body in PROXY_400:
                backend = Backend()
                self.batch(kind, backend, rows("a", "b"))
                backend.create_script = [None, body]
                error = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                         rows("a", "b"))
                self.assertEqual(self.statuses(error), ["succeeded", "unknown"], body)
                with self.assertRaisesRegex(ValueError, "no clear answer"):
                    self.batch(kind, backend, rows("a", "B"), resume=error.rows)
                self.assertEqual(backend.paid, ["a", "b"], body)

    def test_only_the_servers_own_refusal_says_that_a_row_has_no_task(self):
        refusals = {400: "invalid_request", 404: "model_not_found", 409: "invalid_request",
                    413: "invalid_request", 422: "task_creation_failed"}
        for kind in self.each():
            for status, code in refusals.items():
                for sent, expected in ((code, "not_created"), ("InvalidParameter", "unknown")):
                    backend = Backend()
                    self.batch(kind, backend, rows("a", "b"))
                    backend.create_script = [None, (status, sent, "refused")]
                    error = self.batch_fails_with(kind, backend, status, rows("a", "b"))
                    self.assertEqual(self.statuses(error), ["succeeded", expected], (status, sent))

    def test_a_row_that_is_too_large_has_no_task_and_does_not_stop_the_others(self):
        for kind in self.each():
            backend = Backend()
            self.batch(kind, backend, rows("a", "b", "c"))
            backend.create_script = [None, (413, "payload_too_large", "request body too large")]
            error = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                     rows("a", "b", "c"))
            self.assertEqual(self.statuses(error), ["succeeded", "not_created", "succeeded"])
            self.assertEqual(len(backend.creates), 6)

    def test_an_error_that_would_hit_every_row_stops_new_creates(self):
        for kind in self.each():
            for step, error_class in (
                (LOW_BALANCE, sparkray.SparkRayInsufficientBalanceError),
                (FORBIDDEN, sparkray.SparkRayMissingCapabilityError),
                (LIMITED, sparkray.SparkRayRateLimitError),
                (UNAVAILABLE, sparkray.SparkRayServerError),
            ):
                backend = Backend(create_script=[None, step])
                error = self.batch_fails(kind, backend, error_class, rows("a", "b", "c", "d"),
                                         client_options={"max_retries": 0})
                self.assertEqual(len(backend.creates), 2)
                self.assertEqual(
                    self.statuses(error),
                    ["succeeded", "unknown" if step is UNAVAILABLE else "not_created",
                     "not_created", "not_created"],
                )

    def test_a_row_whose_own_request_is_refused_does_not_stop_the_others(self):
        for kind in self.each():
            backend = Backend(create_script=[(400, "invalid_request", "prompt is required")])
            error = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                     rows("a", "b"))
            self.assertEqual(self.statuses(error), ["not_created", "succeeded"])

    def test_rows_already_accepted_are_finished_after_a_stop(self):
        for kind in self.each():
            backend = Backend()
            backend.running.add("sr_1")
            refused = threading.Event()
            create = backend.create

            def scripted(key, body, backend=backend, create=create, refused=refused):
                if body["input"]["prompt"] == "b":
                    refused.set()
                    return backend.error(*LOW_BALANCE)
                return create(key, body)

            def on_poll(_, backend=backend, refused=refused):
                if refused.is_set():
                    backend.running.clear()

            backend.create, backend.on_poll = scripted, on_poll
            error = self.batch_fails(
                kind, backend, sparkray.SparkRayInsufficientBalanceError, rows("a", "b", "c"),
                concurrency=2)
            self.assertEqual(self.statuses(error), ["succeeded", "not_created", "not_created"])
            self.assertEqual(error.results[0]["taskId"], "sr_1")

    def test_an_interrupted_wait_is_picked_up_by_id(self):
        for kind in self.each():
            backend = Backend(poll_error=FORBIDDEN)
            first = self.batch_fails(kind, backend, sparkray.SparkRayMissingCapabilityError,
                                     rows("a", "b"))
            self.assertEqual(self.statuses(first), ["accepted", "not_created"])
            self.assertEqual(first.task_id, "sr_1")
            backend.poll_error = None
            done = self.batch(kind, backend, rows("a", "b"), resume=first.rows)
            self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_2"])

    def test_an_accepted_row_that_failed_meanwhile_is_redone(self):
        for kind in self.each():
            backend = Backend(bad=["a"], poll_error=FORBIDDEN)
            first = self.batch_fails(kind, backend, sparkray.SparkRayMissingCapabilityError,
                                     rows("a"))
            backend.poll_error = None
            backend.bad.clear()
            done = self.batch(kind, backend, rows("a"), resume=first.rows, retry_failed=True)
            self.assertEqual(done[0]["taskId"], "sr_2")
            self.assertTrue(backend.keys[-1].endswith("-0-r1"))

    def test_the_ceiling_covers_the_whole_batch_when_continuing(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("a", "BAD", "c"), max_total_cost_usd="0.60")
            fixed = rows("a", "good", "c")
            over = self.batch_fails(kind, backend, sparkray.SparkRayBudgetExceededError, fixed,
                                    resume=first.rows, max_total_cost_usd="0.59")
            self.assertEqual(self.statuses(over), ["succeeded", "not_created", "succeeded"])
            self.batch_fails(kind, backend, sparkray.SparkRayBudgetExceededError,
                             rows("a", "BAD", "c"), resume=first.rows, retry_failed=True,
                             max_total_cost_usd="0.59")
            self.assertEqual(len(backend.tasks), 3)
            self.batch(kind, backend, fixed, resume=first.rows, max_total_cost_usd="0.60")

            # Reading results that are already paid for needs no budget and no quote.
            backend = Backend()
            self.batch(kind, backend, rows("a"))
            backend = Backend(poll_error=FORBIDDEN)
            first = self.batch_fails(kind, backend, sparkray.SparkRayMissingCapabilityError,
                                     rows("a"))
            backend.poll_error, quotes = None, backend.quotes
            self.batch(kind, backend, rows("a"), resume=first.rows, max_total_cost_usd="0.01")
            self.assertEqual(backend.quotes, quotes)

    def test_a_changed_row_that_has_a_task_is_refused_before_anything_is_sent(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("a", "BAD", "c"))
            before = (backend.quotes, len(backend.creates))
            for changed in (rows("A", "BAD", "c"), rows("BAD", "a", "c")):
                with self.assertRaisesRegex(ValueError, "already has task sr_"):
                    self.batch(kind, backend, changed, resume=first.rows)
            self.assertEqual((backend.quotes, len(backend.creates)), before)

    def test_filtered_or_surplus_rows_are_refused_before_anything_is_sent(self):
        for kind in self.each():
            backend = Backend(bad=["B"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("a", "B", "c"))
            before = (backend.quotes, len(backend.creates))
            a, b, c = first.rows
            for resume, manifest, problem in (
                ([b, c], rows("a", "B2", "c"), "row 0 is missing"),
                ([a, c], rows("a", "B2", "c"), "row 1 is missing"),
                ([row for row in first.rows if row.status == "failed"], rows("a", "B", "c"),
                 "row 0 is missing"),
                ([c.to_dict(), a.to_dict()], rows("a", "B2", "c"), "row 1 is missing"),
                ([a, a, b], rows("a", "B2", "c"), "row 0 is listed twice"),
                ([a, b, c], rows("a", "B2"), "3 rows, but this batch has 2"),
            ):
                with self.assertRaisesRegex(ValueError, problem) as raised:
                    self.batch(kind, backend, manifest, resume=resume)
                self.assertIn("most recent run_batch error, unfiltered", str(raised.exception))
            self.assertEqual((backend.quotes, len(backend.creates)), before)

            # The order of the entries does not matter, and rows may be added at the end.
            done = self.batch(kind, backend, rows("a", "B2", "c", "d"), resume=[c, a, b])
            self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_4", "sr_3", "sr_5"])

    def test_incomplete_resume_entries_are_refused(self):
        error = self.batch_fails("sync", Backend(bad=["BAD"]), sparkray.SparkRayTaskFailedError,
                                 rows("a", "BAD"))
        good = error.rows[0].to_dict()
        for entries in (
            [{**good, "task_id": None}], [{**good, "status": "done"}], [{**good, "index": -1}],
            [{**good, "idempotency_key": "mine"}], [{**good, "worst_case_usd": None}],
            [{"index": 0}], ["sr_1"], [good, good],
        ):
            with self.subTest(entries=entries), self.assertRaises(ValueError):
                self.batch("sync", Backend(), rows("a", "BAD"), resume=entries)

    def test_a_failed_quote_creates_nothing_and_still_reports_the_rows(self):
        for kind in self.each():
            backend = Backend(price="0")
            error = self.batch_fails(kind, backend, sparkray.SparkRayQuoteUnusableError,
                                     rows("a", "b"))
            self.assertEqual(self.statuses(error), ["not_created"] * 2)
            self.assertEqual(error.results, [None, None])
            self.assertEqual(backend.creates, [])

    def test_the_camel_case_form_takes_the_new_options(self):
        for kind in self.each():
            backend = Backend(bad=["BAD"])
            first = self.failing(kind, backend, "runBatch", sparkray.SparkRayTaskFailedError,
                                 rows("BAD"), maxTotalCostUsd="1")
            backend.bad.clear()
            done = call(kind, backend, "runBatch", rows("BAD"), maxTotalCostUsd="1",
                        resume=first.rows, retryFailed=True)
            self.assertEqual(done[0]["taskId"], "sr_2")

    def test_keyboard_interrupt_carries_the_rows(self):
        interrupt = KeyboardInterrupt()
        backend = Backend()
        quote_stage = SparkRayClient(KEY, transport=backend)
        quote_stage.quote_task = unittest.mock.Mock(side_effect=interrupt)
        with self.assertRaises(KeyboardInterrupt) as raised:
            quote_stage.run_batch(rows("a"), max_total_cost_usd="1")
        self.assertIs(raised.exception, interrupt)
        self.assertEqual(self.statuses(interrupt), ["not_created"])


    def test_a_rejected_create_is_reported_and_not_redone_within_the_call(self):
        # The server stores the task, fails it at once and answers 503. The automatic resend then
        # finds that failed task, which looks like the failure of an earlier run.
        for kind in self.each():
            backend = Backend()
            backend.reject_new = True
            for calls in (1, 2, 3):
                error = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                         rows("a"), retry_failed=True)
                self.assertEqual(len(backend.tasks), calls, "one new task per call")
                self.assertEqual(self.statuses(error), ["failed"])
                self.assertEqual(error.task_id, f"sr_{calls}")

            backend.reject_new = False
            done = self.batch(kind, backend, rows("a"), resume=error.rows, retry_failed=True)
            self.assertEqual(done[0]["taskId"], "sr_4")

    def test_rows_from_before_a_correction_do_not_pay_for_it_twice(self):
        for kind in self.each():
            backend = Backend(bad=["A", "B"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("A", "B"))
            second = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                      rows("A2", "B"), resume=first.rows)
            self.assertEqual(self.statuses(second), ["succeeded", "failed"])
            self.assertEqual(backend.paid, ["A2"])

            done = self.batch(kind, backend, rows("A2", "B2"), resume=first.rows)
            self.assertEqual(done[0]["taskId"], second.rows[0].task_id)
            self.assertEqual(backend.paid, ["A2", "B2"])

    def test_equal_corrected_and_added_rows_each_get_their_own_task(self):
        for kind in self.each():
            backend = Backend(bad=["A", "B"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("A", "B"))
            manifest = rows("same", "same", "same")
            done = self.batch(kind, backend, manifest, resume=first.rows)
            self.assertEqual([item["taskId"] for item in done], ["sr_3", "sr_4", "sr_5"])
            self.batch(kind, backend, manifest, resume=first.rows)
            self.assertEqual(backend.paid, ["same"] * 3)

            # A row added next to one that kept its key must not share that key.
            backend = Backend(bad=["A", "B"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("A", "B"))
            second = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                      rows("same", "same", "B"), resume=first.rows[:1])
            done = self.batch(kind, backend, rows("same", "same", "B2", "same"),
                              resume=second.rows)
            self.assertEqual(len({item["taskId"] for item in done}), 4)
            self.assertEqual(backend.paid, ["same", "same", "B2", "same"])

    def test_an_unchanged_manifest_keeps_its_keys_with_partial_or_empty_rows(self):
        for kind in self.each():
            backend = Backend(bad=["B"])
            first = self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError,
                                     rows("a", "B"))
            for resume in ([], first.rows[:1]):
                self.batch_fails(kind, backend, sparkray.SparkRayTaskFailedError, rows("a", "B"),
                                 resume=resume)
            self.assertEqual(len(backend.tasks), 2)

    def test_a_blind_replay_that_meets_an_earlier_run_does_not_call_rows_uncreated(self):
        for kind in self.each():
            backend = Backend()
            self.batch(kind, backend, rows("a", "b", "c", "d"))
            backend.create_script = [None, (400, "invalid_request", "prompt is required"),
                                     LIMITED, LIMITED, LIMITED]
            error = self.batch_fails(kind, backend, sparkray.SparkRayInvalidRequestError,
                                     rows("a", "b", "c", "d"))
            # b was looked up and refused; c was refused before the lookup; d was never sent.
            self.assertEqual(self.statuses(error),
                             ["succeeded", "not_created", "unknown", "unknown"])
            with self.assertRaisesRegex(ValueError, "no clear answer"):
                self.batch(kind, backend, rows("a", "b", "C", "d"), resume=error.rows)
            resume = [row.to_dict() for row in error.rows]
            self.batch(kind, backend, rows("a", "b", "c", "d"), resume=resume)
            self.assertEqual(len(backend.tasks), 4)


class Rewriter:
    """The prompt rewrite endpoint: a key finds its finished rewrite, whatever the prompt is, and
    answers 409 when the first request failed or is still running."""

    FAILED = (503, 50302, "Prompt enhancement failed. You were not charged.", "ENHANCEMENT_FAILED")
    DECLINED = (400, 400, "This prompt could not be enhanced. You were not charged.",
                "CONTENT_REJECTED")
    OFFLINE = (503, 503, "prompt enhancement is unavailable", "ENHANCEMENT_UNAVAILABLE")
    OTHER = (409, 409, "use a new idempotency key for a different request", "IDEMPOTENCY_CONFLICT")
    LOW = (402, 40201, "insufficient balance to enhance prompt", None)

    def __init__(self, *script):
        self.script = list(script)
        self.keys: list[str] = []
        self.done: dict[str, str | None] = {}

    def __call__(self, method, url, headers, body, timeout):
        key = headers["Idempotency-Key"]
        self.keys.append(key)
        step = self.script.pop(0) if self.script else None
        if isinstance(step, tuple):
            status, code, message, reason = step
            if reason in ("ENHANCEMENT_FAILED", "CONTENT_REJECTED"):
                self.done[key] = None
            return self.answer(status, code, message, {"reason": reason} if reason else None)
        if key in self.done and self.done[key] is None:
            return self.answer(409, 409, "request does not match the saved operation",
                               {"reason": "CONFLICT"})
        replayed = key in self.done
        text = self.done.setdefault(key, json.loads(body)["prompt"].upper())
        if isinstance(step, BaseException):
            raise step
        if step == "garbled":
            return 200, {}, b"<html>"
        return self.answer(200, 200, "success", {"prompt": text, "replayed": replayed})

    @staticmethod
    def answer(status, code, message, data):
        return status, {}, json.dumps({"code": code, "msg": message, "data": data}).encode()


class RewriteErrorTests(BothClients):
    def test_a_rewrite_waits_50_seconds_unless_the_caller_chose_a_timeout(self):
        for kind in self.each():
            for options, expected in (({}, 50.0), ({"request_timeout_seconds": 30.0}, 30.0),
                                      ({"request_timeout_seconds": 90}, 90.0)):
                timeouts = []

                def backend(method, url, headers, body, timeout, timeouts=timeouts):
                    timeouts.append(timeout)
                    return Rewriter()(method, url, headers, body, timeout)

                call(kind, backend, "enhance_prompt", "sun",
                     client_options={"monotonic": lambda: 0.0, **options})
                self.assertEqual(timeouts, [expected])

    def test_a_lost_answer_hands_back_the_key_that_finds_the_rewrite(self):
        for kind in self.each():
            for step, error_class in (
                (TimeoutError("slow"), sparkray.SparkRayTimeoutError),
                (ConnectionResetError("reset"), sparkray.SparkRayConnectionError),
                ("garbled", sparkray.SparkRayApiError),
            ):
                backend = Rewriter(step)
                error = self.failing(kind, backend, "enhance_prompt", error_class, "sun")
                self.assertEqual([error.idempotency_key], backend.keys)
                self.assertTrue(error.outcome_unknown)
                self.assertIn(error.idempotency_key, str(error))
                self.assertIn("409", str(error))
                if isinstance(error, sparkray.SparkRayApiError):
                    self.assertNotIn("task may exist", error.recovery)
                again = call(kind, backend, "enhance_prompt", "sun",
                             idempotency_key=error.idempotency_key)
                self.assertEqual(again, {"prompt": "SUN", "replayed": True})

    def test_a_rewrite_that_failed_says_that_its_key_is_spent(self):
        for kind in self.each():
            for step, error_class in ((Rewriter.FAILED, sparkray.SparkRayServerError),
                                      (Rewriter.DECLINED, sparkray.SparkRayInvalidRequestError)):
                backend = Rewriter(step)
                error = self.failing(kind, backend, "enhance_prompt", error_class, "sun")
                self.assertFalse(error.outcome_unknown)
                self.assertIn("with a new one", error.recovery)
                conflict = self.failing(kind, backend, "enhance_prompt",
                                        sparkray.SparkRayConflictError, "sun",
                                        idempotency_key=error.idempotency_key)
                self.assertTrue(conflict.outcome_unknown, "a running one answers the same")
                self.assertIn("wait two minutes", conflict.recovery)

    def test_a_clear_refusal_carries_the_key_and_is_sent_once(self):
        for kind in self.each():
            for step, error_class in ((Rewriter.LOW, sparkray.SparkRayInsufficientBalanceError),
                                      (Rewriter.OTHER, sparkray.SparkRayIdempotencyConflictError),
                                      (Rewriter.OFFLINE, sparkray.SparkRayServerError)):
                backend = Rewriter(step)
                error = self.failing(kind, backend, "enhance_prompt", error_class, "sun",
                                     idempotency_key="mine")
                self.assertEqual((error.idempotency_key, backend.keys), ("mine", ["mine"]))
                self.assertFalse(error.outcome_unknown)
                self.assertNotIn("may have", str(error))


class StaleConnectionTests(unittest.TestCase):
    def test_a_silent_reconnect_counts_as_a_second_attempt(self):
        """A kept-alive connection that drops is resent inside the connection pool. The task found
        then may be the one the dropped request created."""
        backend = Backend()
        backend.reject_new = True
        drops = [True]

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def handle_request(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                status, headers, data = backend("", self.path, self.headers, body, 0)
                if status == 503 and drops:
                    drops.clear()
                    self.close_connection = True
                    return  # the task is stored, the connection closes without an answer
                self.send_response(status)
                for name, value in {**headers, "Content-Length": str(len(data))}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = handle_request

        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            server.daemon_threads = True
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with (
                    unittest.mock.patch.dict("os.environ", {"NO_PROXY": "127.0.0.1"}),
                    SparkRayClient(KEY, base_url=f"http://127.0.0.1:{server.server_port}",
                                   sleep=lambda _: None) as client,
                    self.assertRaises(sparkray.SparkRayTaskFailedError),
                ):
                    client.run_batch(rows("a"), max_total_cost_usd="1", retry_failed=True)
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(drops, [])
        self.assertEqual(len(backend.tasks), 1)


class AsyncBatchCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_wait_for_keeps_the_details_on_the_cause(self):
        backend = Backend()
        backend.running.add("sr_1")
        async def within(job):
            async with asyncio.timeout(0.3):
                await job

        async with AsyncSparkRayClient(KEY, transport=backend) as client:
            for limited, start in (
                (lambda job: asyncio.wait_for(job, 0.3),
                 lambda: client.run(model=MODEL, input_data={"prompt": "a"}, max_cost_usd="1")),
                (within,
                 lambda: client.run(model=MODEL, input_data={"prompt": "a"}, max_cost_usd="1")),
                (lambda job: asyncio.wait_for(job, 0.3),
                 lambda: client.run_batch(rows("a"), max_total_cost_usd="1")),
            ):
                backend.running.add(f"sr_{len(backend.tasks) + 1}")
                with self.assertRaises(TimeoutError) as raised:
                    await limited(start())
                cause = raised.exception.__cause__
                self.assertIsInstance(cause, asyncio.CancelledError)
                self.assertEqual(cause.task_id, f"sr_{len(backend.tasks)}")
                self.assertFalse(hasattr(raised.exception, "task_id"))
            self.assertEqual(cause.rows[0].status, "accepted")

    async def test_a_cancelled_batch_can_be_continued(self):
        backend = Backend()
        backend.running.add("sr_2")
        polled = asyncio.Event()
        loop = asyncio.get_running_loop()

        def on_poll(task_id):
            if task_id == "sr_2":
                loop.call_soon_threadsafe(polled.set)

        backend.on_poll = on_poll
        async with AsyncSparkRayClient(KEY, transport=backend) as client:
            running = asyncio.create_task(
                client.run_batch(rows("a", "b", "c"), max_total_cost_usd="1", concurrency=1))
            await polled.wait()
            running.cancel()
            with self.assertRaises(asyncio.CancelledError) as raised:
                await running
            self.assertTrue(running.cancelled())
            error = raised.exception
            self.assertEqual([row.status for row in error.rows],
                             ["succeeded", "accepted", "not_created"])
            self.assertEqual(error.results[0]["taskId"], "sr_1")
            backend.running.clear()
            done = await client.run_batch(rows("a", "b", "c"), max_total_cost_usd="1",
                                          resume=error.rows)
        self.assertEqual([item["taskId"] for item in done], ["sr_1", "sr_2", "sr_3"])
        self.assertEqual(len(backend.tasks), 3)


if __name__ == "__main__":
    unittest.main()
