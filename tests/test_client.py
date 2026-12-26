"""SparkRayClient against the wire contract: paths, bodies, retries, waiting, uploads, account.

Every request goes to a scripted transport; nothing reaches the network.
"""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
import unittest
import urllib.parse

# Load straight from the source tree rather than depending on an installed package - the tests
# must run before `pip install -e .`.
MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_client_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
client_module = importlib.util.module_from_spec(SPEC)
# Registered before execution: dataclasses look the module up by name.
sys.modules[SPEC.name] = client_module
SPEC.loader.exec_module(client_module)

API = "https://api.sparkray.ai"
KEY = "sk-sr-test_0000"


def bare(data: object, status: int = 200, headers: dict[str, str] | None = None):
    """A /v1 response: a bare JSON object."""
    return status, headers or {}, json.dumps(data).encode()


def envelope(data: object, status: int = 200, headers: dict[str, str] | None = None):
    """A /api/v1 success envelope."""
    body = {"code": 200, "msg": "success", "data": data, "request_id": "req_env"}
    return status, headers or {}, json.dumps(body).encode()


def failure(code: int, status: int, msg: str = "refused", **extra: object):
    body: dict[str, object] = {"code": code, "msg": msg, "request_id": "req_fail"}
    body.update(extra)
    return status, {}, json.dumps(body).encode()


def unified_error(status: int, code: str, message: str, error_type: str = "api_error"):
    body = {"error": {"message": message, "type": error_type, "code": code, "param": None}}
    return status, {"X-SparkRay-Request-Id": "req_unified"}, json.dumps(body).encode()


def record(task_id: str = "sr_1", state: str = "running", **extra: object) -> dict[str, object]:
    task: dict[str, object] = {
        "taskId": task_id,
        "model": "publisher/model/text-to-image",
        "state": state,
        "cost": "0.050000000",
        "settled": state in {"succeeded", "failed", "expired", "canceled"},
        "createdAt": "2026-12-12T10:00:00Z",
        "deadlineAt": "2026-12-12T10:20:00Z",
        "contentState": "present",
        "retention": {
            "outputsExpireAt": "2026-12-19T10:00:00Z",
            "promptsExpireAt": "2026-12-19T10:00:00Z",
            "source": "platform",
        },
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


def make_client(transport, **kwargs):
    kwargs.setdefault("sleep", lambda seconds: None)
    kwargs.setdefault("random_value", lambda: 0.5)
    return client_module.SparkRayClient(KEY, transport=transport, **kwargs)


def query_of(url: str) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlparse(url).query)


class FixedContractTests(unittest.TestCase):
    def test_fixed_contract(self):
        self.assertEqual(client_module.API_BASE_URL, "https://api.sparkray.ai")
        self.assertEqual(client_module.REQUEST_TIMEOUT_SECONDS, 30.0)
        # deadlineAt is createdAt + 20 minutes; the wait adds a 60 s grace period.
        self.assertEqual(client_module.WAIT_TIMEOUT_SECONDS, 20 * 60 + 60)
        self.assertEqual(
            client_module.TERMINAL_STATES,
            frozenset({"succeeded", "failed", "canceled", "expired"}),
        )
        self.assertEqual(client_module.ACTIVE_STATES, frozenset({"queued", "running"}))
        self.assertEqual(client_module.DEFAULT_MAX_RETRIES, 2)
        self.assertEqual(
            client_module.KEY_CAPABILITIES,
            frozenset({
                "run_models", "read_tasks", "read_usage", "read_balance", "read_assets",
                "manage_assets", "purge_tasks",
            }),
        )

    def test_the_api_key_comes_from_the_argument_or_the_environment(self):
        with self.assertRaises(ValueError):
            client_module.SparkRayClient("", transport=QueueTransport([]))
        with self.assertRaises(ValueError):
            client_module.SparkRayClient("sk-sr-x\nInjected: 1", transport=QueueTransport([]))
        with self.assertRaises(ValueError):
            client_module.SparkRayClient(KEY, max_retries=-1)

    def test_older_base_urls_are_reduced_to_the_origin(self):
        for given in (
            "https://api.sparkray.ai",
            "https://api.sparkray.ai/",
            "https://api.sparkray.ai/api/v1",
            "https://api.sparkray.ai/v1/",
        ):
            with self.subTest(base_url=given):
                client = client_module.SparkRayClient(KEY, base_url=given)
                self.assertEqual(client.base_url, API)


class ModelTests(unittest.TestCase):
    def test_model_ids_are_the_free_connectivity_check(self):
        transport = QueueTransport([
            bare({"object": "list", "data": [{"id": "a/b/c", "object": "model",
                                              "created": 1, "owned_by": "sparkray"}]}),
        ])
        listing = make_client(transport, max_retries=0).list_model_ids()
        self.assertEqual(listing["data"][0]["id"], "a/b/c")
        method, url, headers, body, _ = transport.calls[0]
        self.assertEqual((method, url, body), ("GET", f"{API}/v1/models", None))
        self.assertEqual(headers["Authorization"], f"Bearer {KEY}")

    def test_catalog_query_and_model_id_as_path_segments(self):
        transport = QueueTransport([
            envelope({"total": 0, "items": []}),
            envelope({"model": "publisher/model/task"}),
        ])
        client = make_client(transport, max_retries=0)
        client.list_models(modality="video", include_schema=True)
        client.get_model("publisher/model/task")
        self.assertEqual(
            transport.calls[0][1], f"{API}/api/v1/models?modality=video&includeSchema=1"
        )
        # The model ID contains "/" and travels as path segments, not as one encoded segment.
        self.assertEqual(transport.calls[1][1], f"{API}/api/v1/models/publisher/model/task")
        self.assertGreater(transport.calls[0][4], 29.9)
        self.assertLessEqual(transport.calls[0][4], 30.0)


class CreateTaskTests(unittest.TestCase):
    def accepted(self, task_id="sr_1"):
        return bare({
            "taskId": task_id, "id": task_id, "model": "publisher/model/text-to-image",
            "state": "queued", "estimatedCost": "0.050000000",
            "createdAt": "2026-12-12T10:00:00Z",
        }, 202, {"X-SparkRay-Task-Id": task_id})

    def test_create_posts_to_the_unified_endpoint_with_a_caller_key(self):
        transport = QueueTransport([self.accepted()])
        created = make_client(transport, max_retries=0).create_task(
            model="publisher/model/text-to-image",
            input_data={"prompt": "a lighthouse"},
            idempotency_key="logical-request-1",
        )
        method, url, headers, body, _ = transport.calls[0]
        self.assertEqual((method, url), ("POST", f"{API}/v1/tasks"))
        self.assertEqual(headers["Idempotency-Key"], "logical-request-1")
        self.assertEqual(headers["Content-Type"], "application/json")
        self.assertEqual(
            json.loads(body),
            {"model": "publisher/model/text-to-image", "input": {"prompt": "a lighthouse"}},
        )
        # taskId is top-level in the 202 body; estimatedCost is the reservation.
        self.assertEqual(created["taskId"], "sr_1")
        self.assertEqual(created["estimatedCost"], "0.050000000")

    def test_a_generated_key_is_a_fresh_uuid4_per_logical_create(self):
        transport = QueueTransport([self.accepted("sr_1"), self.accepted("sr_2")])
        client = make_client(transport, max_retries=0)
        client.create_task(model="m/x/y")
        client.create_task(model="m/x/y")
        first, second = (call[2]["Idempotency-Key"] for call in transport.calls)
        self.assertRegex(first, r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-")
        self.assertNotEqual(first, second)

    def test_network_retries_of_one_create_reuse_the_same_key(self):
        transport = QueueTransport([
            ConnectionResetError("reset"),
            unified_error(503, "task_creation_failed",
                          "this model is temporarily unavailable; please retry shortly"),
            self.accepted(),
        ])
        delays = []
        client = make_client(transport, sleep=delays.append)
        created = client.create_task(model="m/x/y", input_data={"prompt": "p"})
        keys = {call[2]["Idempotency-Key"] for call in transport.calls}
        self.assertEqual(len(transport.calls), 3)
        # One key for every attempt: the server returns the original task instead of a second one.
        self.assertEqual(len(keys), 1)
        self.assertEqual(created["taskId"], "sr_1")
        # Exponential backoff, base 0.5 s, jitter factor 1.0 with random_value 0.5.
        self.assertEqual(delays, [0.5, 1.0])

    def test_expected_cost_and_webhook_go_into_the_body(self):
        transport = QueueTransport([self.accepted(), self.accepted()])
        client = make_client(transport, max_retries=0)
        client.create_task(
            model="m/x/y", expected_cost="0.050000000", webhook_url="https://hooks.example/sr"
        )
        client.create_task(model="m/x/y", callback_url="https://hooks.example/old-name")
        self.assertEqual(
            json.loads(transport.calls[0][3]),
            {"model": "m/x/y", "input": {}, "expectedCost": "0.050000000",
             "webhookUrl": "https://hooks.example/sr"},
        )
        # The older callback name is sent under the canonical field.
        self.assertEqual(
            json.loads(transport.calls[1][3])["webhookUrl"], "https://hooks.example/old-name"
        )

    def test_malformed_create_arguments_send_nothing(self):
        transport = QueueTransport([])
        client = make_client(transport)
        cases = [
            {"model": ""},
            {"model": "m", "expected_cost": "0"},
            {"model": "m", "expected_cost": "-1"},
            {"model": "m", "expected_cost": "abc"},
            {"model": "m", "expected_cost": 0.05},
            {"model": "m", "idempotency_key": "  "},
            {"model": "m", "idempotency_key": "k" * 256},
            {"model": "m", "webhook_url": "https://a.example", "callback_url": "https://b.example"},
        ]
        for arguments in cases:
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                client.create_task(**arguments)
        self.assertEqual(transport.calls, [])


class TaskReadTests(unittest.TestCase):
    def test_get_task_reads_the_bare_record(self):
        transport = QueueTransport([bare(record("sr_1", "succeeded"))])
        task = make_client(transport, max_retries=0).get_task("sr_1")
        self.assertEqual(transport.calls[0][:2], ("GET", f"{API}/v1/tasks/sr_1"))
        self.assertEqual(task["state"], "succeeded")
        self.assertTrue(task["settled"])

    def test_task_ids_are_path_encoded_and_blank_ids_send_nothing(self):
        transport = QueueTransport([bare(record("sr_a/b"))])
        client = make_client(transport, max_retries=0)
        client.get_task("sr_a/b")
        self.assertEqual(transport.calls[0][1], f"{API}/v1/tasks/sr_a%2Fb")
        for bad in ("", "  ", None, "sr_1\nX: y"):
            with self.subTest(task_id=bad), self.assertRaises(ValueError):
                client.get_task(bad)
        self.assertEqual(len(transport.calls), 1)

    def test_list_reads_one_page_and_sends_every_filter(self):
        page = {"object": "list", "data": [record("sr_2"), record("sr_1")],
                "has_more": True, "next_cursor": "c2"}
        transport = QueueTransport([bare(page), bare({**page, "has_more": False,
                                                      "next_cursor": ""})])
        client = make_client(transport, max_retries=0)
        listed = client.list_tasks(
            from_date="2026-12-01", to_date="2026-12-08", state=["succeeded", "failed"],
            model="m/x/y", limit=2,
        )
        client.list_tasks()
        self.assertEqual([task["taskId"] for task in listed["data"]], ["sr_2", "sr_1"])
        self.assertTrue(listed["has_more"])
        self.assertEqual(urllib.parse.urlparse(transport.calls[0][1]).path, "/v1/tasks")
        self.assertEqual(
            query_of(transport.calls[0][1]),
            {"from": ["2026-12-01"], "to": ["2026-12-08"], "state": ["succeeded,failed"],
             "model": ["m/x/y"], "limit": ["2"]},
        )
        # No filters means no query string at all.
        self.assertEqual(transport.calls[1][1], f"{API}/v1/tasks")

    def test_iter_tasks_follows_next_cursor_and_repeats_every_filter(self):
        transport = QueueTransport([
            bare({"object": "list", "data": [record("t1")], "has_more": True,
                  "next_cursor": "cursor-2"}),
            bare({"object": "list", "data": [record("t2")], "has_more": False,
                  "next_cursor": ""}),
        ])
        client = make_client(transport, max_retries=0)
        ids = [
            task["taskId"]
            for task in client.iter_tasks(
                from_date="2026-09-01", to_date="2026-09-08", state="succeeded", limit=1
            )
        ]
        self.assertEqual(ids, ["t1", "t2"])
        first, second = query_of(transport.calls[0][1]), query_of(transport.calls[1][1])
        self.assertNotIn("cursor", first)
        self.assertEqual(second["cursor"], ["cursor-2"])
        # Filters must be repeated verbatim on every page: change one and the cursor no longer
        # points into the same result set.
        for field in ("from", "to", "state", "limit"):
            self.assertEqual(second[field], first[field])
        # Stop when has_more is false; next_cursor is "" on the last page.
        self.assertEqual(len(transport.calls), 2)

    def test_iter_tasks_is_lazy_and_refuses_a_repeating_cursor(self):
        transport = QueueTransport([
            bare({"object": "list", "data": [record("t1")], "has_more": True,
                  "next_cursor": "same"}),
            bare({"object": "list", "data": [record("t2")], "has_more": True,
                  "next_cursor": "same"}),
        ])
        iterator = make_client(transport, max_retries=0).iter_tasks()
        self.assertEqual(transport.calls, [], "nothing is fetched until iteration starts")
        seen = []
        with self.assertRaisesRegex(client_module.SparkRayApiError, "already returned"):
            for task in iterator:
                seen.append(task["taskId"])
        self.assertEqual(seen, ["t1", "t2"])

    def test_an_invalid_filter_answers_in_the_envelope_dialect(self):
        transport = QueueTransport([
            failure(400, 400, "invalid filter", data={"reason": "INVALID_FILTER"}),
        ])
        with self.assertRaises(client_module.SparkRayInvalidRequestError) as raised:
            make_client(transport, max_retries=3).list_tasks(from_date="yesterday")
        self.assertEqual(raised.exception.reason, "INVALID_FILTER")
        self.assertEqual(raised.exception.request_id, "req_fail")
        self.assertEqual(len(transport.calls), 1, "a 400 is never retried")

    def test_list_tasks_does_not_cap_the_limit_locally(self):
        transport = QueueTransport([
            bare({"object": "list", "data": [], "has_more": False, "next_cursor": ""}),
        ])
        client = make_client(transport, max_retries=0)
        # The server caps the page size; a hard local ceiling would refuse a value it accepts.
        client.list_tasks(limit=500)
        self.assertIn("limit=500", transport.calls[-1][1])
        for bad in (0, -1, True, 2.0):
            with self.subTest(limit=bad), self.assertRaises(ValueError):
                client.list_tasks(limit=bad)

    def test_an_empty_filter_is_refused_by_name(self):
        transport = QueueTransport([])
        client = make_client(transport, max_retries=0)
        for field in ("state", "model", "cursor", "q", "task_id", "from_date", "to_date"):
            with self.subTest(field=field):
                with self.assertRaises(ValueError) as caught:
                    client.list_tasks(**{field: ""})
                self.assertIn(field, str(caught.exception))
        with self.assertRaises(ValueError):
            client.list_tasks(state=[])
        # The iterator checks its arguments when it is created, not on the first next().
        with self.assertRaises(ValueError):
            client.iter_tasks(model="")
        self.assertEqual(transport.calls, [], "a rejected call must not reach the wire")


class RetryAndPurgeTests(unittest.TestCase):
    def test_retry_creates_a_new_task_with_an_idempotency_key(self):
        transport = QueueTransport([
            envelope({"taskId": "sr_new", "sourceTaskId": "sr_old", "state": "queued",
                      "estimatedCost": "0.1"}),
        ])
        retried = make_client(transport, max_retries=0).retry_task(
            "sr_old", "retry-logical-1", expected_cost="0.1"
        )
        self.assertEqual(retried["sourceTaskId"], "sr_old")
        self.assertEqual(retried["taskId"], "sr_new")
        self.assertEqual(transport.calls[0][1], f"{API}/api/v1/jobs/retry")
        self.assertEqual(transport.calls[0][2]["Idempotency-Key"], "retry-logical-1")
        self.assertEqual(
            json.loads(transport.calls[0][3]), {"taskId": "sr_old", "expectedCost": "0.1"}
        )

    def test_retry_refusals_are_typed_and_not_retried(self):
        transport = QueueTransport([
            failure(409, 409, "retry unavailable", data={"reason": "RETRY_UNAVAILABLE"}),
        ])
        with self.assertRaises(client_module.SparkRayConflictError) as raised:
            make_client(transport, max_retries=3).retry_task("sr_old")
        self.assertEqual(raised.exception.reason, "RETRY_UNAVAILABLE")
        self.assertEqual(len(transport.calls), 1)
        # The retry endpoint takes at most 200 characters of key.
        with self.assertRaises(ValueError):
            make_client(QueueTransport([])).retry_task("sr_old", "k" * 201)
        with self.assertRaises(ValueError):
            make_client(QueueTransport([])).retry_task("sr_old", expected_cost="0")

    def test_purge_deletes_the_content_and_sends_no_idempotency_key(self):
        purged_body = {
            "taskId": "sr_1", "contentState": "purged", "contentRemovedBy": "user",
            "purgedAt": "2026-12-12T11:00:00Z", "billingRetained": True,
            "mediaDeletionPending": False,
        }
        transport = QueueTransport([bare(purged_body)])
        purged = make_client(transport, max_retries=0).purge_task("sr_1")
        self.assertEqual(transport.calls[0][:2], ("DELETE", f"{API}/v1/tasks/sr_1/content"))
        self.assertNotIn("Idempotency-Key", transport.calls[0][2])
        self.assertIsNone(transport.calls[0][3])
        # What is destroyed is content, not accounting.
        self.assertTrue(purged["billingRetained"])

    def test_purge_is_retried_like_a_read_but_a_409_is_not(self):
        transport = QueueTransport([
            unified_error(503, "purge_failed", "temporarily unavailable",
                          "invalid_request_error"),
            bare({"taskId": "sr_1", "contentState": "purged"}),
        ])
        make_client(transport).purge_task("sr_1")
        self.assertEqual(len(transport.calls), 2)

        conflict = QueueTransport([
            unified_error(409, "purge_failed", "task is still running", "invalid_request_error"),
        ])
        with self.assertRaises(client_module.SparkRayConflictError):
            make_client(conflict).purge_task("sr_1")
        self.assertEqual(len(conflict.calls), 1)

    def test_there_is_no_cancel(self):
        for client_class in (client_module.SparkRayClient, client_module.AsyncSparkRayClient):
            self.assertFalse(hasattr(client_class, "cancel_task"))
            self.assertFalse(hasattr(client_class, "cancel"))


class WaitTests(unittest.TestCase):
    def test_wait_returns_all_terminal_states(self):
        for terminal in sorted(client_module.TERMINAL_STATES):
            with self.subTest(terminal=terminal):
                clock = [0.0]
                delays = []
                transport = QueueTransport([
                    bare(record("sr_1", "queued")),
                    bare(record("sr_1", "running")),
                    bare(record("sr_1", terminal)),
                ])

                # Default arguments bind the loop variables at definition time.
                def sleep(seconds, _delays=delays, _clock=clock):
                    _delays.append(seconds)
                    _clock[0] += seconds

                client = make_client(
                    transport, sleep=sleep, monotonic=lambda _clock=clock: _clock[0]
                )
                task = client.wait_for_terminal("sr_1", timeout_seconds=60.0)
                self.assertEqual(task["state"], terminal)
                # Starts at 2 s and backs off towards 5 s.
                self.assertEqual(delays, [2.0, 3.0])

    def test_polling_backs_off_progressively_to_twenty_seconds(self):
        clock = [0.0]
        delays = []
        transport = QueueTransport([bare(record("sr_1", "running"))] * 8
                                   + [bare(record("sr_1", "succeeded"))])

        def sleep(seconds):
            delays.append(seconds)
            clock[0] += seconds

        make_client(transport, sleep=sleep, monotonic=lambda: clock[0]).wait_for_terminal(
            "sr_1", timeout_seconds=600.0
        )
        # First 15 s stays snappy (2 -> 3 -> 4.5), then backs off progressively to 20 s.
        self.assertEqual(delays, [2.0, 3.0, 4.5, 6.75, 10.125, 15.1875, 20.0, 20.0])

    def test_failed_tasks_are_returned_or_raised_with_their_details(self):
        failed = record("sr_1", "failed", errorCode="content_rejected",
                        errorMessage="the input was rejected")
        returned = make_client(QueueTransport([bare(failed)])).wait_for_terminal("sr_1")
        self.assertEqual(returned["state"], "failed")

        with self.assertRaises(client_module.SparkRayTaskFailedError) as raised:
            make_client(QueueTransport([bare(failed)])).wait_for_terminal(
                "sr_1", raise_on_failure=True
            )
        error = raised.exception
        self.assertEqual(error.task_id, "sr_1")
        self.assertEqual(error.state, "failed")
        self.assertEqual(error.error_code, "content_rejected")
        self.assertEqual(error.error_message, "the input was rejected")
        self.assertTrue(error.settled)
        self.assertEqual(error.cost, "0.050000000")

    def test_review_pending_is_not_a_failure_and_polling_continues(self):
        pending = record("sr_1", "queued", errorCode="review_pending")
        self.assertTrue(client_module.is_review_pending(pending))
        self.assertFalse(client_module.is_review_pending(record("sr_1", "failed",
                                                                errorCode="review_pending")))
        self.assertTrue(client_module.is_review_pending({"pendingVerification": True}))
        transport = QueueTransport([bare(pending), bare(pending),
                                    bare(record("sr_1", "succeeded"))])
        task = make_client(transport).wait_for_terminal("sr_1", timeout_seconds=60.0)
        self.assertEqual(task["state"], "succeeded")
        # Only polls: the task exists, so nothing is ever resubmitted.
        self.assertEqual({call[0] for call in transport.calls}, {"GET"})

    def test_transient_poll_errors_are_retried_inside_the_wait(self):
        transport = QueueTransport([
            unified_error(503, "unavailable", "task history temporarily unavailable"),
            ConnectionResetError("reset"),
            bare(record("sr_1", "succeeded")),
        ])
        task = make_client(transport, max_retries=0).wait_for_terminal(
            "sr_1", timeout_seconds=60.0
        )
        self.assertEqual(task["state"], "succeeded")
        self.assertEqual(len(transport.calls), 3)

    def test_a_404_ends_the_wait_immediately(self):
        transport = QueueTransport([unified_error(404, "not_found", "task not found",
                                                  "invalid_request_error")])
        with self.assertRaises(client_module.SparkRayNotFoundError):
            make_client(transport).wait_for_terminal("sr_other_key")
        self.assertEqual(len(transport.calls), 1)

    def test_an_unknown_state_is_not_waited_out(self):
        transport = QueueTransport([bare(record("sr_1", "paused"))])
        with self.assertRaisesRegex(client_module.SparkRayApiError, "unknown task state"):
            make_client(transport).wait_for_terminal("sr_1")

    def test_wait_keeps_polling_while_assets_are_pending(self):
        transport = QueueTransport([
            bare(record("sr_1", "succeeded",
                        output={"assets": [{"key": "outputs/0", "pending": True}]})),
            bare(record("sr_1", "succeeded",
                        output={"assets": [{"key": "outputs/0",
                                            "url": "https://cdn.example/x"}]})),
        ])
        task = make_client(transport, max_retries=0).wait_for_terminal(
            "sr_1", timeout_seconds=60.0
        )
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(client_module.output_assets(task)[0]["url"], "https://cdn.example/x")

    def test_wait_returns_when_a_pending_asset_is_unavailable(self):
        transport = QueueTransport([
            bare(record("sr_1", "succeeded", output={"assets": [
                {"key": "o", "pending": True, "unavailable": True}]})),
        ])
        task = make_client(transport, max_retries=0).wait_for_terminal(
            "sr_1", timeout_seconds=60.0
        )
        self.assertEqual(task["state"], "succeeded")
        self.assertEqual(len(transport.calls), 1)

    def test_a_timeout_carries_the_task_id_and_the_last_record(self):
        clock = [0.0]
        transport = QueueTransport([bare(record("sr_1", "running"))] * 10)
        client = make_client(
            transport, monotonic=lambda: clock[0],
            sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds),
        )
        with self.assertRaises(client_module.SparkRayWaitTimeoutError) as raised:
            client.wait_for_terminal("sr_1", timeout_seconds=5.0)
        error = raised.exception
        self.assertIsInstance(error, client_module.SparkRayTimeoutError)
        self.assertEqual(error.task_id, "sr_1")
        self.assertEqual(error.task["state"], "running")
        self.assertIn("do not resubmit", str(error))

    def test_the_default_deadline_follows_deadline_at_plus_grace(self):
        # wall clock 10:00:00 at the first poll; deadlineAt 10:01:00 -> budget 60 + 60 s grace.
        wall = 1_797_069_600.0  # 2026-12-12T10:00:00Z
        clock = [0.0]
        task = record("sr_1", "running", createdAt="2026-12-12T09:41:00Z",
                      deadlineAt="2026-12-12T10:01:00Z")
        transport = QueueTransport([bare(task)] * 100)
        client = make_client(
            transport, monotonic=lambda: clock[0], wall_time=lambda: wall + clock[0],
            sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds),
        )
        with self.assertRaises(client_module.SparkRayWaitTimeoutError):
            client.wait_for_terminal("sr_1")
        self.assertGreater(clock[0], 115.0)
        self.assertLess(clock[0], 125.0)

    def test_exhausted_budget_still_names_the_task(self):
        clock = [0.0]

        def transport(method, url, headers, body, timeout):
            # A request issued with a tiny timeout times out, as it would in production.
            if timeout < 1.0:
                raise TimeoutError("socket timed out")
            clock[0] += 4.0
            return bare(record("tsk_slow", "running"))

        client = client_module.SparkRayClient(
            KEY, transport=transport, monotonic=lambda: clock[0], sleep=lambda _: None
        )
        with self.assertRaises(client_module.SparkRayTimeoutError) as caught:
            client.wait_for_terminal("tsk_slow", timeout_seconds=8.5)
        self.assertEqual(caught.exception.task_id, "tsk_slow")
        self.assertIn("tsk_slow", str(caught.exception))

    def test_a_polling_request_that_times_out_does_not_end_the_wait(self):
        clock = [0.0]
        calls = []

        def transport(method, url, headers, body, timeout):
            calls.append(timeout)
            clock[0] += timeout  # the request really does stall for the timeout it was given
            raise TimeoutError("timed out")

        client = client_module.SparkRayClient(
            KEY, transport=transport, monotonic=lambda: clock[0],
            sleep=lambda s: clock.__setitem__(0, clock[0] + s),
        )
        with self.assertRaises(client_module.SparkRayTimeoutError) as caught:
            client.wait_for_terminal("tsk_flaky", timeout_seconds=600.0)
        self.assertGreater(len(calls), 1, "one polling timeout ended the whole wait")
        self.assertEqual(caught.exception.task_id, "tsk_flaky")


class RetryPolicyTests(unittest.TestCase):
    def test_reads_retry_network_errors_429_and_5xx_then_surface_the_error(self):
        for item in (
            ConnectionResetError("reset"),
            TimeoutError("timed out"),
            unified_error(429, "rate_limit_exceeded", "slow down", "rate_limit_error"),
            unified_error(500, "upstream_error", "boom"),
            unified_error(502, "upstream_error", "boom"),
            unified_error(503, "unavailable", "boom"),
            (504, {}, b""),
        ):
            with self.subTest(item=repr(item)[:60]):
                transport = QueueTransport([item, item, item])
                with self.assertRaises(client_module.SparkRayError):
                    make_client(transport).get_task("sr_1")
                # The default budget: one attempt plus two retries.
                self.assertEqual(len(transport.calls), 3)

    def test_other_4xx_are_never_retried(self):
        for status, code in ((400, "invalid_request"), (401, "invalid_api_key"),
                             (402, "spend_cap_exceeded"), (403, "forbidden"),
                             (404, "not_found"), (409, "task_creation_failed")):
            with self.subTest(status=status):
                transport = QueueTransport([unified_error(status, code, "no")] * 3)
                with self.assertRaises(client_module.SparkRayApiError) as raised:
                    make_client(transport).get_task("sr_1")
                self.assertEqual(raised.exception.status, status)
                self.assertEqual(len(transport.calls), 1)

    def test_too_many_active_tasks_is_surfaced_immediately(self):
        for item in (
            unified_error(429, "task_creation_failed",
                          "too many active tasks, wait for a running task to finish"),
            failure(42901, 429, "too many active tasks"),
        ):
            with self.subTest(item=item[2][:40]):
                transport = QueueTransport([item, item])
                with self.assertRaises(client_module.SparkRayConcurrencyLimitError):
                    make_client(transport).create_task(model="m/x/y")
                self.assertEqual(len(transport.calls), 1)

    def test_retry_after_is_honoured_and_a_long_one_is_handed_back(self):
        delays = []
        transport = QueueTransport([
            (429, {"retry-after": "3"}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            bare(record()),
        ])
        make_client(transport, sleep=delays.append).get_task("sr_1")
        # Retry-After is honoured with positive jitter (+0..20%): 3.0 -> 3.3 at random_value=0.5.
        self.assertEqual(len(delays), 1)
        self.assertGreaterEqual(delays[0], 3.0)
        self.assertLessEqual(delays[0], 3.6)
        self.assertAlmostEqual(delays[0], 3.3)

        long_wait = QueueTransport([
            (429, {"Retry-After": "120"}, b'{"error":{"code":"rate_limit_exceeded"}}'),
            bare(record()),
        ])
        slept = []
        with self.assertRaises(client_module.SparkRayRateLimitError) as raised:
            make_client(long_wait, sleep=slept.append).get_task("sr_1")
        # Over the 60 s ceiling: surfaced rather than slept through.
        self.assertEqual(raised.exception.retry_after_seconds, 120.0)
        self.assertEqual(slept, [])
        self.assertEqual(len(long_wait.calls), 1)

    def test_backoff_is_exponential_with_a_cap(self):
        client = make_client(QueueTransport([]))
        self.assertEqual([client._retry_delay(n) for n in range(6)],
                         [0.5, 1.0, 2.0, 4.0, 8.0, 8.0])
        # Jitter stays within +-20 %.
        low = make_client(QueueTransport([]), random_value=lambda: 0.0)._retry_delay(2)
        high = make_client(QueueTransport([]), random_value=lambda: 1.0)._retry_delay(2)
        self.assertAlmostEqual(low, 1.6)
        self.assertAlmostEqual(high, 2.4)

    def test_request_timeout_raises_a_timeout_error(self):
        client = make_client(QueueTransport([TimeoutError("timed out")]), max_retries=0)
        with self.assertRaises(client_module.SparkRayTimeoutError):
            client.list_models()

    def test_a_success_that_is_not_json_is_an_error(self):
        transport = QueueTransport([(200, {"X-Request-Id": "req_x"}, b"<html>")])
        with self.assertRaises(client_module.SparkRayApiError) as raised:
            make_client(transport).get_task("sr_1")
        self.assertEqual(raised.exception.request_id, "req_x")


UPLOAD_TICKET = {
    "fileId": "fil_01k3m8x9q2z4v7n5p6r8s0t1w3",
    "key": "tmp/fil_01k3m8x9q2z4v7n5p6r8s0t1w3",
    "uploadUrl": "https://storage.example/sparkray-inputs/tmp/obj?X-Amz-Signature=deadbeef",
    "method": "PUT",
    "headers": {"Content-Type": "image/png", "Content-Length": "4"},
    "expiresAt": "2026-12-12T10:32:11Z",
    "maxBytes": 10485760,
}
COMMITTED_FILE = {
    "fileId": "fil_01k3m8x9q2z4v7n5p6r8s0t1w3",
    "status": "ready",
    "bytes": 4,
    "contentType": "image/png",
    "sha256": "a" * 64,
    "uri": "sparkray://f/fil_01k3m8x9q2z4v7n5p6r8s0t1w3",
    "expiresAt": "2026-12-13T10:12:11Z",
}
PNG_BYTES = b"\x89PNG"


class UploadTests(unittest.TestCase):
    def test_upload_runs_three_steps_and_forwards_ticket_headers_verbatim(self):
        transport = QueueTransport([
            envelope(UPLOAD_TICKET),
            (200, {"ETag": '"abc"'}, b""),
            envelope(COMMITTED_FILE),
        ])
        committed = make_client(transport, max_retries=0).upload_bytes(
            PNG_BYTES, content_type="image/png"
        )
        self.assertEqual([call[0] for call in transport.calls], ["POST", "PUT", "POST"])
        self.assertEqual(transport.calls[0][1], f"{API}/api/v1/common/upload-url")
        self.assertEqual(transport.calls[1][1], UPLOAD_TICKET["uploadUrl"])
        self.assertEqual(
            transport.calls[2][1],
            f"{API}/api/v1/files/fil_01k3m8x9q2z4v7n5p6r8s0t1w3/commit",
        )
        # The declared byte count equals the real one: commit checks it.
        self.assertEqual(json.loads(transport.calls[0][3]), {"contentType": "image/png",
                                                             "bytes": 4})
        # Equality, not containment: the ticket headers are signed.
        self.assertEqual(transport.calls[1][2], UPLOAD_TICKET["headers"])
        # A signed URL carries its own credentials; the API key must not go to storage.
        self.assertNotIn("Authorization", transport.calls[1][2])
        self.assertEqual(transport.calls[1][3], PNG_BYTES)
        self.assertEqual(transport.calls[1][4], client_module.UPLOAD_TIMEOUT_SECONDS)
        self.assertLessEqual(transport.calls[2][4], client_module.REQUEST_TIMEOUT_SECONDS)
        self.assertEqual(transport.calls[2][2]["Authorization"], f"Bearer {KEY}")
        self.assertEqual(committed["uri"], "sparkray://f/fil_01k3m8x9q2z4v7n5p6r8s0t1w3")

    def test_any_content_type_is_passed_through_and_bad_sizes_send_nothing(self):
        transport = QueueTransport([envelope(UPLOAD_TICKET)])
        client = make_client(transport, max_retries=0)
        # The server does not restrict the type at the ticket; the model decides later.
        client.create_upload_url(content_type="application/x-custom", byte_count=4)
        self.assertEqual(json.loads(transport.calls[0][3])["contentType"],
                         "application/x-custom")
        for arguments in ({"content_type": "", "byte_count": 4},
                          {"content_type": "image/png", "byte_count": 0},
                          {"content_type": "image/png", "byte_count": True}):
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                client.create_upload_url(**arguments)
        self.assertEqual(len(transport.calls), 1)

    def test_upload_ticket_is_not_retried(self):
        transport = QueueTransport([failure(503, 503, "busy"), envelope(UPLOAD_TICKET)])
        with self.assertRaises(client_module.SparkRayApiError):
            make_client(transport, max_retries=3).create_upload_url(
                content_type="image/png", byte_count=4
            )
        self.assertEqual(len(transport.calls), 1)

    def test_ticket_max_bytes_is_the_authoritative_ceiling(self):
        ticket = {**UPLOAD_TICKET, "maxBytes": 2}
        transport = QueueTransport([envelope(ticket)])
        with self.assertRaises(client_module.SparkRayUploadError):
            make_client(transport, max_retries=0).upload_bytes(PNG_BYTES,
                                                               content_type="image/png")
        self.assertEqual(len(transport.calls), 1)

    def test_presigned_put_failure_stops_before_commit(self):
        transport = QueueTransport([
            envelope(UPLOAD_TICKET),
            (403, {}, b"<?xml version=\"1.0\"?><Error><Code>SignatureDoesNotMatch</Code></Error>"),
            envelope(COMMITTED_FILE),
        ])
        with self.assertRaises(client_module.SparkRayUploadError) as raised:
            make_client(transport, max_retries=3).upload_bytes(PNG_BYTES,
                                                               content_type="image/png")
        self.assertEqual(raised.exception.status, 403)
        # A failed PUT is not followed by a commit, and a signature mismatch is not resent.
        self.assertEqual(len(transport.calls), 2)

    def test_a_network_failure_restarts_the_ticket_flow_once(self):
        transport = QueueTransport([
            envelope(UPLOAD_TICKET),
            ConnectionResetError("reset"),
            envelope({**UPLOAD_TICKET, "fileId": "fil_2"}),
            (200, {}, b""),
            envelope({**COMMITTED_FILE, "fileId": "fil_2"}),
        ])
        committed = make_client(transport, max_retries=0).upload_bytes(
            PNG_BYTES, content_type="image/png"
        )
        self.assertEqual(committed["fileId"], "fil_2")
        self.assertEqual([call[0] for call in transport.calls],
                         ["POST", "PUT", "POST", "PUT", "POST"])

        twice = QueueTransport([
            envelope(UPLOAD_TICKET), ConnectionResetError("reset"),
            envelope(UPLOAD_TICKET), ConnectionResetError("reset"),
        ])
        with self.assertRaises(client_module.SparkRayConnectionError):
            make_client(twice, max_retries=0).upload_bytes(PNG_BYTES, content_type="image/png")
        self.assertEqual(len(twice.calls), 4, "restarted at most once")

    def test_commit_409_means_the_bytes_do_not_match(self):
        transport = QueueTransport([failure(409, 409, "uploaded object does not match")])
        with self.assertRaises(client_module.SparkRayConflictError):
            make_client(transport, max_retries=3).commit_file("fil_1")
        self.assertEqual(len(transport.calls), 1)

    def test_upload_file_infers_content_type_from_the_name(self):
        self.assertEqual(client_module.content_type_for_path("/tmp/a.PNG"), "image/png")
        self.assertEqual(client_module.content_type_for_path("clip.mp4"), "video/mp4")
        self.assertEqual(client_module.content_type_for_path("brief.pdf"), "application/pdf")
        self.assertEqual(
            client_module.content_type_for_path("STYLE.SAFETENSORS"), "application/octet-stream"
        )
        for unknown in ("logo", "archive.zip"):
            with self.subTest(path=unknown), self.assertRaisesRegex(ValueError, "content_type"):
                client_module.content_type_for_path(unknown)

    def test_import_file_sends_url_and_optional_token(self):
        transport = QueueTransport([envelope(COMMITTED_FILE), envelope(COMMITTED_FILE)])
        client = make_client(transport, max_retries=3)
        client.import_file("https://weights.example/style.safetensors")
        client.import_file("https://huggingface.co/o/r/resolve/main/w.safetensors",
                           token="hf_test_0000")
        self.assertEqual(transport.calls[0][1], f"{API}/api/v1/files/import")
        self.assertEqual(json.loads(transport.calls[0][3]),
                         {"url": "https://weights.example/style.safetensors"})
        self.assertEqual(json.loads(transport.calls[1][3])["token"], "hf_test_0000")
        with self.assertRaises(ValueError):
            client.import_file("  ")


class DownloadAndAccountTests(unittest.TestCase):
    def test_download_url_and_account_paths(self):
        transport = QueueTransport([
            envelope({"key": "outputs/0", "url": "https://cdn.example/x", "expiresAt": "z"}),
            envelope({"balance": "10.00", "available": "10.00", "held": "0.25",
                      "currency": "USD"}),
            envelope({"from": "2026-12-01", "to": "2026-12-08", "timeZone": "UTC",
                      "totalCalls": 3, "totalSpend": "0.36", "pendingCalls": 0,
                      "heldUsd": "0", "days": [], "models": [], "origins": [], "keys": []}),
        ])
        client = make_client(transport, max_retries=0)
        client.create_download_url("sr_1", "outputs/0", download=True)
        balance = client.get_balance()
        client.get_usage(from_date="2026-12-01", to_date="2026-12-08", model="m/x/y",
                         origin="api")

        self.assertEqual(transport.calls[0][1], f"{API}/api/v1/common/download-url")
        self.assertEqual(json.loads(transport.calls[0][3]),
                         {"taskId": "sr_1", "key": "outputs/0", "download": True})
        self.assertEqual(transport.calls[1][1], f"{API}/api/v1/chat/credit")
        self.assertEqual(balance["available"], "10.00")
        self.assertEqual(urllib.parse.urlparse(transport.calls[2][1]).path, "/api/v1/usage")
        # from and to are Python keywords, so the parameter names differ - but not on the wire.
        self.assertEqual(
            query_of(transport.calls[2][1]),
            {"from": ["2026-12-01"], "to": ["2026-12-08"], "model": ["m/x/y"],
             "origin": ["api"]},
        )

    def test_download_url_is_not_retried_and_410_is_gone(self):
        transport = QueueTransport([failure(503, 503, "busy")])
        with self.assertRaises(client_module.SparkRayApiError):
            make_client(transport, max_retries=3).create_download_url("sr_1")
        self.assertEqual(len(transport.calls), 1)

        gone = QueueTransport([failure(410, 410, "gone", data={"reason": "ASSET_UNAVAILABLE"})])
        with self.assertRaises(client_module.SparkRayGoneError) as raised:
            make_client(gone).create_download_url("sr_1")
        self.assertEqual(raised.exception.reason, "ASSET_UNAVAILABLE")


class OutputHelperTests(unittest.TestCase):
    def test_output_helpers_survive_a_result_without_assets(self):
        text_task = {"state": "succeeded", "output": {"text": "transcribed lyrics"}}
        self.assertEqual(client_module.output_assets(text_task), [])
        self.assertEqual(client_module.output_text(text_task), "transcribed lyrics")
        self.assertEqual(client_module.output_urls(text_task), [])

        file_task = {
            "state": "succeeded",
            "output": {"assets": [{"key": "outputs/0", "url": "https://cdn.example/x.mp4"}]},
        }
        self.assertIsNone(client_module.output_text(file_task))
        self.assertEqual(client_module.output_assets(file_task)[0]["key"], "outputs/0")

        failed = {"state": "failed", "errorCode": "content_rejected"}
        self.assertEqual(client_module.output_assets(failed), [])
        self.assertIsNone(client_module.output_text(failed))
        self.assertIsNone(client_module.output_transcript(failed))
        self.assertEqual(client_module.output_urls(failed), [])

    def test_output_urls_looks_through_every_common_list(self):
        task = {"output": {
            "url": "https://cdn.example/main.png",
            "images": ["https://cdn.example/1.png", {"url": "https://cdn.example/2.png"}],
            "videos": [{"url": "https://cdn.example/1.mp4"}],
            "resultUrls": ["https://cdn.example/1.png", "not-a-url", 42],
            "data": [{"b64_json": "..."}],
        }}
        self.assertEqual(
            client_module.output_urls(task),
            ["https://cdn.example/main.png", "https://cdn.example/1.png",
             "https://cdn.example/2.png", "https://cdn.example/1.mp4"],
        )
        self.assertTrue(client_module.is_terminal({"state": "expired"}))
        self.assertFalse(client_module.is_terminal({"state": "running"}))

    def test_transcript_is_read_without_assuming_it_is_there(self):
        transcript = {"text": "hello there", "words": [{"text": "hello"}, {"text": "there"}]}
        task = {"state": "succeeded", "output": {"text": "hello there",
                                                 "transcript": transcript}}
        self.assertEqual(client_module.output_transcript(task), transcript)
        # A copy, so editing the result does not edit the task record the caller still holds.
        client_module.output_transcript(task)["words"] = []
        self.assertEqual(len(task["output"]["transcript"]["words"]), 2)
        self.assertIsNone(client_module.output_transcript({"output": {"transcript": "x"}}))


class HardeningTests(unittest.TestCase):
    def test_base_url_must_not_leak_the_key_over_plain_http(self):
        for url, why in [
            ("http://evil.example.com", "http on a non-loopback host"),
            ("https://user:pass@api.sparkray.ai", "credentials embedded in the URL"),
            ("https://api.sparkray.ai?token=x", "a query string"),
            ("api.sparkray.ai", "not an absolute URL"),
        ]:
            with self.subTest(why=why), self.assertRaises(ValueError):
                client_module.SparkRayClient(api_key=KEY, base_url=url)
        # Local development needs http on loopback.
        local = client_module.SparkRayClient(api_key=KEY, base_url="http://127.0.0.1:8080")
        self.assertEqual(local.base_url, "http://127.0.0.1:8080")

    def test_requests_carry_a_versioned_user_agent(self):
        transport = QueueTransport([bare(record())])
        make_client(transport).get_task("sr_1")
        agent = transport.calls[0][2]["User-Agent"]
        self.assertEqual(agent, f"sparkray-python/{client_module.__version__}")
        self.assertEqual(client_module.__version__, "0.2.0")

    def test_an_unbounded_response_body_is_refused_instead_of_buffered(self):
        class EndlessStream:
            def __init__(self):
                self.calls = 0

            def read(self, size=None):
                self.calls += 1
                return b"x" * (size or 10 * 1024 * 1024)

        stream = EndlessStream()
        with self.assertRaises(client_module.SparkRayApiError) as caught:
            client_module._read_capped(stream)
        self.assertIn("ceiling", str(caught.exception))
        self.assertLess(stream.calls, 200)

        class ShortStream:
            def __init__(self):
                self.done = False

            def read(self, size=None):
                if self.done:
                    return b""
                self.done = True
                return b'{"code":200}'

        self.assertEqual(client_module._read_capped(ShortStream()), b'{"code":200}')

    def test_headers_are_read_case_insensitively(self):
        self.assertEqual(client_module._header({"retry-after": "7"}, "Retry-After"), "7")
        self.assertEqual(client_module._header({"RETRY-AFTER": "7"}, "Retry-After"), "7")
        self.assertIsNone(client_module._header({"x-other": "7"}, "Retry-After"))

    def test_removed_routes_have_no_methods(self):
        client = make_client(QueueTransport([]))
        for name in ("usage", "characters"):
            self.assertFalse(hasattr(client.assets, name), f"assets.{name} must not exist")
        for name in ("max_upload_bytes", "SparkRayAssetCharacters", "RETRYABLE_CODES"):
            self.assertFalse(hasattr(client_module, name), f"{name} must not exist")


class BatchHelpersTest(unittest.IsolatedAsyncioTestCase):
    rows = [{"model": "image", "input": {"seed": n}} for n in [1, 2, 1]]

    def setUp(self):
        self.keys = []
        self.quoted = 0
        self.price = "0.2"

    def transport(self, method, url, headers, body, timeout):
        if url.endswith("/jobs/quote"):
            self.quoted += 1
            return envelope({"amountUsd": "0.10", "maxAmountUsd": self.price})
        if url.endswith("/v1/tasks"):
            self.assertEqual(self.quoted % 3, 0)
            self.assertEqual(json.loads(body)["expectedCost"], "0.10")
            self.keys.append(headers["Idempotency-Key"])
            return bare(record(f"sr_{len(self.keys)}", state="queued"), 202)
        if "/v1/tasks/" in url:
            return bare(record(url.split("/")[-1], state="succeeded"))
        if url.endswith("/download-url"):
            return envelope({"key": "../a.png", "url": "https://files.test/a"})
        self.assertEqual(url, "https://files.test/a")
        self.assertEqual(headers, {})
        return 200, {}, b"image"

    async def test_combined_ceiling_and_replay(self):
        sync = client_module.SparkRayClient(KEY, transport=self.transport)
        client = client_module.AsyncSparkRayClient(KEY, transport=self.transport)
        with self.assertRaises(client_module.SparkRayBudgetExceededError):
            sync.run_batch(self.rows, max_total_cost_usd="0.599999999")
        with self.assertRaises(client_module.SparkRayBudgetExceededError):
            await client.run_batch(self.rows, max_total_cost_usd="0.5")
        self.assertFalse(self.keys)
        tasks = sync.run_batch(self.rows, max_total_cost_usd="0.6", concurrency=1)
        self.assertEqual([t["taskId"] for t in tasks], ["sr_1", "sr_2", "sr_3"])
        await client.runBatch(self.rows, maxTotalCostUsd="0.6", concurrency=2)
        self.assertEqual(len(set(self.keys)), 3)
        self.assertCountEqual(self.keys[:3], self.keys[3:])

    async def test_bad_quote_or_concurrency_creates_nothing(self):
        client = client_module.AsyncSparkRayClient(KEY, transport=self.transport)
        with self.assertRaises(ValueError):
            await client.run_batch(self.rows, max_total_cost_usd="1", concurrency=0)
        self.price = "unavailable"
        with self.assertRaises(client_module.SparkRayQuoteUnusableError):
            await client.run_batch(self.rows, max_total_cost_usd="1")
        self.assertFalse(self.keys)

    async def test_downloads_no_auth_or_overwrite(self):
        import tempfile

        sync = client_module.SparkRayClient(KEY, transport=self.transport)
        client = client_module.AsyncSparkRayClient(KEY, transport=self.transport)
        task = record(output={"assets": [{"key": "../a.png"}, {"key": "b", "unavailable": True}]})
        with tempfile.TemporaryDirectory() as folder:
            paths = sync.download_outputs(task, folder)
            self.assertEqual(paths, [pathlib.Path(folder) / "sr_1-1-a.png"])
            self.assertEqual(paths[0].read_bytes(), b"image")
            with self.assertRaises(FileExistsError):
                await client.download_outputs(task, folder)
            paths = await client.downloadOutputs(task, pathlib.Path(folder) / "other")
            self.assertEqual(paths[0].read_bytes(), b"image")

    async def test_failed_download_cleans_up_and_retry_succeeds(self):
        import tempfile

        task = record(output={"assets": [
            {"url": "https://files.test/a"}, {"url": "http://files.test/b"},
        ]})
        client = client_module.SparkRayClient(KEY, transport=self.transport)
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(ValueError):
                client.downloadOutputs(task, folder)
            self.assertEqual(list(pathlib.Path(folder).iterdir()), [])

    async def test_async_and_sync_concurrency_are_bounded(self):
        import threading
        import time

        lock = threading.Lock()
        active = peak = 0

        def transport(method, url, headers, body, timeout):
            nonlocal active, peak
            if not url.endswith("/v1/tasks"):
                return self.transport(method, url, headers, body, timeout)
            with lock:
                active += 1
                peak = max(peak, active)
            time.sleep(0.02)
            with lock:
                active -= 1
            return self.transport(method, url, headers, body, timeout)

        sync = client_module.SparkRayClient(KEY, transport=transport)
        sync.runBatch(self.rows, maxTotalCostUsd="1", concurrency=2)
        self.assertEqual(peak, 2)
        peak = 0
        client = client_module.AsyncSparkRayClient(KEY, transport=transport)
        await client.run_batch(self.rows, max_total_cost_usd="1", concurrency=2)
        self.assertEqual(peak, 2)


if __name__ == "__main__":
    unittest.main()
