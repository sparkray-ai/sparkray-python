"""The mandatory spend guard: quote first, fail closed, never auto-resubmit at a higher price.

Each case runs against the sync and the async client, which must make identical decisions.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
import unittest
from decimal import Decimal

MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_guard_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
client_module = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = client_module
SPEC.loader.exec_module(client_module)

KEY = "sk-sr-test_0000"
MODEL = "publisher/model/text-to-image"


def quote(**fields: object) -> dict[str, object]:
    body: dict[str, object] = {
        "serverTime": "2026-12-12T10:00:00Z", "model": MODEL, "amountUsd": "0.050000000",
        "amount": "0.050000000", "currency": "USD", "unit": "image", "quantity": "1",
        "priceType": "estimate",
    }
    body.update(fields)
    return {key: value for key, value in body.items() if value is not None}


def envelope(data: object, status: int = 200):
    return status, {}, json.dumps({"code": 200, "msg": "success", "data": data}).encode()


def accepted(task_id: str = "sr_1"):
    return 202, {"X-SparkRay-Task-Id": task_id}, json.dumps({
        "taskId": task_id, "id": task_id, "model": MODEL, "state": "queued",
        "estimatedCost": "0.050000000", "createdAt": "2026-12-12T10:00:00Z",
    }).encode()


def task_record(state: str = "succeeded"):
    return 200, {}, json.dumps({
        "taskId": "sr_1", "model": MODEL, "state": state, "cost": "0.050000000",
        "settled": True, "createdAt": "2026-12-12T10:00:00Z",
        "deadlineAt": "2026-12-12T10:20:00Z", "contentState": "present",
        "retention": {"source": "platform"},
        "output": {"images": ["https://cdn.example/1.png"]},
    }).encode()


def unified_error(status: int, message: str):
    body = {"error": {"message": message, "type": "api_error", "code": "task_creation_failed",
                      "param": None}}
    return status, {}, json.dumps(body).encode()


class Transport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append({"method": method, "url": url, "headers": dict(headers),
                           "body": json.loads(body) if body else None})
        if not self.responses:
            raise AssertionError(f"unexpected request: {method} {url}")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    def creates(self):
        return [call for call in self.calls if call["url"].endswith("/v1/tasks")]


def run_sync(transport, **arguments):
    client = client_module.SparkRayClient(
        KEY, transport=transport, sleep=lambda _: None, random_value=lambda: 0.5
    )
    return client.run(**arguments)


def run_async(transport, **arguments):
    async def go():
        async with client_module.AsyncSparkRayClient(
            KEY, transport=transport, sleep=lambda _: None, random_value=lambda: 0.5
        ) as client:
            return await client.run(**arguments)

    return asyncio.run(go())


RUNNERS = (("sync", run_sync), ("async", run_async))


class CheckQuoteTests(unittest.TestCase):
    def test_a_usable_quote_passes_with_the_exact_quoted_string(self):
        check = client_module.check_quote(quote(), "0.10")
        self.assertEqual(check.amount_usd, Decimal("0.05"))
        self.assertEqual(check.worst_case_usd, Decimal("0.05"))
        # Sent unchanged, digits and all.
        self.assertEqual(check.expected_cost, "0.050000000")
        self.assertEqual(check.max_cost_usd, Decimal("0.10"))
        self.assertIsInstance(check.amount_usd, Decimal)

    def test_amount_is_the_fallback_for_a_missing_amount_usd(self):
        check = client_module.check_quote(quote(amountUsd=None, amount="0.07"))
        self.assertEqual(check.expected_cost, "0.07")
        check = client_module.check_quote(quote(amountUsd="", amount="0.07"))
        self.assertEqual(check.expected_cost, "0.07")

    def test_a_quote_without_a_usable_price_fails_closed(self):
        for fields in (
            {"amountUsd": None, "amount": None},
            {"amountUsd": "", "amount": ""},
            {"amountUsd": "  ", "amount": None},
            {"amountUsd": "abc", "amount": "0.05"},
            {"amountUsd": "NaN"},
            {"amountUsd": "Infinity"},
            {"amountUsd": "0"},
            {"amountUsd": "0.000000000"},
            {"amountUsd": "-0.05"},
            {"amountUsd": 0.05},  # a binary float is not a price
            {"amountUsd": True},
            {"amountUsd": {"value": "0.05"}},
        ):
            with self.subTest(fields=fields), \
                    self.assertRaises(client_module.SparkRayQuoteUnusableError) as raised:
                client_module.check_quote(quote(**fields), "1")
            self.assertIsInstance(raised.exception, client_module.SparkRaySpendGuardError)
        with self.assertRaises(client_module.SparkRayQuoteUnusableError):
            client_module.check_quote("not a quote")  # type: ignore[arg-type]

    def test_the_worst_case_includes_max_amount_usd(self):
        check = client_module.check_quote(quote(maxAmountUsd="0.200000000"), "0.25")
        self.assertEqual(check.worst_case_usd, Decimal("0.2"))
        # expectedCost stays the quoted amount, not the worst case.
        self.assertEqual(check.expected_cost, "0.050000000")
        with self.assertRaises(client_module.SparkRayBudgetExceededError) as raised:
            client_module.check_quote(quote(maxAmountUsd="0.200000000"), "0.10")
        self.assertEqual(raised.exception.worst_case_usd, Decimal("0.2"))
        self.assertEqual(raised.exception.max_cost_usd, Decimal("0.10"))
        # An unparseable or lower maxAmountUsd leaves the worst case at amountUsd.
        self.assertEqual(
            client_module.check_quote(quote(maxAmountUsd="n/a")).worst_case_usd, Decimal("0.05")
        )
        self.assertEqual(
            client_module.check_quote(quote(maxAmountUsd="0.01")).worst_case_usd,
            Decimal("0.05"),
        )

    def test_the_ceiling_is_compared_exactly_in_decimal(self):
        # Equal to the ceiling is allowed; one nano-dollar above is not.
        client_module.check_quote(quote(amountUsd="0.100000000"), "0.1")
        with self.assertRaises(client_module.SparkRayBudgetExceededError):
            client_module.check_quote(quote(amountUsd="0.100000001"), "0.1")
        # 0.1 + 0.2 is not 0.3 in binary floating point; it is in Decimal.
        client_module.check_quote(quote(amountUsd="0.3"), Decimal("0.1") + Decimal("0.2"))

    def test_a_malformed_ceiling_is_refused(self):
        for ceiling in ("0", "-1", "abc", "", True):
            with self.subTest(ceiling=ceiling), self.assertRaises(ValueError):
                client_module.check_quote(quote(), ceiling)  # type: ignore[arg-type]
        # A float ceiling is read through its shortest repr: 0.1 means exactly 0.1.
        self.assertEqual(client_module.check_quote(quote(), 0.1).max_cost_usd, Decimal("0.1"))

    def test_parse_usd_never_coerces_to_zero(self):
        self.assertEqual(client_module.parse_usd("0.050000000"), Decimal("0.05"))
        self.assertEqual(client_module.parse_usd(3), Decimal(3))
        for value in (None, "", "x", 0.5, False, "inf", "nan", [], {}):
            with self.subTest(value=value):
                self.assertIsNone(client_module.parse_usd(value))


class GuardedRunTests(unittest.TestCase):
    def test_usable_quote_then_create_with_expected_cost_then_wait(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([envelope(quote()), accepted(), task_record()])
                task = runner(transport, model=MODEL, input_data={"prompt": "p"},
                              max_cost_usd="0.10", idempotency_key="logical-1")
                self.assertEqual(task["state"], "succeeded")
                quote_call, create_call, poll_call = transport.calls
                self.assertTrue(quote_call["url"].endswith("/api/v1/jobs/quote"))
                self.assertEqual(quote_call["body"], {"model": MODEL, "input": {"prompt": "p"}})
                # A quote creates nothing, so it carries no idempotency key.
                self.assertNotIn("Idempotency-Key", quote_call["headers"])
                self.assertTrue(create_call["url"].endswith("/v1/tasks"))
                self.assertEqual(create_call["body"]["expectedCost"], "0.050000000")
                self.assertEqual(create_call["headers"]["Idempotency-Key"], "logical-1")
                self.assertEqual(poll_call["method"], "GET")

    def test_without_wait_the_accepted_task_is_returned(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([envelope(quote()), accepted()])
                created = runner(transport, model=MODEL, max_cost_usd="1", wait=False)
                self.assertEqual(created["taskId"], "sr_1")
                self.assertEqual(len(transport.calls), 2)

    def test_an_unusable_quote_creates_nothing(self):
        for name, runner in RUNNERS:
            for fields in ({"amountUsd": None, "amount": None}, {"amountUsd": "0"},
                           {"amountUsd": "garbage"}):
                with self.subTest(client=name, fields=fields):
                    transport = Transport([envelope(quote(**fields))])
                    with self.assertRaises(client_module.SparkRayQuoteUnusableError):
                        runner(transport, model=MODEL, max_cost_usd="1")
                    self.assertEqual(transport.creates(), [])

    def test_a_malformed_quote_response_creates_nothing(self):
        for name, runner in RUNNERS:
            for data in (None, [], "0.05"):
                with self.subTest(client=name, data=data):
                    transport = Transport([envelope(data)])
                    with self.assertRaises(client_module.SparkRaySpendGuardError):
                        runner(transport, model=MODEL, max_cost_usd="1")
                    self.assertEqual(transport.creates(), [])

    def test_over_the_ceiling_creates_nothing(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([envelope(quote(maxAmountUsd="2.00"))])
                with self.assertRaises(client_module.SparkRayBudgetExceededError):
                    runner(transport, model=MODEL, max_cost_usd="1.00")
                self.assertEqual(transport.creates(), [])

    def test_pricing_unavailable_creates_nothing(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                unavailable = (503, {}, json.dumps(
                    {"code": 503, "msg": "pricing is temporarily unavailable"}).encode())
                transport = Transport([unavailable] * 3)
                with self.assertRaises(client_module.SparkRayPricingUnavailableError):
                    runner(transport, model=MODEL, max_cost_usd="1")
                # The free quote is retried within the budget; nothing is ever created.
                self.assertEqual(len(transport.calls), 3)
                self.assertEqual(transport.creates(), [])

    def test_a_failed_quote_of_any_kind_creates_nothing(self):
        for name, runner in RUNNERS:
            for item in (
                (403, {}, b'{"code":40301,"msg":"model not allowed"}'),
                (400, {}, b'{"code":400,"msg":"bad input"}'),
                ConnectionRefusedError("down"),
            ):
                with self.subTest(client=name, item=repr(item)[:40]):
                    transport = Transport([item] * 3)
                    with self.assertRaises(client_module.SparkRayError):
                        runner(transport, model=MODEL, max_cost_usd="1")
                    self.assertEqual(transport.creates(), [])

    def test_a_price_change_raises_and_is_never_resubmitted(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([
                    envelope(quote()),
                    unified_error(409, "the price changed; review the updated price"),
                    accepted(),
                ])
                with self.assertRaises(client_module.SparkRayPriceChangedError) as raised:
                    runner(transport, model=MODEL, max_cost_usd="1")
                self.assertEqual(len(transport.creates()), 1)
                self.assertEqual(raised.exception.status, 409)
                self.assertIn("quote again", raised.exception.recovery)

    def test_duplicate_submit_with_the_same_key_creates_once(self):
        # The server answers a same-key replay with the original task; the client sends the same
        # key on its own retry after an ambiguous failure, so only one task exists.
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([
                    envelope(quote()),
                    TimeoutError("read timed out"),
                    accepted("sr_original"),
                ])
                created = runner(transport, model=MODEL, max_cost_usd="1", wait=False)
                creates = transport.creates()
                self.assertEqual(len(creates), 2)
                self.assertEqual(creates[0]["headers"]["Idempotency-Key"],
                                 creates[1]["headers"]["Idempotency-Key"])
                self.assertEqual(creates[0]["body"], creates[1]["body"])
                self.assertEqual(created["taskId"], "sr_original")

    def test_insufficient_balance_on_create_is_typed_and_not_retried(self):
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([envelope(quote()),
                                       unified_error(402, "insufficient balance")])
                with self.assertRaises(client_module.SparkRayInsufficientBalanceError):
                    runner(transport, model=MODEL, max_cost_usd="1")
                self.assertEqual(len(transport.creates()), 1)

    def test_local_refusals_happen_before_any_request(self):
        for name, runner in RUNNERS:
            for arguments in ({"model": MODEL, "max_cost_usd": "0"},
                              {"model": MODEL, "max_cost_usd": "abc"},
                              {"model": "", "max_cost_usd": "1"},
                              {"model": MODEL, "max_cost_usd": "1", "idempotency_key": " "}):
                with self.subTest(client=name, arguments=arguments):
                    transport = Transport([])
                    with self.assertRaises(ValueError):
                        runner(transport, **arguments)
                    self.assertEqual(transport.calls, [])

    def test_max_cost_is_required(self):
        client = client_module.SparkRayClient(KEY, transport=Transport([]))
        with self.assertRaises(TypeError):
            client.run(model=MODEL)  # type: ignore[call-arg]

    def test_a_failed_task_raises_with_its_details(self):
        failed = (200, {}, json.dumps({
            "taskId": "sr_1", "model": MODEL, "state": "failed", "cost": "0.000000000",
            "settled": True, "errorCode": "submission_rejected",
            "errorMessage": "rejected before running",
        }).encode())
        for name, runner in RUNNERS:
            with self.subTest(client=name):
                transport = Transport([envelope(quote()), accepted(), failed])
                with self.assertRaises(client_module.SparkRayTaskFailedError) as raised:
                    runner(transport, model=MODEL, max_cost_usd="1")
                self.assertEqual(raised.exception.error_code, "submission_rejected")
                self.assertEqual(raised.exception.cost, "0.000000000")


if __name__ == "__main__":
    unittest.main()
