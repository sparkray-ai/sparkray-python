"""Both error dialects become typed exceptions exposing status, code, type, message, reason and
request ID."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
import unittest

MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_errors_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
m = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = m
SPEC.loader.exec_module(m)

KEY = "sk-sr-test_0000"


def unified(status, code, message, error_type="api_error", headers=None, reason=None):
    body = {"error": {"message": message, "type": error_type, "code": code, "param": None}}
    if reason:
        body["error"]["reason"] = reason
    return status, headers or {"X-SparkRay-Request-Id": "req_u"}, json.dumps(body).encode()


def jobs(status, code, msg, reason=None, headers=None):
    body = {"code": code, "msg": msg, "request_id": "req_j"}
    if reason:
        body["data"] = {"reason": reason}
    return status, headers or {}, json.dumps(body).encode()


def raised_by(response, call="create", **client_kwargs):
    def transport(method, url, headers, body, timeout):
        return response

    client = m.SparkRayClient(KEY, transport=transport, max_retries=0, **client_kwargs)
    actions = {
        "create": lambda: client.create_task(model="m/x/y"),
        "get": lambda: client.get_task("sr_1"),
        "quote": lambda: client.quote_task(model="m/x/y"),
        "balance": lambda: client.get_balance(),
        "purge": lambda: client.purge_task("sr_1"),
        "models": lambda: client.get_model("m/x/y"),
    }
    try:
        actions[call]()
    except m.SparkRayApiError as error:
        return error
    raise AssertionError("no error raised")


class UnifiedDialectTests(unittest.TestCase):
    def test_every_documented_unified_error_maps_to_its_class(self):
        cases = [
            (unified(401, "invalid_api_key", "invalid key", "authentication_error"), "get",
             m.SparkRayAuthenticationError),
            (unified(403, "forbidden", "key lacks permission", "permission_error"), "get",
             m.SparkRayMissingCapabilityError),
            (unified(402, "spend_cap_exceeded", "spend cap reached", "insufficient_quota"),
             "get", m.SparkRaySpendCapExceededError),
            (unified(429, "rate_limit_exceeded", "slow down", "rate_limit_error"), "get",
             m.SparkRayRateLimitError),
            (unified(400, "invalid_request", "model is required", "invalid_request_error"),
             "create", m.SparkRayInvalidRequestError),
            (unified(404, "not_found", "task not found", "invalid_request_error"), "get",
             m.SparkRayNotFoundError),
            (unified(404, "model_not_found", "no such model", "invalid_request_error"),
             "models", m.SparkRayNotFoundError),
            (unified(409, "purge_failed", "task still running", "invalid_request_error"),
             "purge", m.SparkRayConflictError),
            (unified(503, "unavailable", "task history temporarily unavailable"), "get",
             m.SparkRayServerError),
            (unified(502, "upstream_error", "catalog unavailable"), "models",
             m.SparkRayServerError),
        ]
        for response, call, expected in cases:
            with self.subTest(code=json.loads(response[2])["error"]["code"]):
                error = raised_by(response, call)
                self.assertIs(type(error), expected)
                self.assertEqual(error.status, response[0])
                self.assertEqual(error.code, json.loads(response[2])["error"]["code"])
                self.assertEqual(error.type, json.loads(response[2])["error"]["type"])
                self.assertEqual(error.request_id, "req_u")
                # The server's message is kept; a missing permission is named after it.
                server_message = json.loads(response[2])["error"]["message"]
                self.assertTrue(error.message.startswith(server_message))
                self.assertEqual(error.message, str(error))

    def test_create_failures_are_refined_by_their_stable_message(self):
        cases = [
            (402, "insufficient balance", m.SparkRayInsufficientBalanceError),
            (402, "monthly spend cap exceeded", m.SparkRaySpendCapExceededError),
            (403, "model not allowed for this API key", m.SparkRayModelNotAllowedError),
            (409, "review the updated price", m.SparkRayPriceChangedError),
            (409, "use a new idempotency key for a different request",
             m.SparkRayIdempotencyConflictError),
            (429, "too many active tasks, wait for a running task to finish",
             m.SparkRayConcurrencyLimitError),
            (503, "pricing is temporarily unavailable; please retry shortly",
             m.SparkRayPricingUnavailableError),
            (503, "this model is temporarily unavailable; please retry shortly",
             m.SparkRayServerError),
            (400, "choose a public HTTPS URL for the webhook", m.SparkRayInvalidRequestError),
            # Unknown messages fall back to the class of the status.
            (402, "something new", m.SparkRayBillingError),
            (403, "something new", m.SparkRayPermissionError),
            (409, "something new", m.SparkRayConflictError),
        ]
        for status, message, expected in cases:
            with self.subTest(message=message):
                error = raised_by(unified(status, "task_creation_failed", message))
                self.assertIs(type(error), expected)
                self.assertEqual(error.status, status)
                self.assertEqual(error.code, "task_creation_failed")

    def test_402_and_403_are_settled_by_their_code_then_by_the_current_wording(self):
        low = "Your balance is too low for this request (about $0.05). Add funds and try again."
        cases = [
            (402, "insufficient_balance", low, m.SparkRayInsufficientBalanceError),
            (402, "insufficient_balance", "Your trial bonus does not cover this model.",
             m.SparkRayInsufficientBalanceError),
            (402, "insufficient_balance", "spend cap exceeded",
             m.SparkRayInsufficientBalanceError),
            (402, "spend_cap_exceeded", "workspace daily limit", m.SparkRaySpendCapExceededError),
            (403, "model_not_allowed", "not for this key", m.SparkRayModelNotAllowedError),
            (403, "forbidden", "This model isn't available on this account.",
             m.SparkRayModelUnavailableError),
            (403, "forbidden", "client IP not allowed for this API key",
             m.SparkRayIpNotAllowedError),
            (403, "forbidden", "operation not available to this API key",
             m.SparkRayMissingCapabilityError),
        ]
        for status, code, message, expected in cases:
            with self.subTest(code=code, message=message):
                error = raised_by(unified(status, code, message))
                self.assertIs(type(error), expected)
                self.assertEqual("permission" in error.message,
                                 expected is m.SparkRayMissingCapabilityError)

    def test_402_and_403_are_sent_once(self):
        for status, code, message in (
            (402, "insufficient_balance", "Your balance is too low for this request."),
            (402, "spend_cap_exceeded", "spend cap exceeded"),
            (403, "forbidden", "This model isn't available on this account."),
            (403, "forbidden", "operation not available to this API key"),
        ):
            with self.subTest(message=message):
                calls = []

                def transport(*request, calls=calls, answer=(status, code, message)):
                    calls.append(request)
                    return unified(*answer)

                client = m.SparkRayClient(KEY, transport=transport, sleep=lambda _: None)
                with self.assertRaises(m.SparkRayApiError):
                    client.create_task(model="m/x/y")
                with self.assertRaises(m.SparkRayApiError):
                    client.get_task("sr_1")
                self.assertEqual(len(calls), 2)

    def test_a_message_only_refines_its_own_status(self):
        # "insufficient balance" on a 400 is not a balance error.
        error = raised_by(unified(400, "task_creation_failed", "insufficient balance"))
        self.assertIs(type(error), m.SparkRayInvalidRequestError)

    def test_x_request_id_is_the_fallback_request_id_header(self):
        error = raised_by(unified(404, "not_found", "no", headers={"x-request-id": "req_x"}),
                          "get")
        self.assertEqual(error.request_id, "req_x")


class JobDialectTests(unittest.TestCase):
    def test_every_business_code_maps_to_its_class_with_recovery(self):
        cases = [
            (400, 40004, m.SparkRayInvalidRequestError),
            (402, 40201, m.SparkRayInsufficientBalanceError),
            (402, 40202, m.SparkRaySpendCapExceededError),
            (403, 40301, m.SparkRayModelNotAllowedError),
            (403, 40302, m.SparkRayIpNotAllowedError),
            (403, 40303, m.SparkRayModelUnavailableError),
            (403, 40310, m.SparkRayEmailNotVerifiedError),
            (409, 40901, m.SparkRayPriceChangedError),
            (429, 42901, m.SparkRayConcurrencyLimitError),
        ]
        for status, code, expected in cases:
            with self.subTest(code=code):
                error = raised_by(jobs(status, code, "refused"), "balance")
                self.assertIs(type(error), expected)
                self.assertEqual(error.status, status)
                self.assertEqual(error.code, code)
                self.assertEqual(error.request_id, "req_j")
                self.assertEqual(error.recovery, m.RECOVERY_BY_CODE[code])

    def test_plain_status_codes_and_reasons(self):
        cases = [
            (400, 400, "QUOTE_REQUIRED", m.SparkRayInvalidRequestError),
            (401, 401, None, m.SparkRayAuthenticationError),
            (403, 403, None, m.SparkRayMissingCapabilityError),
            (404, 404, None, m.SparkRayNotFoundError),
            (409, 409, "RETRY_IN_BATCH", m.SparkRayConflictError),
            (410, 410, "ASSET_UNAVAILABLE", m.SparkRayGoneError),
            (413, 413, None, m.SparkRayInvalidRequestError),
            (429, 429, None, m.SparkRayRateLimitError),
            (500, 500, None, m.SparkRayServerError),
            (503, 503, None, m.SparkRayServerError),
        ]
        for status, code, reason, expected in cases:
            with self.subTest(code=code):
                error = raised_by(jobs(status, code, "refused", reason), "balance")
                self.assertIs(type(error), expected)
                self.assertEqual(error.reason, reason)

    def test_a_503_on_a_quote_is_pricing_unavailable(self):
        error = raised_by(jobs(503, 503, "temporarily unavailable"), "quote")
        self.assertIs(type(error), m.SparkRayPricingUnavailableError)
        self.assertIn("Nothing was created", error.recovery)

    def test_missing_capability_names_the_permission_and_never_suggests_topping_up(self):
        for call, capability in (("balance", "read_balance"), ("get", "read_tasks"),
                                 ("purge", "purge_tasks"), ("create", "run_models")):
            with self.subTest(call=call):
                error = raised_by(jobs(403, 403, "forbidden"), call)
                self.assertIsInstance(error, m.SparkRayMissingCapabilityError)
                self.assertEqual(error.capability, capability)
                self.assertIn(f"lacks the {capability} permission", error.recovery)
                self.assertNotIn("funds", error.recovery)

    def test_an_error_envelope_on_http_200_is_still_an_error(self):
        error = raised_by(jobs(200, 40201, "insufficient balance"), "balance")
        self.assertIsInstance(error, m.SparkRayInsufficientBalanceError)
        self.assertEqual(error.status, 200)

    def test_a_body_that_is_not_json_still_gives_a_typed_error(self):
        error = raised_by((502, {"X-SparkRay-Request-Id": "req_gw"}, b"<html>bad gateway"),
                          "balance")
        self.assertIsInstance(error, m.SparkRayServerError)
        self.assertEqual(error.request_id, "req_gw")
        self.assertIn("HTTP 502", error.message)

    def test_retry_after_and_task_id_headers_are_exposed(self):
        error = raised_by(jobs(429, 429, "slow", headers={"Retry-After": "2",
                                                          "X-SparkRay-Task-Id": "sr_9"}),
                          "balance")
        self.assertEqual(error.retry_after_seconds, 2.0)
        self.assertEqual(error.task_id, "sr_9")

    def test_a_network_failure_is_a_connection_error_with_status_zero(self):
        def transport(method, url, headers, body, timeout):
            raise ConnectionRefusedError("refused")

        client = m.SparkRayClient(KEY, transport=transport, max_retries=0)
        with self.assertRaises(m.SparkRayConnectionError) as raised:
            client.get_balance()
        self.assertEqual(raised.exception.status, 0)


def anthropic(status, code, message, error_type, reason=None):
    error = {"type": error_type, "message": message, "code": code, "param": None}
    if reason:
        error["reason"] = reason
    body = {"type": "error", "error": error, "request_id": "req_a"}
    return status, {}, json.dumps(body).encode()


class RefusalTests(unittest.TestCase):
    """What the server answers today, through the calls with the most automatic retries."""

    def send(self, client_kind, answers, method, *args, **kwargs):
        """The error of one paid call and the number of requests it took."""
        sent = []
        answers = list(answers)

        def transport(*request):
            sent.append(request)
            return answers.pop(0)

        options = {"base_url": "http://127.0.0.1:1", "transport": transport,
                   "sleep": lambda _: None}

        async def main():
            async with m.AsyncSparkRayClient(KEY, **options) as client:
                return await getattr(client, method)(*args, **kwargs)

        with self.assertRaises(m.SparkRayApiError) as raised:
            if client_kind == "sync":
                getattr(m.SparkRayClient(KEY, **options), method)(*args, **kwargs)
            else:
                asyncio.run(main())
        return raised.exception, len(sent)

    def assert_final(self, method, args, response, expected, reason, advice):
        for kind in ("sync", "async"):
            with self.subTest(client=kind, status=response[0], expected=expected, reason=reason):
                error, sent = self.send(kind, [response] * 3, method, *args[0], **args[1])
                self.assertIs(type(error), expected)
                self.assertEqual(error.reason, reason)
                self.assertEqual(error.status, response[0])
                self.assertFalse(m._is_transient(error))
                self.assertFalse(error.outcome_unknown)
                self.assertIn(advice, error.recovery)
                self.assertEqual(sent, 1)

    def test_unified_refusals_are_final(self):
        bad, denied = "invalid_request_error", "permission_error"
        # The wording is deliberately not the server's: the reason or the code has to be enough.
        cases = [
            (unified(409, "invalid_request", "no", bad, reason="PRICE_CHANGED"),
             m.SparkRayPriceChangedError, "PRICE_CHANGED", "new Idempotency-Key"),
            (unified(409, "invalid_request", "no", bad, reason="IDEMPOTENCY_CONFLICT"),
             m.SparkRayIdempotencyConflictError, "IDEMPOTENCY_CONFLICT", "use a new key"),
            (unified(409, "idempotency_conflict", "no", bad),
             m.SparkRayIdempotencyConflictError, None, "use a new key"),
            (unified(409, "request_already_received", "no", bad),
             m.SparkRayConflictError, None, ""),
            (unified(403, "forbidden", "no", denied, reason="MODEL_NOT_AVAILABLE"),
             m.SparkRayModelUnavailableError, "MODEL_NOT_AVAILABLE", "another model"),
            (unified(403, "model_not_available", "no", denied),
             m.SparkRayModelUnavailableError, None, "another model"),
            (unified(403, "forbidden", "no", denied, reason="IP_NOT_ALLOWED"),
             m.SparkRayIpNotAllowedError, "IP_NOT_ALLOWED", "IP address"),
            (unified(403, "model_not_allowed", "no", denied),
             m.SparkRayModelNotAllowedError, None, "another key"),
            (unified(403, "forbidden", "no", denied),
             m.SparkRayMissingCapabilityError, None, "run_models"),
            (unified(413, "payload_too_large", "no", bad),
             m.SparkRayInvalidRequestError, None, "sparkray:// reference"),
            (unified(400, "invalid_request", "no", bad, reason="UNSUPPORTED_PARAMETER"),
             m.SparkRayInvalidRequestError, "UNSUPPORTED_PARAMETER", "change the parameter"),
            (unified(400, "invalid_request", "no", bad, reason="ASSET_UNAVAILABLE"),
             m.SparkRayInvalidRequestError, "ASSET_UNAVAILABLE", ""),
            (unified(402, "insufficient_balance", "no", "insufficient_quota"),
             m.SparkRayInsufficientBalanceError, None, "add funds"),
            (unified(402, "spend_cap_exceeded", "no", "insufficient_quota"),
             m.SparkRaySpendCapExceededError, None, "raise the cap"),
            (unified(429, "concurrency_limit", "no", "rate_limit_error"),
             m.SparkRayConcurrencyLimitError, None, "running task"),
            # A reason from the future is exposed and decides nothing.
            (unified(409, "invalid_request", "review the updated price", bad, reason="LATER"),
             m.SparkRayPriceChangedError, "LATER", "new Idempotency-Key"),
            # A reason counts only with its own status.
            (unified(400, "invalid_request", "no", bad, reason="PRICE_CHANGED"),
             m.SparkRayInvalidRequestError, "PRICE_CHANGED", ""),
            (unified(409, "invalid_request", "no", bad, reason="MODEL_NOT_AVAILABLE"),
             m.SparkRayConflictError, "MODEL_NOT_AVAILABLE", ""),
            (unified(403, "forbidden", "no", denied, reason="IDEMPOTENCY_CONFLICT"),
             m.SparkRayMissingCapabilityError, "IDEMPOTENCY_CONFLICT", "run_models"),
            # The same refusals in the shape of /v1/messages.
            (anthropic(403, "forbidden", "no", denied, "IP_NOT_ALLOWED"),
             m.SparkRayIpNotAllowedError, "IP_NOT_ALLOWED", "IP address"),
            (anthropic(403, "model_not_available", "no", denied),
             m.SparkRayModelUnavailableError, None, "another model"),
            (anthropic(409, "idempotency_conflict", "no", "conflict_error"),
             m.SparkRayIdempotencyConflictError, None, "use a new key"),
            (anthropic(413, "payload_too_large", "no", "request_too_large"),
             m.SparkRayInvalidRequestError, None, "sparkray:// reference"),
        ]
        for response, expected, reason, advice in cases:
            self.assert_final("create_task", ((), {"model": "m/x/y", "expected_cost": "0.05"}),
                              response, expected, reason, advice)
        error, _ = self.send("sync", [cases[-1][0]], "create_task", model="m/x/y")
        self.assertEqual(error.request_id, "req_a")

    def test_job_refusals_are_final(self):
        cases = [
            (jobs(409, 40901, "no"), m.SparkRayPriceChangedError, None, "new Idempotency-Key"),
            (jobs(409, 409, "use a new idempotency key for a different request"),
             m.SparkRayIdempotencyConflictError, None, "use a new key"),
            (jobs(409, 409, "no", "IDEMPOTENCY_CONFLICT"),
             m.SparkRayIdempotencyConflictError, "IDEMPOTENCY_CONFLICT", "use a new key"),
            (jobs(409, 409, "no", "REQUEST_ALREADY_RECEIVED"),
             m.SparkRayConflictError, "REQUEST_ALREADY_RECEIVED", ""),
            (jobs(403, 40303, "no"), m.SparkRayModelUnavailableError, None, "another model"),
            (jobs(403, 40310, "no"), m.SparkRayEmailNotVerifiedError, None, "email address"),
            (jobs(403, 40302, "no"), m.SparkRayIpNotAllowedError, None, "IP address"),
            (jobs(403, 40301, "no"), m.SparkRayModelNotAllowedError, None, "another key"),
            (jobs(403, 403, "no"), m.SparkRayMissingCapabilityError, None, "run_models"),
            (jobs(413, 413, "no"), m.SparkRayInvalidRequestError, None, "sparkray:// reference"),
            (jobs(400, 40004, "no"), m.SparkRayInvalidRequestError, None, "change the parameter"),
            (jobs(400, 400, "no", "ASSET_UNAVAILABLE"),
             m.SparkRayInvalidRequestError, "ASSET_UNAVAILABLE", ""),
            (jobs(402, 40201, "no"), m.SparkRayInsufficientBalanceError, None, "add funds"),
            (jobs(402, 40202, "no"), m.SparkRaySpendCapExceededError, None, "raise the cap"),
            (jobs(429, 42901, "no"), m.SparkRayConcurrencyLimitError, None, "running task"),
        ]
        for response, expected, reason, advice in cases:
            self.assert_final("retry_task", (("sr_1",), {"expected_cost": "0.05"}),
                              response, expected, reason, advice)

    def test_the_request_rate_is_still_retried(self):
        headers = {"Retry-After": "1"}
        slow = unified(429, "rate_limit_exceeded", "no", "rate_limit_error", headers)
        for kind in ("sync", "async"):
            for answer, method, args in (
                (slow, "create_task", ((), {"model": "m/x/y"})),
                (jobs(429, 429, "no", headers=headers), "retry_task", (("sr_1",), {})),
            ):
                with self.subTest(client=kind, method=method):
                    error, sent = self.send(kind, [answer] * 3, method, *args[0], **args[1])
                    self.assertIs(type(error), m.SparkRayRateLimitError)
                    self.assertEqual(sent, 3)


class HierarchyTests(unittest.TestCase):
    def test_every_error_shares_one_base_and_keeps_its_builtin_parent(self):
        for cls in (m.SparkRayApiError, m.SparkRayTimeoutError, m.SparkRayWebhookError,
                    m.SparkRayTaskFailedError, m.SparkRaySpendGuardError, m.SparkRayStreamError):
            self.assertTrue(issubclass(cls, m.SparkRayError))
        self.assertTrue(issubclass(m.SparkRayApiError, RuntimeError))
        self.assertTrue(issubclass(m.SparkRayTimeoutError, TimeoutError))
        self.assertTrue(issubclass(m.SparkRayWebhookError, ValueError))
        self.assertTrue(issubclass(m.SparkRayWaitTimeoutError, m.SparkRayTimeoutError))
        self.assertTrue(issubclass(m.SparkRayUploadError, m.SparkRayApiError))
        self.assertTrue(issubclass(m.SparkRayModelUnavailableError, m.SparkRayPermissionError))
        self.assertTrue(issubclass(m.SparkRayEmailNotVerifiedError, m.SparkRayPermissionError))
        self.assertTrue(issubclass(m.SparkRayConcurrencyLimitError, m.SparkRayRateLimitError))
        self.assertTrue(issubclass(m.SparkRayPricingUnavailableError, m.SparkRayServerError))
        self.assertTrue(issubclass(m.SparkRayStreamInterruptedError, m.SparkRayStreamError))
        self.assertTrue(issubclass(m.SparkRayQuoteUnusableError, m.SparkRaySpendGuardError))
        self.assertTrue(issubclass(m.SparkRayBudgetExceededError, m.SparkRaySpendGuardError))

    def test_the_package_exports_every_public_name(self):
        import sparkray

        for name in sparkray.__all__:
            self.assertTrue(hasattr(sparkray, name), name)
        self.assertEqual(sparkray.__version__, "0.2.2")


if __name__ == "__main__":
    unittest.main()
