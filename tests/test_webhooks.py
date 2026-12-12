"""Webhook signature verification: ``v1=hex(HMAC-SHA256(secret, "<timestamp>.<raw body>"))``."""

from __future__ import annotations

import hashlib
import hmac
import importlib.util
import pathlib
import sys
import unittest

MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_webhooks_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
client_module = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = client_module
SPEC.loader.exec_module(client_module)

SECRET = "whsec_test_0000"
OLD_SECRET = "whsec_test_old"
TIMESTAMP = "1797069600"
NOW = 1797069610.0
BODY = (
    b'{"event":"task.succeeded","taskId":"sr_1","model":"m/x/y","state":"succeeded",'
    b'"settled":true,"cost":"0.05","createdAt":"2026-12-12T10:00:00Z"}'
)
# Fixed vectors, computed once with an independent HMAC implementation. If the message layout
# ("<timestamp>.<body>"), the hex encoding or the prefix drifts, these go red.
SIGNATURE = "v1=02ea807bf86a7ce998a82fd5f8ba0322570829a88f06d910c6da69a0ba2f5c0e"
OLD_SIGNATURE = "v1=1cc36990f164f242f48044bdbccba089b67b0a0025464c53d4fd2c9582a3855e"


def sign(body: bytes, secret: str = SECRET, timestamp: str = TIMESTAMP) -> str:
    """The contract formula, written out without calling the code under test."""
    digest = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256)
    return "v1=" + digest.hexdigest()


def headers(signature: str = SIGNATURE, **extra: str) -> dict[str, str]:
    found = {
        "X-SparkRay-Event": "task.succeeded",
        "X-SparkRay-Delivery": "whd_1",
        "X-SparkRay-Timestamp": TIMESTAMP,
        "X-SparkRay-Signature": signature,
        "User-Agent": "SparkRay-Webhooks/1.0",
    }
    found.update(extra)
    return found


def verify(**overrides):
    arguments = {"raw_body": BODY, "secret": SECRET, "headers": headers(), "now": lambda: NOW}
    arguments.update(overrides)
    return client_module.verify_webhook(**arguments)


class SignatureTests(unittest.TestCase):
    def test_signature_matches_the_contract_formula_and_the_fixed_vector(self):
        computed = client_module.compute_webhook_signature(TIMESTAMP, BODY, SECRET)
        self.assertEqual(computed, sign(BODY))
        self.assertEqual(computed, SIGNATURE)
        self.assertEqual(sign(BODY, OLD_SECRET), OLD_SIGNATURE)
        # An int timestamp signs the same string.
        self.assertEqual(
            client_module.compute_webhook_signature(int(TIMESTAMP), BODY, SECRET), SIGNATURE
        )

    def test_a_valid_delivery_returns_the_parsed_payload_and_delivery_id(self):
        verified = verify()
        self.assertEqual(verified["event"], "task.succeeded")
        self.assertEqual(verified["task_id"], "sr_1")
        self.assertEqual(verified["delivery_id"], "whd_1")
        self.assertEqual(verified["timestamp"], int(TIMESTAMP))
        self.assertEqual(verified["payload"]["cost"], "0.05")

    def test_header_names_are_matched_without_regard_to_case(self):
        lowered = {key.lower(): value for key, value in headers().items()}
        self.assertEqual(verify(headers=lowered)["task_id"], "sr_1")

    def test_values_can_be_passed_without_a_header_mapping(self):
        verified = verify(headers=None, signature=SIGNATURE, timestamp=TIMESTAMP)
        self.assertEqual(verified["task_id"], "sr_1")
        self.assertIsNone(verified["delivery_id"])

    def test_bytearray_and_memoryview_bodies_are_accepted(self):
        self.assertEqual(verify(raw_body=bytearray(BODY))["task_id"], "sr_1")
        self.assertEqual(verify(raw_body=memoryview(BODY))["task_id"], "sr_1")


class RotationTests(unittest.TestCase):
    def test_either_signature_header_may_match_during_a_rotation(self):
        # Receiver still on the old secret: the current header fails, the previous one matches.
        rotating = headers(SIGNATURE, **{"X-SparkRay-Previous-Signature": OLD_SIGNATURE})
        self.assertEqual(verify(secret=OLD_SECRET, headers=rotating)["task_id"], "sr_1")
        # Receiver already on the new secret.
        self.assertEqual(verify(secret=SECRET, headers=rotating)["task_id"], "sr_1")
        # Neither matches a third secret.
        with self.assertRaises(client_module.SparkRayWebhookError) as raised:
            verify(secret="whsec_test_other", headers=rotating)
        self.assertEqual(raised.exception.reason, "invalid_signature")

    def test_the_previous_signature_alone_is_enough(self):
        only_previous = headers(**{"X-SparkRay-Previous-Signature": OLD_SIGNATURE})
        del only_previous["X-SparkRay-Signature"]
        self.assertEqual(verify(secret=OLD_SECRET, headers=only_previous)["task_id"], "sr_1")


class RejectionTests(unittest.TestCase):
    def test_tampered_body_and_wrong_secret_are_rejected(self):
        for overrides in (
            {"raw_body": BODY.replace(b'"sr_1"', b'"sr_2"')},
            {"secret": "whsec_test_wrong"},
            {"headers": headers("v1=" + "0" * 64)},
            # Upper-case hex of a WRONG digest still fails.
            {"headers": headers("v1=" + "A" * 64)},
        ):
            with self.subTest(overrides=list(overrides)), \
                    self.assertRaises(client_module.SparkRayWebhookError) as raised:
                verify(**overrides)
            self.assertEqual(raised.exception.reason, "invalid_signature")

    def test_the_signature_covers_the_raw_bytes_not_the_parsed_json(self):
        reformatted = b'{"event": "task.succeeded", "taskId": "sr_1"}'
        with self.assertRaises(client_module.SparkRayWebhookError) as raised:
            verify(raw_body=reformatted)
        self.assertEqual(raised.exception.reason, "invalid_signature")
        with self.assertRaises(client_module.SparkRayWebhookError) as raised:
            verify(raw_body={"event": "task.succeeded"})
        self.assertEqual(raised.exception.reason, "invalid_body")

    def test_stale_and_future_timestamps_are_rejected_after_the_signature(self):
        for now in (int(TIMESTAMP) + 301, int(TIMESTAMP) - 301):
            with self.subTest(now=now), \
                    self.assertRaises(client_module.SparkRayWebhookError) as raised:
                verify(now=lambda _now=now: _now)
            self.assertEqual(raised.exception.reason, "stale_timestamp")
        # Within the default 300 s tolerance in both directions.
        self.assertEqual(verify(now=lambda: int(TIMESTAMP) + 300)["task_id"], "sr_1")
        self.assertEqual(verify(now=lambda: int(TIMESTAMP) - 300)["task_id"], "sr_1")
        # A custom tolerance.
        with self.assertRaises(client_module.SparkRayWebhookError):
            verify(tolerance_seconds=5)
        # A bad signature on a stale delivery is reported as a signature failure: an
        # unauthenticated body decides nothing, not even whether it is too old.
        with self.assertRaises(client_module.SparkRayWebhookError) as raised:
            verify(headers=headers("v1=" + "0" * 64), now=lambda: int(TIMESTAMP) + 9999)
        self.assertEqual(raised.exception.reason, "invalid_signature")

    def test_malformed_deliveries_have_their_own_reasons(self):
        no_signature = headers()
        del no_signature["X-SparkRay-Signature"]
        not_json = b"{not json"
        array = b'["array"]'
        for overrides, reason in (
            ({"headers": headers(**{"X-SparkRay-Timestamp": "not-a-number"})},
             "invalid_timestamp"),
            ({"headers": headers(**{"X-SparkRay-Timestamp": "-5"})}, "invalid_timestamp"),
            ({"headers": no_signature}, "missing_signature"),
            ({"headers": headers("sha256=abc")}, "missing_signature"),
            ({"secret": "  "}, "invalid_secret"),
            ({"raw_body": not_json, "headers": headers(sign(not_json))}, "invalid_json"),
            ({"raw_body": array, "headers": headers(sign(array))}, "invalid_payload"),
            ({"max_body_bytes": 4}, "body_too_large"),
        ):
            with self.subTest(reason=reason):
                with self.assertRaises(client_module.SparkRayWebhookError) as raised:
                    verify(**overrides)
                self.assertEqual(raised.exception.reason, reason)

    def test_the_test_event_verifies_and_has_no_task_id(self):
        body = b'{"event":"webhook.test","test":true,"version":1}'
        verified = verify(raw_body=body, headers=headers(
            sign(body), **{"X-SparkRay-Event": "webhook.test"}))
        self.assertEqual(verified["event"], "webhook.test")
        self.assertIsNone(verified["task_id"])
        self.assertEqual(
            client_module.WEBHOOK_EVENTS,
            frozenset({"task.succeeded", "task.failed", "webhook.test"}),
        )

    def test_comparison_is_constant_time(self):
        # The implementation must use hmac.compare_digest; a == comparison leaks timing.
        source = MODULE_PATH.read_text(encoding="utf-8")
        start = source.index("def verify_webhook(")
        body = source[start:source.index("\n# ── Streams", start)]
        self.assertIn("hmac.compare_digest", body)


if __name__ == "__main__":
    unittest.main()
