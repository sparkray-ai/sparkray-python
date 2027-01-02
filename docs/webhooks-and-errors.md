# Webhooks & Error Handling

Guide to verifying [SparkRay](https://sparkray.ai) webhook deliveries and handling SDK exceptions cleanly. Full platform documentation is available at [sparkray.ai/docs](https://sparkray.ai/docs).

## Webhook verification

Pass a public HTTPS `webhook_url` to `create_task()` or `run()` to receive `task.succeeded` and `task.failed` notifications. Always verify the raw request bytes before parsing JSON:

```python
import os
from sparkray import SparkRayWebhookError, verify_webhook

seen_deliveries: set[str] = set()


def handle_webhook(raw_body: bytes, headers: dict[str, str]) -> int:
    try:
        delivery = verify_webhook(
            raw_body=raw_body,
            headers=headers,
            secret=os.environ["SPARKRAY_WEBHOOK_SECRET"],
        )
    except SparkRayWebhookError:
        return 400
    if delivery["delivery_id"] in seen_deliveries:
        return 200
    seen_deliveries.add(delivery["delivery_id"])
    print(delivery["event"], delivery["task_id"])
    return 200
```

`verify_webhook()` validates:

- Constant-time HMAC-SHA256 of `"<X-SparkRay-Timestamp>.<raw body>"` against `X-SparkRay-Signature: v1=<hex>`.
- Secret rotation via `X-SparkRay-Previous-Signature`.
- Replay protection rejecting timestamps older or newer than `tolerance_seconds` (default `300` seconds).

Return a `2xx` response quickly and treat the webhook as a notification; call `client.get_task(task_id)` for the authoritative task state.

## Exception hierarchy

All API errors subclass `SparkRayApiError` and expose `status`, `code`, `type`, `message`, `reason`, `request_id`, and `retry_after_seconds`. Quote `request_id` when contacting support.

| Exception class | Condition |
| --- | --- |
| `SparkRayAuthenticationError` | HTTP 401 — missing, unknown, revoked, or expired API key |
| `SparkRayMissingCapabilityError` | HTTP 403 — API key lacks the required permission |
| `SparkRayModelNotAllowedError` | HTTP 403 — API key is not permitted to invoke the target model |
| `SparkRayIpNotAllowedError` | HTTP 403 — request source IP is not in the key's allowlist |
| `SparkRayModelUnavailableError` | HTTP 403 — this account cannot use the target model, whichever key it uses |
| `SparkRayEmailNotVerifiedError` | HTTP 403 — the account's email address must be verified before uploads and imports |
| `SparkRayInsufficientBalanceError` | HTTP 402 — insufficient available USD balance |
| `SparkRaySpendCapExceededError` | HTTP 402 — key or account spend cap reached |
| `SparkRayNotFoundError` | HTTP 404 — resource not found, or task created by a different key |
| `SparkRayPriceChangedError` | HTTP 409 — model price increased since quote; re-quote and use a new idempotency key, but with `outcome_unknown` check first whether the task exists (`error.recovery`) |
| `SparkRayIdempotencyConflictError` | HTTP 409 — idempotency key reused with a different request payload |
| `SparkRayConflictError` | HTTP 409 — other conflict |
| `SparkRayGoneError` | HTTP 410 — output expired or purged |
| `SparkRayRateLimitError` | HTTP 429 — request rate limit exceeded (check `retry_after_seconds`) |
| `SparkRayConcurrencyLimitError` | HTTP 429 — too many active tasks running concurrently |
| `SparkRayPricingUnavailableError` | HTTP 503 — pricing temporarily unavailable |
| `SparkRayServerError` | HTTP 5xx — server error |
| `SparkRayConnectionError` / `SparkRayTimeoutError` | Network failure or local timeout |
| `SparkRayQuoteUnusableError` / `SparkRayBudgetExceededError` | Local spend guard refused before sending a paid create |
| `SparkRayWaitTimeoutError` | Local wait budget expired; `error.task_id` keeps running — resume polling |
| `SparkRayTaskFailedError` | Task ended `failed`, `expired`, or `canceled` |
| `SparkRayStreamError` / `SparkRayStreamInterruptedError` | Stream terminated with an error after starting |
| `SparkRayWebhookError` | Webhook signature, timestamp, or payload check failed (`error.reason`) |

## Recovering a paid create

Errors raised by `create_task`, `retry_task`, `run` and `run_batch` carry what is needed to recover without paying twice:

| Attribute | Meaning |
| --- | --- |
| `task_id` | The task exists and is billed normally. Fetch it with `wait_for_terminal(error.task_id)`; never resubmit. |
| `idempotency_key` | The key the create was sent under, including a generated one. |
| `outcome_unknown` | `True` when no clear answer came back and the task may exist. Send the identical request again under `idempotency_key`; an existing task is returned instead of a second paid one. |

Cancellations (`asyncio.CancelledError`) and `KeyboardInterrupt` pass through unchanged and carry the same attributes. The `TimeoutError` of `asyncio.wait_for` or `asyncio.timeout` does not: read them from its `__cause__`, for example `error.__cause__.task_id`. The task keeps running.

`enhance_prompt` errors carry `idempotency_key` and `outcome_unknown` as well. The same request under the same key returns a finished rewrite without a second charge. It answers 409 while the first request is still running, and after one that ended without a charge: wait two minutes, send it again, and use a new key only if the answer is the same.

## Automatic retry policy

- Bounded to `max_retries=2` by default with exponential backoff and jitter.
- A request and its retries share 30 seconds, 40 when creating a task or 50 for `enhance_prompt`; `request_timeout_seconds` replaces all three.
- Retries network errors, HTTP 429, and HTTP 5xx for reads, quotes, purges, and idempotency-keyed creates; other 4xx responses are never retried.
- Honors `Retry-After` up to 60 seconds; longer delays raise immediately so callers stay in control.
- `SparkRayConcurrencyLimitError` raises immediately and clears once an active task finishes.
- Streams are never retried automatically.

## Troubleshooting

```python
from sparkray import (
    SparkRayInsufficientBalanceError,
    SparkRayMissingCapabilityError,
    SparkRayPriceChangedError,
    SparkRayWaitTimeoutError,
)

try:
    task = client.run(model=MODEL, input_data=input_data, max_cost_usd="0.50")
except SparkRayPriceChangedError as error:
    print("Price changed:", error.recovery)
except SparkRayInsufficientBalanceError as error:
    print("Add USD funds:", error.recovery)
except SparkRayMissingCapabilityError as error:
    print("Grant key permission:", error.recovery)
except SparkRayWaitTimeoutError as error:
    # Task is still running; resume polling rather than resubmitting.
    task = client.wait_for_terminal(error.task_id)
```
