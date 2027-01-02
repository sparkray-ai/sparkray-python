<div align="center">

# sparkray

**Official Python SDK for [SparkRay](https://sparkray.ai)** — image, video, audio and text models behind one API.

[Get a key](https://sparkray.ai) · [Models](https://sparkray.ai/models) · [Docs](https://sparkray.ai/docs) · [Status](https://status.sparkray.ai)

</div>

---

SparkRay runs image, video, audio and text models behind one API, billed in USD, pay as you go.
This package is a typed client for it: quote a task for free, run it with a spend ceiling, wait for
the result, stream text, upload files, keep assets, and verify webhooks. Sync and async clients
behave the same. Python 3.11+, standard library only.

## Install

The package is not on PyPI yet. Install it from the source repository:

```bash
pip install "git+https://github.com/sparkray-ai/sparkray-python.git"
```

or work from a clone:

```bash
git clone https://github.com/sparkray-ai/sparkray-python.git
cd sparkray-python
pip install -e .
```

After the first registry release, `pip install sparkray` will work too.

Create a key in the SparkRay Console and export it; the client reads it from the environment:

```bash
export SPARKRAY_API_KEY="sk-sr-..."
```

## 1. Check the connection (free, read-only)

Listing model IDs needs no key permission and costs nothing.

```python
from sparkray import SparkRayClient

client = SparkRayClient()  # reads SPARKRAY_API_KEY
models = client.list_model_ids()
for model in models["data"][:10]:
    print(model["id"])
```

`python examples/check_connection.py` does the same from a clone.

## 2. Quote (free, reserves nothing)

Pick a model ID from the list. Each model has its own `input` fields: read them from the model's
`inputSchema` (`client.get_model(model_id)`).

```python
from sparkray import check_quote

MODEL = "publisher/model/text-to-image"  # replace with an ID printed in step 1
input_data = {"prompt": "a lighthouse at dusk"}  # fields follow the model's inputSchema

quote = client.quote_task(model=MODEL, input_data=input_data)
check = check_quote(quote, max_cost_usd="0.50")
print("would reserve", quote["amountUsd"], "USD; worst case", check.worst_case_usd, "USD")
```

A quote is an estimate for this exact input, not a locked price. `amountUsd` is what a create would
reserve; some models also return `maxAmountUsd`, the worst case. `check_quote` raises
`SparkRayQuoteUnusableError` when the quote carries no usable amount, and
`SparkRayBudgetExceededError` when the worst case is above your ceiling.

`python examples/quote.py MODEL_ID` quotes from a clone.

## 3. Run it (paid)

`run` quotes, checks the quote against `max_cost_usd`, creates the task with `expectedCost` set to
the quoted amount, and waits for the result. If the price rises between the quote and the create,
the server refuses and `SparkRayPriceChangedError` is raised. The refused request is not charged, and
nothing is resubmitted.

```python
from sparkray import output_urls

task = client.run(model=MODEL, input_data=input_data, max_cost_usd="0.50")
print(task["state"], task["cost"], "USD", "charged" if task["settled"] else "reserved")
for url in output_urls(task):
    print(url)
```

`python examples/guarded_run.py MODEL_ID --max-cost 0.50` shows the quote and stops; add
`--yes-spend` to create the task.

The same flow, step by step:

```python
import uuid

key = str(uuid.uuid4())  # one key per logical create; keep it until you know the outcome
created = client.create_task(
    model=MODEL,
    input_data=input_data,
    idempotency_key=key,
    expected_cost=quote["amountUsd"],
)
task = client.wait_for_terminal(created["taskId"], raise_on_failure=True)
```

`create_task` answers as soon as the task is accepted; `estimatedCost` is the amount reserved, not
the final charge. A task's `cost` is the reservation while `settled` is false and the final charge
once it is true.

## 4. Results

Outputs are model-specific JSON. Read them through the helpers instead of indexing `output`:

```python
from sparkray import output_assets, output_text

print(output_text(task))          # a text answer, or None
for asset in output_assets(task):  # objects of output.assets, or []
    print(asset.get("key"), asset.get("url"))
link = client.create_download_url(task["taskId"])  # a fresh short-lived link to the first output
```

Output URLs are short-lived: show or download them, never store them. "Terminal" and "downloadable"
are separate facts: a finished task's outputs may already be expired or purged (`contentState`).
`purge_task(task_id)` permanently removes a finished task's inputs and outputs; billing records stay.
There is no cancel.

## 5. Errors and retries

Every API failure raises a subclass of `SparkRayApiError` with `status`, `code`, `type`,
`message`, `reason`, `request_id` and `retry_after_seconds`, whichever dialect the endpoint uses.
Quote `request_id` to support. Branch on the class:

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
    print("the price went up:", error.recovery)
except SparkRayInsufficientBalanceError as error:
    print("add funds:", error.recovery)
except SparkRayMissingCapabilityError as error:
    print(error.recovery)  # names the permission the key lacks
except SparkRayWaitTimeoutError as error:
    # The task keeps running and is billed normally. Resume; never resubmit.
    task = client.wait_for_terminal(error.task_id)
```

Every error of a paid create also says how to recover without paying twice:

- `error.task_id`: the task exists and is billed normally. Fetch it with `wait_for_terminal`; never
  resubmit. Once `run` has created the task, every error carries it, including a lost permission, a
  network failure, a cancellation and `KeyboardInterrupt`.
- `error.idempotency_key`: the key the create was sent under, including a generated one.
- `error.outcome_unknown`: no clear answer came back, so the task may exist. Send the identical
  request again (same input and `expected_cost`) under `error.idempotency_key`: an existing task is
  returned instead of a second paid one.

`asyncio.wait_for` and `asyncio.timeout` raise a plain `TimeoutError` without these attributes. They
are on its `__cause__`, the cancellation that reached the client: `error.__cause__.task_id`. The
task keeps running. Prefer `timeout_seconds` on `run` and `wait_for_terminal`, whose error carries
them directly.

| Class | When |
| --- | --- |
| `SparkRayAuthenticationError` | 401: missing, unknown, revoked or expired key |
| `SparkRayMissingCapabilityError`, `SparkRayModelNotAllowedError`, `SparkRayIpNotAllowedError` | 403: the key lacks a permission, may not run that model, or does not accept this IP |
| `SparkRayModelUnavailableError`, `SparkRayEmailNotVerifiedError` | 403: this account cannot use that model, or must verify its email before uploading or importing. Changing the key does not help |
| `SparkRayInsufficientBalanceError`, `SparkRaySpendCapExceededError` | 402 |
| `SparkRayNotFoundError` | 404, including a task created by another key |
| `SparkRayPriceChangedError`, `SparkRayIdempotencyConflictError`, `SparkRayConflictError` | 409 |
| `SparkRayGoneError` | 410: the output is no longer available |
| `SparkRayRateLimitError`, `SparkRayConcurrencyLimitError` | 429; the second means too many active tasks |
| `SparkRayServerError`, `SparkRayPricingUnavailableError` | 5xx; the second is a 503 on pricing |
| `SparkRayConnectionError`, `SparkRayTimeoutError` | no response, or a local timeout |
| `SparkRayQuoteUnusableError`, `SparkRayBudgetExceededError` | the spend guard refused locally; nothing was sent |
| `SparkRayWaitTimeoutError` | waiting ran out of time; carries `task_id` |
| `SparkRayTaskFailedError` | a task ended `failed`, `expired` or `canceled` (with `raise_on_failure` or `run`) |
| `SparkRayStreamError`, `SparkRayStreamInterruptedError` | a stream failed after it started |
| `SparkRayWebhookError` | a delivery failed verification; `reason` says why |

Automatic retries are bounded (2 by default, `max_retries=`), with exponential backoff and jitter.
Reads, quotes, purges and creates are retried on network errors, 429 and 5xx; other 4xx never are.
A create is retried only under its idempotency key, so a retry returns the original task instead of
a second one. A request and its retries share 30 seconds, 40 when creating a task or 50 for
`enhance_prompt`; `request_timeout_seconds=` replaces all three. A `Retry-After` is honoured; one
longer than 60 seconds is raised instead of slept through. Too many active tasks is raised at once:
it clears when a running task finishes. Streams are never retried, because a retry is a second paid
request.

While a task's `errorCode` is `review_pending` (and it is not terminal), the submission is being
verified: the task exists, so keep polling and never resubmit. `wait_for_terminal` does that.

## 6. Webhooks

Pass `webhook_url` (public HTTPS) to `create_task` or `run` to receive `task.succeeded` /
`task.failed`. Verify every delivery against the raw request body before acting on it:

```python
import os

from sparkray import SparkRayWebhookError, verify_webhook

seen_deliveries = set()


def handle_webhook(raw_body: bytes, headers: dict[str, str]) -> int:
    try:
        delivery = verify_webhook(
            raw_body=raw_body,  # the exact bytes received, before any JSON parsing
            headers=headers,
            secret=os.environ["SPARKRAY_WEBHOOK_SECRET"],
        )
    except SparkRayWebhookError:
        return 400
    if delivery["delivery_id"] in seen_deliveries:  # deliveries may repeat
        return 200
    seen_deliveries.add(delivery["delivery_id"])
    print(delivery["event"], delivery["task_id"])
    return 200
```

`verify_webhook` checks `X-SparkRay-Signature: v1=<hex>` (HMAC-SHA256 of
`"<X-SparkRay-Timestamp>.<raw body>"`) in constant time, also accepts
`X-SparkRay-Previous-Signature` during a secret rotation, and rejects timestamps more than 300
seconds away. Answer 2xx fast and treat the webhook as a hint: `get_task` returns the authoritative
record. `examples/webhook_receiver.py` is a complete standard-library receiver.

## 7. Spend safety

- Quote first; it is free and reserves nothing. Run paid work through `run(max_cost_usd=...)` or send
  the quoted `amountUsd` as `expected_cost`.
- No usable quote means no task: a missing, empty, zero or malformed amount fails closed, and so
  does a quote that could not be fetched (`SparkRayPricingUnavailableError`).
- A price change is never accepted for you. Quote again, decide, and create with a new idempotency
  key (the old one may be used up). If `error.outcome_unknown` is set, an earlier attempt got no
  answer and may have created the task: wait a minute and send the identical request once more with
  the same key, or look for the task with `list_tasks`. Use a new key only if there is no task.
- Keep one idempotency key per logical create and reuse it for every resend of that create,
  including after a timeout. A fresh key turns an unknown outcome into a second paid task.
- Amounts are decimal strings; compare them with `decimal.Decimal` (`parse_usd`), never floats.
- A task that succeeds is charged even if the result disappoints.

## More of the API

Both clients support `get_assets_usage()`, `list_asset_entities(kind="character", cursor=cursor)`
and `get_asset_entity(entity_id)`. Follow `nextCursor` until absent and use each reference's
`uri` in the order returned in `assets`. For a paid rewrite use
`enhance_prompt(prompt, task_type="text-to-image", approach="expand", look="anime")`.
Before rewriting, check `GET /console/v1/catalog/prompt-enhance` and approve the current
`maxCostUsd` reservation. Generation is a separate paid request. A failed call carries
`error.idempotency_key` too. When `error.outcome_unknown` is set, send the same request again under
that key: a finished rewrite is returned without a second charge. A 409 then means that the first
request is still running or ended without a charge. Use a key for one prompt only.

```python
# Text, streamed as chat-completion chunks.
with client.stream(model="publisher/model/chat", input_data={
    "messages": [{"role": "user", "content": "Say hello"}],
}) as stream:
    for chunk in stream:
        pass
    print(stream.text)

# Upload a local file; put its uri into the model input field that takes a file.
uploaded = client.upload_file("photo.png")
print(uploaded["uri"])  # sparkray://f/..., valid for at most 24 hours

# Keep it in the asset library for later requests.
saved = client.assets.create(source="upload", file_id=uploaded["fileId"], name="Reference")
print(saved["uri"])  # sparkray://a/..., works until the asset is deleted

# Your tasks, newest first, across pages; balance and usage in USD.
for listed in client.iter_tasks(state=["succeeded", "failed"], limit=50):
    print(listed["taskId"], listed["state"], listed["cost"])
print(client.get_balance()["available"])
print(client.get_usage(from_date="2026-12-01")["totalSpend"])
```

Each call needs the matching key permission: `run_models` (quote, create, retry, stream, upload),
`read_tasks` (read, list, download links), `purge_tasks`, `read_balance`, `read_usage`,
`read_assets` and `manage_assets`. A key only sees the tasks it created.

The async client has the same methods:

```python
import asyncio

from sparkray import AsyncSparkRayClient


async def main() -> None:
    async with AsyncSparkRayClient() as client:
        models = await client.list_model_ids()
        print(len(models["data"]), "models")
        async for listed in client.iter_tasks(limit=20):
            print(listed["taskId"])


asyncio.run(main())
```

Text models are also reachable through OpenAI-compatible endpoints under
`https://api.sparkray.ai/v1` (chat completions, responses, messages, embeddings, speech, images,
videos) with the same key.

Never ship a key inside a browser, mobile or desktop app; call SparkRay from your server.

## Troubleshooting

- **`SparkRayAuthenticationError`**: `SPARKRAY_API_KEY` is missing, mistyped, revoked or expired.
- **`SparkRayMissingCapabilityError`**: the key lacks the permission named in the message; grant it
  in the Console. Adding funds does not help.
- **`SparkRayEmailNotVerifiedError`**: verify the account's email address, then upload again.
- **`SparkRayModelUnavailableError`**: pick another model; no key of this account can run it.
- **`SparkRayNotFoundError` on a task you know exists**: it was created with a different key.
- **`SparkRayPriceChangedError`**: follow `error.recovery`. Normally: quote again, review the new
  price and use a new idempotency key.
- **`SparkRayConcurrencyLimitError`**: wait for a running task to finish.
- **`SparkRayWaitTimeoutError`**: the task is still running; call `wait_for_terminal(error.task_id)`.
- **`ValueError` before any request**: an argument failed a local check (empty ID, non-positive
  amount, plain `http` base URL outside localhost); the message names it.

## Links

- [Documentation](https://sparkray.ai/docs)
- [Source](https://github.com/sparkray-ai/sparkray-python)
- [Changelog](CHANGELOG.md)

---

<div align="center">
<sub>

Also available in [TypeScript](https://github.com/sparkray-ai/sparkray-sdk) · **Python** · [Go](https://github.com/sparkray-ai/sparkray-go) · [PHP](https://github.com/sparkray-ai/sparkray-php) · [Java](https://github.com/sparkray-ai/sparkray-java)

</sub>
</div>

## Local batches and downloads

Use `client.run_batch([{"model": model, "input": params}], max_total_cost_usd="1.25", concurrency=4)`
to quote every row and check the combined worst case before any paid create. Results follow
manifest order.

A row whose task fails, or whose own request is refused, does not stop the others. An error that
would hit every row (401, 402, 403, rate limit, network, 5xx) stops new creates, while rows already
accepted are finished. The error of the first failed row is raised at the end. It carries `results`
(one entry per row, `None` where there is no result) and `rows`, with each row's `status`, `task_id`
and `error`. Pass `rows` of the most recent error back as `resume` to continue:

```python
from sparkray import SparkRayError

rows = [{"model": MODEL, "input": {"prompt": text}} for text in ("a lighthouse", "a harbour")]
try:
    tasks = client.run_batch(rows, max_total_cost_usd="1.25", batch_id="set-1")
except SparkRayError as error:
    if error.rows is None:
        raise
    for row in error.rows:
        print(row.index, row.status, row.task_id, row.error)
    # Correct the rows that failed here; the others keep the tasks they already have.
    tasks = client.run_batch(
        rows, max_total_cost_usd="1.25", batch_id="set-1", resume=error.rows, retry_failed=True
    )
```

- Always pass all `rows` of the most recent error, unfiltered. A gap or a repeated row raises
  `ValueError` before anything is sent. Rows missing at the end cannot be told from added ones: they
  count as new and can be paid for again.
- Older `rows` do not know the tasks created since. A row that was corrected or added after them is
  still found by its content and not paid for twice, but a failed row that was redone since is
  reported as failed again.
- `resume` keeps every row that has a task, even after other rows were corrected or appended, and
  sends a row with no clear answer again exactly as before. If SparkRay refuses that with 400 or 413,
  the row has no task and can be corrected. A 400 from a proxy in between proves nothing and leaves the
  row `unknown`. A row that has a task and was changed is refused. After a price change `resume`
  creates the row under a new key. If its create also got no answer, the row is `unknown` instead:
  wait a minute before you continue, so that `resume` can tell whether there is a task. To continue
  in another process, save `[row.to_dict() for row in error.rows]` as JSON.
- `retry_failed=True` creates a new paid task for rows whose task failed, at most one per row and
  call. Without it they report the same failure again.
- `max_total_cost_usd` bounds the whole batch, including tasks kept from `resume`.
- Without `resume`, reuse the same rows and `batch_id` on replay. Changing either changes the
  idempotency keys and can pay for finished rows again, and so does replaying without `resume` after
  rows were corrected with it or continued after a price change.
- A replay without `resume` can end in `SparkRayIdempotencyConflictError` because the price changed
  since. Find the task of that row with `list_tasks`, set the row's `task_id`, and `status` to
  `"accepted"`, also if the task failed. Then pass the rows as `resume`, with `retry_failed=True` to
  create a failed one again.
- Keep every field of `to_dict()`. Without `unanswered_at`, a row that is `unknown` after a price change
  has to wait again each time. If `list_tasks` shows that there is no task, set its `status` to
  `"not_created"` to continue.
- `not_created` means that this call created no task for the row. A row that was refused with 401,
  402, 403 or 429, or never sent, can still have a task from an earlier run whose `rows` were not
  passed. When the call meets a task of such a run, those rows are `unknown` instead. Before you
  change a row like that, replay the unchanged batch or look for its task with `list_tasks`.

Use `client.download_outputs(task, "out")` to save available files without overwriting existing
ones. Await both calls on the async client.
