# Direct USD Metering & Spend Safety

[SparkRay](https://sparkray.ai) meters every model directly in **USD, pay-as-you-go**. The Python SDK builds fail-closed spend guards directly into the request lifecycle so automated workloads never exceed their budget. For full billing and key-scoping documentation, visit [sparkray.ai/docs](https://sparkray.ai/docs).

## How USD metering works

1. **Free quotes**: `client.quote_task(model=..., input_data=...)` prices your exact input without creating a task or reserving funds.
2. **Reservation on accept**: `create_task()` returns `estimatedCost` — the USD amount reserved while the task runs.
3. **Final settlement**: once `task["settled"]` is `True`, `task["cost"]` reflects the settled USD charge.
4. **Decimal strings**: all USD amounts (`amountUsd`, `maxAmountUsd`, `estimatedCost`, `cost`, `available`, `held`, `totalSpend`) are decimal strings. Convert them with `parse_usd()` (`decimal.Decimal`) rather than `float`.

## Fail-closed spend guards

`check_quote(quote, max_cost_usd=...)` inspects a quote and fails closed:

- Raises `SparkRayQuoteUnusableError` if the quote has no usable positive decimal amount.
- Raises `SparkRayBudgetExceededError` if the worst-case amount (`maxAmountUsd` when present, otherwise `amountUsd`) exceeds `max_cost_usd`.
- If the pricing service cannot produce a quote (`SparkRayPricingUnavailableError`), no task is created.

When `client.run()` creates a task, it passes `expected_cost=quote["amountUsd"]`. If the model price increases between the quote and task creation, the server rejects the request with HTTP 409 and the SDK raises `SparkRayPriceChangedError`. The refused request is not charged, and nothing is resubmitted.

## Idempotency guarantees

- Generate one `idempotency_key` (such as a UUIDv4) per logical paid task and keep reusing it across retries or timeouts until the outcome is known.
- Automatic client retries resend `create_task` only under its idempotency key, so a network retry returns the original task rather than creating a second paid task.
- A create that fails without a clear answer raises an error with `outcome_unknown=True` and the key it used in `error.idempotency_key`, also when the SDK generated it.
- If a price changes and you decide to accept the new quote, generate a new idempotency key: the old one may be used up. If the error has `outcome_unknown=True`, an earlier attempt got no answer and may have created the task. Wait a minute and send the identical request once more with the same key, or look for the task with `list_tasks`; use a new key only if there is no task.
- Streams (`client.stream()`) are never retried automatically because re-sending a stream would start a second paid request.

## Checking balance and usage

```python
balance = client.get_balance()
print("Available USD:", balance["available"], "Held USD:", balance["held"])

usage = client.get_usage(from_date="2026-12-01")
print("Total spend USD:", usage["totalSpend"])
```

## API key permissions

Each endpoint enforces granular API key capabilities configured in the [SparkRay Console](https://sparkray.ai):

| Capability | Operations |
| --- | --- |
| `run_models` | `quote_task`, `create_task`, `retry_task`, `run`, `run_batch`, `stream`, `upload_file`, `upload_bytes`, `import_file`, `enhance_prompt` |
| `read_tasks` | `get_task`, `list_tasks`, `iter_tasks`, `create_download_url`, `download_outputs` |
| `purge_tasks` | `purge_task` |
| `read_balance` | `get_balance` |
| `read_usage` | `get_usage` |
| `read_assets` | `assets.list`, `assets.get`, `assets.iter_all`, `get_assets_usage`, `list_asset_entities`, `get_asset_entity` |
| `manage_assets` | `assets.create`, `assets.update`, `assets.delete`, `assets.upload_file` |

Every API key only accesses tasks created by that key.

## Retention and purging

Output URLs returned by tasks are short-lived signed links — download or serve them immediately rather than storing the URL. Calling `client.purge_task(task_id)` permanently removes a settled task's inputs and outputs while preserving billing records.
