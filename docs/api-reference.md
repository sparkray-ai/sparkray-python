# API Reference

Complete Python SDK reference for `sparkray` (v0.2.2). For REST and OpenAI-compatible HTTP endpoint schemas, see **[sparkray.ai/docs](https://sparkray.ai/docs)** and the [SparkRay Homepage](https://sparkray.ai).

## Clients

### `SparkRayClient` and `AsyncSparkRayClient`

```python
SparkRayClient(
    api_key: str | None = None,              # defaults to $SPARKRAY_API_KEY
    *,
    base_url: str = "https://api.sparkray.ai",
    request_timeout_seconds: float | None = None,  # None: 30 s, 40 s to create a task, 50 s to enhance
    upload_timeout_seconds: float = 600.0,
    stream_timeout_seconds: float = 300.0,
    wait_timeout_seconds: float | None = None,
    max_retries: int = 2,
)
```

Both clients support context-manager usage (`with SparkRayClient() as client:` and `async with AsyncSparkRayClient() as client:`) and expose `client.close()` / `await client.close()`.

### Model catalog (free, read-only)

| Method | Description |
| --- | --- |
| `list_model_ids()` | Return `{"object": "list", "data": [...]}` of available model IDs. |
| `list_models(modality=..., provider=..., task=..., search=..., include_schema=..., include_examples=...)` | Return the model catalog with USD pricing metadata. |
| `get_model(model)` | Return one model's full `inputSchema`, examples, and USD pricing detail. |

### Quotes, tasks, and streaming

| Method | Description |
| --- | --- |
| `quote_task(model=..., input_data=...)` | Price a task in USD without creating it or reserving funds. |
| `run(model=..., input_data=..., max_cost_usd=..., idempotency_key=..., webhook_url=..., wait=True, timeout_seconds=...)` | Guarded paid run: quote, enforce `max_cost_usd`, create with `expected_cost`, and wait until terminal. |
| `run_batch(rows, max_total_cost_usd=..., concurrency=4, batch_id="", retry_failed=False, resume=None)` | Quote all rows, check combined worst-case USD cost, then create and wait in manifest order. Errors carry `results` and `rows`; `resume=error.rows` continues without paying again. |
| `create_task(model=..., input_data=..., idempotency_key=..., expected_cost=..., webhook_url=...)` | Create one asynchronous paid task; returns `taskId`, `state`, and `estimatedCost`. |
| `get_task(task_id, timeout_seconds=...)` | Fetch the authoritative task record (`cost` is reserved until `settled` is `True`). |
| `wait_for_terminal(task_id, timeout_seconds=..., raise_on_failure=False, interval=..., max_interval=...)` | Poll until `is_terminal(task)` is `True` (keeps polling while `review_pending`). |
| `list_tasks(from_date=..., to_date=..., state=..., model=..., task_id=..., q=..., limit=..., cursor=...)` | Return one page of tasks created by this key, newest first. |
| `iter_tasks(...)` | Yield every matching task across pages (`async for` on `AsyncSparkRayClient`). |
| `retry_task(task_id, idempotency_key=..., expected_cost=...)` | Create a new paid task from a retained request. |
| `purge_task(task_id)` | Permanently delete a settled task's inputs and outputs while retaining billing records. |
| `create_download_url(task_id, key=..., download=...)` | Mint a fresh short-lived download URL `{key, url, expiresAt}`. |
| `download_outputs(task, directory)` | Download available output assets locally without overwriting existing files. |
| `stream(model=..., input_data=...)` | Open a `SparkRayStream` / `AsyncSparkRayStream` context manager for streamed chat completions. |
| `enhance_prompt(prompt, task_type=..., approach=..., look=..., model=..., locale=..., language=..., direction=..., idempotency_key=...)` | Billable prompt rewrite returning an `EnhancedPrompt`. Errors carry `idempotency_key` and `outcome_unknown`. |

### Files, assets, and account

| Method | Description |
| --- | --- |
| `upload_file(path, content_type=...)` | Stream a local file from disk, upload via presigned ticket, and commit (`sparkray://f/...`). |
| `upload_bytes(data, content_type=...)` | Upload raw bytes and commit (`sparkray://f/...`). |
| `create_upload_url(content_type=..., byte_count=...)` | Request a presigned upload ticket for an exact byte length. |
| `commit_file(file_id)` | Finalize an upload and return its `sparkray://f/...` URI. |
| `import_file(url, token=...)` | Import a remote weights file by URL. |
| `assets.list(...)` / `assets.iter_all(...)` | List or iterate saved library assets (`sparkray://a/...`). |
| `assets.create(source=..., task_id=..., key=..., file_id=..., name=..., idempotency_key=...)` | Persist an upload or task output into the Asset Library. |
| `assets.get(asset_id)` / `assets.update(...)` / `assets.delete(asset_id)` | Read, rename/favorite/tag, or delete a saved asset. |
| `assets.upload_file(path, name=..., content_type=...)` | Upload a local file and persist it directly into the Asset Library. |
| `get_assets_usage()` | Return Asset Library storage usage (`AssetsUsage`). |
| `list_asset_entities(kind=..., cursor=..., limit=...)` | List structured asset entities such as characters (`AssetEntityList`). |
| `get_asset_entity(entity_id)` | Return one asset entity with ordered references (`AssetEntity`). |
| `get_balance()` | Return `{balance, available, held, currency}` in decimal USD strings. |
| `get_usage(from_date=..., to_date=..., model=..., state=..., origin=...)` | Return UTC-bounded call counts and `totalSpend` in USD. |

## Module-level helpers

| Function | Signature / Behavior |
| --- | --- |
| `check_quote` | `check_quote(quote, max_cost_usd=None) -> QuoteCheck` — validate quote usability and budget ceiling. |
| `parse_usd` | `parse_usd(value) -> Decimal | None` — parse a finite decimal USD amount safely. |
| `output_urls` | `output_urls(task) -> list[str]` — deduplicated output URLs in order. |
| `output_assets` | `output_assets(task) -> list[dict]` — objects from `output.assets`, or `[]`. |
| `output_text` | `output_text(task) -> str | None` — text result of a finished task, or `None`. |
| `output_transcript` | `output_transcript(task) -> dict | None` — structured speech-to-text transcript, or `None`. |
| `is_terminal` | `is_terminal(task) -> bool` — `True` once a task will no longer transition. |
| `is_review_pending` | `is_review_pending(task) -> bool` — `True` while a submission is undergoing review. |
| `verify_webhook` | `verify_webhook(raw_body=..., secret=..., headers=..., tolerance_seconds=300) -> dict` — verify HMAC-SHA256 signature and timestamp, returning the parsed payload. |
| `compute_webhook_signature` | `compute_webhook_signature(timestamp, raw_body, secret) -> str` — compute `v1=<hex>`. |
