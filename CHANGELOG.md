# Changelog

## 0.2.0 — Unreleased

### Added
- Sync and async `get_assets_usage`, `list_asset_entities`, `get_asset_entity` and paid `enhance_prompt`.
- Unified task endpoints by default: `create_task`, `get_task`, `list_tasks` and `purge_task` use
  `/v1/tasks`; `iter_tasks` follows `next_cursor` (generator, and async generator on the async client).
- `run(model=, input_data=, max_cost_usd=)`: quote, check, create with `expectedCost`, wait. Fails
  closed on an unusable quote and never resubmits after a price change.
- `check_quote`, `QuoteCheck` and `parse_usd`: the spend guard and decimal money handling.
- `stream()`: streamed text with typed errors before the stream, error events and interrupted streams
  (`SparkRayStream`, `AsyncSparkRayStream`).
- `list_model_ids()` (free connectivity check), `import_file()`, `output_urls()`, `is_review_pending()`.
- Typed exception hierarchy under `SparkRayError` for both response dialects, including
  `SparkRayMissingCapabilityError`, `SparkRayPriceChangedError`, `SparkRayIdempotencyConflictError`,
  `SparkRayConcurrencyLimitError`, `SparkRayPricingUnavailableError`, `SparkRayQuoteUnusableError`,
  `SparkRayBudgetExceededError`, `SparkRayWaitTimeoutError` (carries `task_id`),
  `SparkRayTaskFailedError`, `SparkRayStreamError` and `SparkRayStreamInterruptedError`.
- `assets.list` / `assets.iter_all` filter by `model` and `tag`; `assets.update` replaces `tags`.
- Async client methods for every sync method, with the same decisions (shared wait and run logic).
- `examples/`: connectivity check, quote, guarded paid run behind `--yes-spend`, webhook receiver.
- Tests that execute every README block and every example against a local fake of the API.

### Changed
- `API_BASE_URL` is the origin `https://api.sparkray.ai`; a base URL ending in `/api/v1` or `/v1` is
  reduced to the origin.
- `quote_task` returns the real quote fields (`amountUsd`, `amount`, `maxAmountUsd`, …).
- Webhook verification follows the current scheme: `X-SparkRay-Signature: v1=<hex>` over
  `"<timestamp>.<raw body>"`, the previous-signature header during a rotation, and a 300 s timestamp
  tolerance. `verify_webhook` takes `headers` (or the values) and no longer takes `payload_version`;
  `compute_webhook_signature(timestamp, raw_body, secret)` returns `v1=<hex>`.
- Retries: at most 2 by default, exponential backoff with jitter (0.5 s base, 8 s cap), `Retry-After`
  honoured up to 60 s. Creates retry only under their idempotency key; too many active tasks and
  streams are never retried.
- Waiting polls from 2 s up to 5 s, retries transient poll errors, and by default stops at the task's
  `deadlineAt` plus 60 s.
- `retry_task` accepts `expected_cost` and generates an idempotency key when none is given.
- Upload content types are no longer restricted locally; the server decides.
- `scripts/check_contract.py` checks the pinned contract offline by default; `--live` opts in to the
  download. `contracts/openapi.yaml` is the v2 contract.

### Removed
- `assets.characters` (`SparkRayAssetCharacters`) and `assets.usage()`. Use the new client methods above.
- `assets.create(source="url")`, `index=`, and the `collection_id`, `entity_id`, `cursor` and `limit`
  asset filters (the asset list is not paginated).
- `create_task(quote_id=, wait_seconds=, retention_seconds=)` and every quote-ID field.
- `max_upload_bytes` and the per-type upload size constants.
- Recovery texts for business codes the API does not send.

### Fixed
- README examples no longer index quote fields that do not exist.
