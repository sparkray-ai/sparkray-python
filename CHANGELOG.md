# Changelog

## Unreleased

### Added

- Every error of a paid create carries `idempotency_key` (also a generated one) and `outcome_unknown`. Once the task exists, every error raised by `run`, including a cancellation and `KeyboardInterrupt`, carries `task_id`.
- Errors of the paid `enhance_prompt` carry `idempotency_key` and `outcome_unknown`, and say what the same key returns.
- `run_batch` errors carry `results` and `rows` (one `BatchRow` per row with `status`, `task_id` and `error`). `resume=` takes those rows back, or their `to_dict()` form, and continues without paying again for rows that have a task. `retry_failed=True` creates a new paid task for rows whose task failed, at most one per row and call. Corrected and added rows are found again by their content, also when `resume` has the rows of an older error. A `resume` with a gap, a repeated row or more rows than the batch raises `ValueError` before anything is sent. When a row with no clear answer is sent again and SparkRay refuses it with 400 or 413, the row has no task and can be corrected. A 400 from a proxy in between proves nothing and leaves the row `unknown`.
- `SparkRayEmailNotVerifiedError` and `SparkRayModelUnavailableError`, both subclasses of `SparkRayPermissionError`.
- `reason` on errors of the `/v1` endpoints as well, for example `PRICE_CHANGED`, `IDEMPOTENCY_CONFLICT`, `MODEL_NOT_AVAILABLE`, `IP_NOT_ALLOWED` or `UNSUPPORTED_PARAMETER`. Errors are classified by it first, and answers without one are read as before. `ERROR_REASONS` has the new values.
- `recovery` of a 413 and of an unsupported parameter says what to change.

### Changed

- After a price change, `run_batch(resume=...)` creates the row under a new idempotency key, because the refused one may be used up. `rows` already carry the new key. A row whose create also got no answer stays `unknown` with its old key. `resume` sends that one again first, and moves on to a new key only when that request was sent at least a minute after the lost one and there is no task. Rows saved without `unanswered_at` wait a minute as well.
- A failed row no longer stops the rest of `run_batch`. Errors that would hit every row still stop new creates. The error of the first failed row is still the one raised, after the other rows are done.
- Creating a task waits up to 40 seconds by default instead of 30, and `enhance_prompt` up to 50. An explicit `request_timeout_seconds` still applies to every request.
- `task_id` on a failed create now only names a task that exists. The ID of a task the server refused is no longer reported there.

### Fixed

- A low balance raises `SparkRayInsufficientBalanceError` again when creating a task: 402 responses are read by their code instead of their wording.
- An unverified email address and a model the account cannot use are no longer reported as a missing key permission.
- A 413 never sets `outcome_unknown`: no task was created, also when an earlier attempt of the same call got no clear answer.
- When an attempt got no clear answer and the next one is refused because the key belongs to a different request or the model is not available, the error says to look for the task instead of sending the request again.
- A price change after an attempt without a clear answer keeps `outcome_unknown` and says to look for the task before using a new key.
- An `enhance_prompt` key that belongs to another rewrite raises `SparkRayIdempotencyConflictError` and no longer advises to wait and send it again.

## 0.2.2 — 2026-12-27

### Added

- Added `CITATION.cff` software citation metadata (`cff-version: 1.2.0`) for reproducible academic and engineering citations and Zenodo DOI archiving.
- Added Read the Docs (`mkdocs.yml` and `.readthedocs.yaml`) API and user documentation site.

## 0.2.1 — 2026-12-26

### Changed

- Hardened sync and async `wait_for_terminal`: disabled nested `get_task` retries, raised default progressive backoff cap to 20 s with post-clamp jitter, honored `Retry-After` (delta-seconds and HTTP-date, +0..20% jitter) and `X-SparkRay-Poll-After-Ms` hints while respecting explicit caller intervals, handled transient HTML 502/503/504 responses, and capped the final sleep before deadline.
- Replaced per-request `urllib` connections with a thread-safe stdlib `http.client` persistent connection pool with proxy (`HTTP(S)_PROXY`/`NO_PROXY`) support, gzip decompression with 8 MiB cap, fork-safe socket resets, chunked streaming `upload_file`, and a dedicated bounded `ThreadPoolExecutor` in `AsyncSparkRayClient`.
- Replaced chunk-barrier batching in sync and async `run_batch` with a sliding concurrency worker pool preserving manifest order and error semantics.

### Fixed

- Avoided blocking the `asyncio` event loop in `AsyncSparkRayClient.aclose()`, propagated `contextvars` into executor calls, ignored unsupported non-HTTP(S) schemes on `ALL_PROXY` fallback while redacting proxy credentials from errors, checked gzip EOF while preserving non-2xx status codes on corrupt gzip bodies, and drained all completed futures before submitting in sync `run_batch`.

## 0.2.0 — 2026-12-21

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
