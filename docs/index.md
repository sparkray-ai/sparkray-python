# SparkRay Python SDK

Official Python client for **[SparkRay](https://sparkray.ai)** — image, video, audio, and text models behind one typed API, billed directly in USD pay-as-you-go.

!!! info "Canonical documentation"
    This site mirrors the Python SDK reference for [sparkray-ai/sparkray-python](https://github.com/sparkray-ai/sparkray-python). For the complete platform reference, model catalog, OpenAI-compatible endpoints, and console guides, see **[sparkray.ai/docs](https://sparkray.ai/docs)**.

## Key features

- **Zero runtime dependencies**: Python 3.11+ standard library only, avoiding dependency conflicts in production services.
- **Sync and async parity**: `SparkRayClient` and `AsyncSparkRayClient` expose matching methods and error classes.
- **Direct USD pay-as-you-go metering**: quote any request for free before running, enforce a local `max_cost_usd` ceiling, and verify prices with `expected_cost`.
- **Exact decimal accounting**: every monetary value is represented as a decimal USD string (`parse_usd` returns `decimal.Decimal`), never floating point.
- **End-to-end task workflow**: quote, create with idempotency keys, poll to terminal state, stream chat completions, upload local files, manage the asset library, run guarded local batches, and verify HMAC-SHA256 webhooks.
- **Typed surface**: ships `py.typed` for mypy and Pyright.

## Installation

Install from source or directly via Git:

```bash
pip install "git+https://github.com/sparkray-ai/sparkray-python.git"
```

Or install in editable mode from a local clone:

```bash
git clone https://github.com/sparkray-ai/sparkray-python.git
cd sparkray-python
pip install -e .
```

Create an API key in the [SparkRay Console](https://sparkray.ai) and export it:

```bash
export SPARKRAY_API_KEY="sk-sr-..."
```

Never embed an API key in browser, mobile, or desktop client code; invoke SparkRay from your backend service.

## OpenAI-compatible endpoints

Text, embeddings, speech, images, and videos are also reachable through OpenAI-compatible routes under `https://api.sparkray.ai/v1` using the same `SPARKRAY_API_KEY`. See the [SparkRay API Documentation](https://sparkray.ai/docs) for details.

## Ecosystem links

| Resource | URL |
| --- | --- |
| SparkRay Homepage | [sparkray.ai](https://sparkray.ai) |
| Official Documentation | [sparkray.ai/docs](https://sparkray.ai/docs) |
| Model Catalog | [sparkray.ai/models](https://sparkray.ai/models) |
| Service Status | [status.sparkray.ai](https://status.sparkray.ai) |
| Source Repository | [github.com/sparkray-ai/sparkray-python](https://github.com/sparkray-ai/sparkray-python) |
| Other Official SDKs | [TypeScript](https://github.com/sparkray-ai/sparkray-sdk) · [Go](https://github.com/sparkray-ai/sparkray-go) · [PHP](https://github.com/sparkray-ai/sparkray-php) · [Java](https://github.com/sparkray-ai/sparkray-java) |
