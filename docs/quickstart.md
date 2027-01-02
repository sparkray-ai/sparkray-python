# Quickstart

Get started with the [SparkRay](https://sparkray.ai) Python SDK in four steps. Full endpoint guides live at [sparkray.ai/docs](https://sparkray.ai/docs).

## 1. Check the connection (free, read-only)

Listing model IDs requires no paid permission and incurs zero cost:

```python
from sparkray import SparkRayClient

client = SparkRayClient()  # reads SPARKRAY_API_KEY from the environment
models = client.list_model_ids()
for model in models["data"][:10]:
    print(model["id"])
```

Inspect a specific model's `inputSchema` and pricing details before calling it:

```python
info = client.get_model("publisher/model/text-to-image")
print(info["inputSchema"])
```

## 2. Quote a task (free, reserves nothing)

Every paid task can be quoted ahead of time without reserving funds:

```python
from sparkray import check_quote

MODEL = "publisher/model/text-to-image"
input_data = {"prompt": "a lighthouse at dusk"}

quote = client.quote_task(model=MODEL, input_data=input_data)
check = check_quote(quote, max_cost_usd="0.50")
print("would reserve", quote["amountUsd"], "USD; worst case", check.worst_case_usd, "USD")
```

## 3. Run with a spend ceiling (paid)

`client.run()` quotes the input, checks the worst-case USD cost against `max_cost_usd`, creates the task with `expected_cost` pinned to the quote, and polls until completion:

```python
from sparkray import output_assets, output_text, output_urls

task = client.run(model=MODEL, input_data=input_data, max_cost_usd="0.50")
print(task["state"], task["cost"], "USD", "charged" if task["settled"] else "reserved")

for url in output_urls(task):
    print(url)

print(output_text(task))
for asset in output_assets(task):
    print(asset.get("key"), asset.get("url"))
```

Save outputs locally without overwriting existing files:

```python
paths = client.download_outputs(task, "out")
```

To control each step explicitly with your own idempotency key:

```python
import uuid

key = str(uuid.uuid4())
created = client.create_task(
    model=MODEL,
    input_data=input_data,
    idempotency_key=key,
    expected_cost=quote["amountUsd"],
)
task = client.wait_for_terminal(created["taskId"], raise_on_failure=True)
```

## 4. Stream text, upload files, and use async

### Streaming text completions

```python
with client.stream(
    model="publisher/model/chat",
    input_data={"messages": [{"role": "user", "content": "Say hello"}]},
) as stream:
    for chunk in stream:
        pass
    print(stream.text)
```

### Uploads and Asset Library

```python
# Temporary upload (sparkray://f/..., valid up to 24 hours)
uploaded = client.upload_file("photo.png")
print(uploaded["uri"])

# Persistent library asset (sparkray://a/..., remains until deleted)
saved = client.assets.create(source="upload", file_id=uploaded["fileId"], name="Reference")
print(saved["uri"])
```

### Async client

`AsyncSparkRayClient` exposes the same surface with `async`/`await`:

```python
import asyncio
from sparkray import AsyncSparkRayClient


async def main() -> None:
    async with AsyncSparkRayClient() as client:
        models = await client.list_model_ids()
        print(len(models["data"]), "models")
        async for listed in client.iter_tasks(limit=20):
            print(listed["taskId"], listed["state"])


asyncio.run(main())
```

### Guarded local batches

Quote every row and bound the combined worst-case USD exposure before creating any task:

```python
results = client.run_batch(
    [{"model": MODEL, "input": {"prompt": "a lighthouse at dusk"}}],
    max_total_cost_usd="1.25",
    concurrency=4,
    batch_id="batch-001",
)
```

One failed row does not stop the others. The error raised at the end carries `results` and `rows` (`status`, `task_id` and `error` per row). Continue with all rows of the most recent error, unfiltered, correcting the rows that failed if needed:

```python
results = client.run_batch(
    rows, max_total_cost_usd="1.25", batch_id="batch-001", resume=error.rows, retry_failed=True
)
```

Rows that already have a task keep it and are not paid for again. `retry_failed=True` creates a new paid task for rows whose task failed. Without `resume`, reuse the same rows and `batch_id` when replaying a batch so idempotency keys remain deterministic.
