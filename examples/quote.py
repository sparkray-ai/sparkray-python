"""Quote a task without creating it. Free; reserves nothing.

    python examples/quote.py MODEL_ID
    python examples/quote.py MODEL_ID --input '{"prompt": "a lighthouse at dusk"}'

Without --input the first example input from the model's catalog entry is used, when it has one.
Run examples/check_connection.py to see model IDs.
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from sparkray import SparkRayClient, SparkRaySpendGuardError, check_quote


def example_input(client: SparkRayClient, model: str) -> dict[str, Any]:
    detail = client.get_model(model)
    for example in detail.get("examples") or []:
        if isinstance(example, dict) and isinstance(example.get("input"), dict):
            return example["input"]
    raise SystemExit(f"{model} has no example input in the catalog; pass --input as JSON")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("model", help="model ID, for example from check_connection.py")
    parser.add_argument("--input", help="model input as a JSON object")
    parser.add_argument("--max-cost", help="optional ceiling in USD to check the quote against")
    args = parser.parse_args(argv)

    client = SparkRayClient()
    input_data = json.loads(args.input) if args.input else example_input(client, args.model)
    quote = client.quote_task(model=args.model, input_data=input_data)
    try:
        check = check_quote(quote, args.max_cost)
    except SparkRaySpendGuardError as error:
        print("Not safe to run:", error)
        return 1
    print(f"Would reserve {quote['amountUsd']} USD (worst case {check.worst_case_usd} USD).")
    print("This is an estimate for this exact input. Nothing was created.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
