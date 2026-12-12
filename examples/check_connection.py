"""Free, read-only connectivity check.

    export SPARKRAY_API_KEY="sk-sr-..."
    python examples/check_connection.py

Lists the first model IDs (no key permission needed) and, when the key may read it, the balance.
Nothing is created and nothing is charged.
"""

from __future__ import annotations

from sparkray import SparkRayClient, SparkRayMissingCapabilityError


def main() -> int:
    client = SparkRayClient()  # reads SPARKRAY_API_KEY
    models = client.list_model_ids()
    ids = [model["id"] for model in models["data"]]
    print(f"Connected. {len(ids)} models available, for example:")
    for model_id in ids[:10]:
        print(" ", model_id)
    try:
        balance = client.get_balance()
    except SparkRayMissingCapabilityError as error:
        print("Balance not shown:", error.recovery)
    else:
        print(f"Available balance: {balance['available']} {balance['currency']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
