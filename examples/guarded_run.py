"""Run a task behind the spend guard. Paid only with --yes-spend.

    python examples/guarded_run.py MODEL_ID --max-cost 0.50
    python examples/guarded_run.py MODEL_ID --max-cost 0.50 --yes-spend

Without --yes-spend this quotes, checks the quote against --max-cost and stops. With it, the task
is created with expectedCost set to the quoted amount (the server refuses if the price rose) and the
result is awaited.
"""

from __future__ import annotations

import argparse
import json

from sparkray import (
    SparkRayClient,
    SparkRayError,
    SparkRayWaitTimeoutError,
    check_quote,
    output_text,
    output_urls,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("model", help="model ID, for example from check_connection.py")
    parser.add_argument("--max-cost", required=True, help="ceiling in USD, for example 0.50")
    parser.add_argument("--input", default='{"prompt": "a lighthouse at dusk"}',
                        help="model input as a JSON object (fields follow the inputSchema)")
    parser.add_argument("--yes-spend", action="store_true", help="actually create the task")
    args = parser.parse_args(argv)

    client = SparkRayClient()
    input_data = json.loads(args.input)
    try:
        quote = client.quote_task(model=args.model, input_data=input_data)
        check = check_quote(quote, args.max_cost)
    except SparkRayError as error:
        print("Not running:", error)
        return 1
    print(f"Quoted {quote['amountUsd']} USD, worst case {check.worst_case_usd} USD, "
          f"ceiling {check.max_cost_usd} USD.")
    if not args.yes_spend:
        print("Dry run: nothing was created. Add --yes-spend to run it.")
        return 0

    try:
        task = client.run(model=args.model, input_data=input_data, max_cost_usd=args.max_cost)
    except SparkRayWaitTimeoutError as error:
        print(f"Still running; resume with wait_for_terminal({error.task_id!r}).")
        return 2
    except SparkRayError as error:
        print("Failed:", error)
        return 1
    label = "charged" if task["settled"] else "reserved"
    print(f"Task {task['taskId']} {task['state']}; {task['cost']} USD {label}.")
    text = output_text(task)
    if text is not None:
        print(text)
    for url in output_urls(task):
        print(url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
