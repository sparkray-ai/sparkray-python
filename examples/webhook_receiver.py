"""A minimal webhook receiver using only the standard library.

    export SPARKRAY_WEBHOOK_SECRET="..."
    python examples/webhook_receiver.py --port 8080

Put it behind your public HTTPS endpoint and pass that URL as webhook_url. Every delivery is
verified against the raw body before anything is done with it, duplicates are dropped by delivery
ID, and the answer is sent fast. Re-read the task with get_task for the authoritative record.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, HTTPServer

from sparkray import SparkRayWebhookError, verify_webhook

MAX_BODY_BYTES = 1024 * 1024
_seen_deliveries: set[str] = set()


def handle_delivery(raw_body: bytes, headers: Mapping[str, str], secret: str) -> int:
    """Return the HTTP status to answer with."""
    try:
        delivery = verify_webhook(raw_body=raw_body, headers=headers, secret=secret)
    except SparkRayWebhookError as error:
        print("rejected:", error.reason)
        return 400
    delivery_id = delivery["delivery_id"]
    if delivery_id and delivery_id in _seen_deliveries:
        return 200
    if delivery_id:
        _seen_deliveries.add(delivery_id)
    payload = delivery["payload"]
    print(delivery["event"], delivery["task_id"], payload.get("state"))
    return 200


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - the name http.server calls
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY_BYTES:
            self.send_response(413)
            self.end_headers()
            return
        raw_body = self.rfile.read(length)
        status = handle_delivery(
            raw_body, dict(self.headers.items()), os.environ["SPARKRAY_WEBHOOK_SECRET"]
        )
        self.send_response(status)
        self.end_headers()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args(argv)
    os.environ["SPARKRAY_WEBHOOK_SECRET"]  # fail early when the secret is missing
    print(f"listening on 127.0.0.1:{args.port}")
    HTTPServer(("127.0.0.1", args.port), Handler).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
