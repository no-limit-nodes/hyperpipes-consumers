"""Send HyperPipes events from Kafka or Redpanda to your own HTTPS webhook.

HyperPipes does not call webhooks directly. Deliver to Kafka or Redpanda, then run this bridge: it
POSTs each event as JSON, retries with backoff on network errors, 429 and 5xx, and commits the Kafka
offset only after your endpoint answers 2xx. An optional HMAC-SHA256 signature of the body is sent in
X-Signature so your endpoint can check the sender. The Idempotency-Key header carries the event id.

    WEBHOOK_URL=https://example.com/solana-events WEBHOOK_SECRET=change-me python bridges/kafka_to_webhook.py
"""

from __future__ import annotations

import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hyperpipes import Event, env, env_int  # noqa: E402
from hyperpipes.kafka import records, subscribe, to_event  # noqa: E402

URL = env("WEBHOOK_URL", required=True)
SECRET = env("WEBHOOK_SECRET", "")
RETRIES = env_int("WEBHOOK_RETRIES", 6)
GROUP = env("HP_GROUP", "hyperpipes-to-webhook")


def body_of(e: Event) -> bytes:
    return json.dumps({"event_id": e.event_id, "table": e.table, "slot": e.slot, "data": e.payload}, separators=(",", ":")).encode()


def post(e: Event) -> None:
    body = body_of(e)
    headers = {"Content-Type": "application/json", "Idempotency-Key": e.event_id or ""}
    if SECRET:
        headers["X-Signature"] = "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
    delay = 0.5
    for attempt in range(1, RETRIES + 1):
        try:
            req = urllib.request.Request(URL, data=body, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=10) as resp:
                if 200 <= resp.status < 300:
                    return
        except urllib.error.HTTPError as err:
            if err.code != 429 and err.code < 500:
                raise RuntimeError(f"webhook refused event {e.event_id}: HTTP {err.code}") from err
        except (urllib.error.URLError, TimeoutError):
            pass
        if attempt < RETRIES:
            time.sleep(delay)
            delay = min(delay * 2, 30)
    raise RuntimeError(f"webhook did not accept event {e.event_id} after {RETRIES} attempts")


def main() -> None:
    consumer = subscribe(GROUP)
    try:
        for msg in records(consumer):
            post(to_event(msg))
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
