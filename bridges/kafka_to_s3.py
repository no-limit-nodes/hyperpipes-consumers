"""Archive HyperPipes events from Kafka or Redpanda to S3 or any S3-compatible storage.

HyperPipes does not write to S3 directly. Deliver to Kafka or Redpanda, then run this bridge: it
buffers events per table and writes gzipped newline-delimited JSON objects under
<prefix>/<table>/date=YYYY-MM-DD/<first-slot>-<last-slot>-<unix-time>.jsonl.gz. Kafka offsets are committed
only after every buffered file is uploaded.

    S3_BUCKET=my-bucket python bridges/kafka_to_s3.py
    S3_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com S3_BUCKET=my-bucket python bridges/kafka_to_s3.py
"""

from __future__ import annotations

import gzip
import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import boto3  # noqa: E402

from hyperpipes import Event, env, env_int  # noqa: E402
from hyperpipes.kafka import records, subscribe, to_event  # noqa: E402

BUCKET = env("S3_BUCKET", required=True)
PREFIX = env("S3_PREFIX", "hyperpipes").strip("/")
FLUSH_EVENTS = env_int("HP_FLUSH_EVENTS", 10_000)
FLUSH_SECONDS = env_int("HP_FLUSH_SECONDS", 60)
GROUP = env("HP_GROUP", "hyperpipes-to-s3")


def object_key(table: str, events: list[Event]) -> str:
    slots = [e.slot for e in events if e.slot is not None]
    first, last = (min(slots), max(slots)) if slots else (0, 0)
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return f"{PREFIX}/{table}/date={day}/{first}-{last}-{int(time.time())}.jsonl.gz"


def encode(events: list[Event]) -> bytes:
    lines = (json.dumps({"event_id": e.event_id, "table": e.table, "slot": e.slot, **e.payload}) for e in events)
    return gzip.compress(("\n".join(lines) + "\n").encode())


def main() -> None:
    s3 = boto3.client("s3", endpoint_url=env("S3_ENDPOINT_URL") or None)
    consumer = subscribe(GROUP)
    buffers: dict[str, list[Event]] = defaultdict(list)
    count, last, started = 0, None, time.monotonic()

    def flush() -> None:
        nonlocal count, started
        for table, events in buffers.items():
            if events:
                key = object_key(table, events)
                s3.put_object(Bucket=BUCKET, Key=key, Body=encode(events), ContentType="application/x-ndjson", ContentEncoding="gzip")
                print(f"wrote s3://{BUCKET}/{key} ({len(events)} events)", file=sys.stderr)
        buffers.clear()
        if last is not None:
            consumer.commit(message=last, asynchronous=False)
        count, started = 0, time.monotonic()

    try:
        for msg in records(consumer):
            e = to_event(msg)
            buffers[e.table].append(e)
            count, last = count + 1, msg
            if count >= FLUSH_EVENTS or time.monotonic() - started >= FLUSH_SECONDS:
                flush()
    finally:
        if count:
            flush()
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
