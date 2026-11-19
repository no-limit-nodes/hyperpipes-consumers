"""Read HyperPipes events from Redis Streams with a consumer group.

HyperPipes adds one entry per event to a stream per table, under the key pattern you set on the
destination (for example ds:{topic} gives ds:solana.spl_token.transfer_checked). This consumer reads
every stream you list with XREADGROUP, hands each entry to handle(), and acknowledges it with XACK
only after handle() returns, so a crash never loses an entry.

    REDIS_URL=redis://localhost:6379 \
    HP_TABLES=solana.spl_token.transfer_checked,solana.pump_fun.buy \
    python consumers/redis_streams.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import redis  # noqa: E402

from hyperpipes import Event, env, env_int, env_list, from_redis  # noqa: E402

REDIS_URL = env("REDIS_URL", "redis://localhost:6379")
KEY_PREFIX = env("HP_REDIS_PREFIX", "ds:")
TABLES = env_list("HP_TABLES", "solana.spl_token.transfer_checked")
GROUP = env("HP_GROUP", "hyperpipes-consumers")
CONSUMER = env("HP_CONSUMER", "consumer-1")
BATCH = env_int("HP_BATCH", 500)


def handle(event: Event) -> None:
    """Replace this with your own logic. Keep it idempotent: use event.event_id to skip repeats."""
    print(f"{event.slot}\t{event.table}\t{event.event_id}\t{event.payload}")


def ensure_group(r: redis.Redis, key: str) -> None:
    try:
        # "0" reads the stream from its first entry; use "$" to start with new entries only.
        r.xgroup_create(key, GROUP, id="0", mkstream=True)
    except redis.ResponseError as err:
        if "BUSYGROUP" not in str(err):
            raise


def main() -> None:
    r = redis.Redis.from_url(REDIS_URL)
    keys = [f"{KEY_PREFIX}{t}" for t in TABLES]
    for key in keys:
        ensure_group(r, key)

    print(f"Reading {len(keys)} stream(s) as {GROUP}/{CONSUMER}", file=sys.stderr)

    # After a crash, entries this consumer read but never acknowledged are still pending.
    # Reading with id "0" returns them; once none are left, switch to ">" for new entries.
    start = "0"
    while True:
        replies = r.xreadgroup(GROUP, CONSUMER, {key: start for key in keys}, count=BATCH, block=None if start == "0" else 5000)
        got = 0
        for key, entries in replies or []:
            key = key.decode() if isinstance(key, bytes) else key
            for entry_id, fields in entries:
                handle(from_redis(key, fields, KEY_PREFIX))
                r.xack(key, GROUP, entry_id)
                got += 1
        if start == "0" and got == 0:
            start = ">"


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
