"""Read HyperPipes events from NATS JetStream with a durable pull consumer.

HyperPipes publishes one message per event on a subject named after its table, such as
solana.pump_fun.buy, with the event id as Nats-Msg-Id and the slot in X-Block-Num. Capture those
subjects in a JetStream stream (this script creates one named HYPERPIPES on solana.> if it is
missing), then pull, handle and ack. Nats-Msg-Id also lets JetStream drop duplicates on its own.

    NATS_URL=nats://localhost:4222 python consumers/nats_jetstream.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import nats  # noqa: E402
from nats.errors import TimeoutError as NatsTimeout  # noqa: E402
from nats.js.errors import NotFoundError  # noqa: E402

from hyperpipes import Event, env, env_int, from_headers  # noqa: E402

NATS_URL = env("NATS_URL", "nats://localhost:4222")
STREAM = env("HP_NATS_STREAM", "HYPERPIPES")
SUBJECTS = env("HP_NATS_SUBJECTS", "solana.>")
DURABLE = env("HP_GROUP", "hyperpipes-consumers")
BATCH = env_int("HP_BATCH", 500)


def handle(event: Event) -> None:
    """Replace this with your own logic. Keep it idempotent: use event.event_id to skip repeats."""
    print(f"{event.slot}\t{event.table}\t{event.event_id}\t{event.payload}")


async def main() -> None:
    nc = await nats.connect(NATS_URL)
    js = nc.jetstream()
    try:
        await js.stream_info(STREAM)
    except NotFoundError:
        await js.add_stream(name=STREAM, subjects=[SUBJECTS])

    sub = await js.pull_subscribe(SUBJECTS, durable=DURABLE, stream=STREAM)
    print(f"Pulling {SUBJECTS} from stream {STREAM} as {DURABLE}", file=sys.stderr)
    try:
        while True:
            try:
                msgs = await sub.fetch(BATCH, timeout=5)
            except NatsTimeout:
                continue
            for msg in msgs:
                handle(from_headers(msg.subject, None, msg.headers, msg.data, id_header="Nats-Msg-Id"))
                await msg.ack()
    finally:
        await nc.drain()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
