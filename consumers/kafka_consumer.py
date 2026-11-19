"""Read HyperPipes events from Kafka or Redpanda.

HyperPipes writes one record per event on a topic named after its table (solana.pump_fun.buy),
keyed by the event id, with the slot in the X-Block-Num header. Redpanda speaks the Kafka protocol,
so the same script works for both. Offsets are committed only after handle() returns.

    KAFKA_BOOTSTRAP=localhost:9092 python consumers/kafka_consumer.py
    HP_TOPICS=solana.spl_token.transfer_checked python consumers/kafka_consumer.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hyperpipes import Event, env  # noqa: E402
from hyperpipes.kafka import records, subscribe, to_event  # noqa: E402

GROUP = env("HP_GROUP", "hyperpipes-consumers")


def handle(event: Event) -> None:
    """Replace this with your own logic. Keep it idempotent: use event.event_id to skip repeats."""
    print(f"{event.slot}\t{event.table}\t{event.event_id}\t{event.payload}")


def main() -> None:
    consumer = subscribe(GROUP)
    print(f"Consuming HyperPipes topics as group {GROUP}", file=sys.stderr)
    try:
        for msg in records(consumer):
            handle(to_event(msg))
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
