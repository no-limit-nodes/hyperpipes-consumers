"""Copy HyperPipes events from Kafka or Redpanda into Postgres.

HyperPipes does not write to Postgres directly. Deliver to Kafka or Redpanda, then run this bridge:
it inserts each event into one table, keyed by the event id, and commits the Kafka offset only after
the database transaction commits. A replayed record hits ON CONFLICT DO NOTHING, so nothing is
stored twice.

    PG_DSN=postgresql://user:pass@localhost:5432/solana python bridges/kafka_to_postgres.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg  # noqa: E402

from hyperpipes import env, env_int  # noqa: E402
from hyperpipes.kafka import records, subscribe, to_event  # noqa: E402

PG_DSN = env("PG_DSN", required=True)
TABLE = env("PG_TABLE", "hyperpipes_events")
BATCH = env_int("HP_BATCH", 500)
GROUP = env("HP_GROUP", "hyperpipes-to-postgres")

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    event_id    text PRIMARY KEY,
    hp_table    text NOT NULL,
    slot        bigint,
    payload     jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS {TABLE}_table_slot ON {TABLE} (hp_table, slot);
"""

INSERT = f"INSERT INTO {TABLE} (event_id, hp_table, slot, payload) VALUES (%s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING"


def main() -> None:
    with psycopg.connect(PG_DSN) as pg:
        pg.execute(DDL)
        pg.commit()
        consumer = subscribe(GROUP)
        batch, last = [], None
        try:
            for msg in records(consumer):
                e = to_event(msg)
                key = e.event_id or f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
                batch.append((key, e.table, e.slot, json.dumps(e.payload)))
                last = msg
                if len(batch) >= BATCH:
                    with pg.cursor() as cur:
                        cur.executemany(INSERT, batch)
                    pg.commit()
                    consumer.commit(message=last, asynchronous=False)
                    print(f"stored {len(batch)} events, last slot {e.slot}", file=sys.stderr)
                    batch = []
        finally:
            if batch:
                with pg.cursor() as cur:
                    cur.executemany(INSERT, batch)
                pg.commit()
                consumer.commit(message=last, asynchronous=False)
            consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
