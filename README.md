# HyperPipes Consumers: Read Decoded Solana Program Events from Kafka, Redis, NATS, ClickHouse and Redpanda

Ready-to-run Python consumers for [**HyperPipes**](https://nolimitnodes.com/products/hyperpipes) by [NoLimitNodes](https://nolimitnodes.com). HyperPipes delivers decoded Solana program events, one table per instruction or event (such as `solana.spl_token.transfer_checked` or `solana.pump_fun.buy`), into your own **Redis Streams, NATS JetStream, ClickHouse, Kafka or Redpanda**. This repo is the other end of the pipe: code that reads those events, plus bridges that carry them on to **Postgres, S3 or a webhook**.

```bash
git clone https://github.com/no-limit-nodes/hyperpipes-consumers.git
cd hyperpipes-consumers
python -m pip install -r requirements.txt
cp .env.example .env            # point it at your own destination

python consumers/kafka_consumer.py
```

```text
381204117  solana.spl_token.transfer_checked  9f3c2e...b71a:0:0  {'source': '7xKX...9fQe', 'amount': 2500000, 'decimals': 6, ...}
381204118  solana.pump_fun.buy                4a1d07...c2e9:1:0  {'mint': 'Gx7T...pump', 'sol_amount': 150000000, ...}
```

*Example output with made-up values. Amounts are raw integers: lamports for SOL, base units for tokens.*

## What is HyperPipes?

HyperPipes is a NoLimitNodes service that delivers decoded Solana program events into infrastructure you run. You pick a program and its tables in the NoLimitNodes dashboard, connect a destination, and press start. Delivery starts at the chain head and is ordered per table. See the [HyperPipes product page](https://nolimitnodes.com/products/hyperpipes) for plans, the data allowance and pricing.

## What is in this repo

| Script | Reads from | What it does |
|---|---|---|
| [`consumers/kafka_consumer.py`](consumers/kafka_consumer.py) | Kafka or Redpanda | Subscribes to every `solana.*` topic (or the ones you list) and commits offsets after your code handles each record |
| [`consumers/redis_streams.py`](consumers/redis_streams.py) | Redis Streams | Reads with a consumer group (`XREADGROUP`), acknowledges with `XACK`, and recovers pending entries after a crash |
| [`consumers/nats_jetstream.py`](consumers/nats_jetstream.py) | NATS JetStream | Creates a stream on `solana.>` if missing and pulls with a durable consumer |
| [`consumers/clickhouse_query.py`](consumers/clickhouse_query.py) | ClickHouse | Lists the HyperPipes tables with row counts and slot ranges, and prints the newest rows |
| [`bridges/kafka_to_postgres.py`](bridges/kafka_to_postgres.py) | Kafka or Redpanda | Inserts events into a Postgres `jsonb` table keyed by event id, with no duplicates |
| [`bridges/kafka_to_s3.py`](bridges/kafka_to_s3.py) | Kafka or Redpanda | Writes gzipped JSON Lines files per table and day to S3, R2, MinIO or any S3-compatible store |
| [`bridges/kafka_to_webhook.py`](bridges/kafka_to_webhook.py) | Kafka or Redpanda | POSTs each event to your HTTPS endpoint with retries, an `Idempotency-Key` and an optional HMAC signature |

Every script reads its settings from environment variables or a `.env` file. See [`.env.example`](.env.example).

## How HyperPipes events arrive

Each event carries the same three things, wherever it lands: the **table name**, a stable **event id**, and the **decoded event as JSON**.

| Destination | Table name | Event id | Slot | Body |
|---|---|---|---|---|
| Kafka, Redpanda | Topic, such as `solana.pump_fun.buy` | Record key | `X-Block-Num` header | Record value |
| NATS JetStream | Subject, such as `solana.pump_fun.buy` | `Nats-Msg-Id` header | `X-Block-Num` header | Message data |
| Redis Streams | Stream key from your key pattern, such as `ds:solana.pump_fun.buy` | `event_id` field | `slot` field | `payload` field |
| ClickHouse | Table named after the last part, such as `buy` | Not a column | `slot` column | One row per event |

[`hyperpipes/events.py`](hyperpipes/events.py) turns all of these into one `Event(table, event_id, slot, payload)`, so your handler code is the same for every destination.

## Can HyperPipes deliver to Postgres, webhooks or S3?

Not directly. HyperPipes delivers to Redis Streams, NATS JetStream, ClickHouse, Kafka and Redpanda. To land the data in Postgres or S3, or to call a webhook, deliver to Kafka or Redpanda and run one of the bridges in [`bridges/`](bridges). Each bridge commits its Kafka offset only after the data is safely written, so a restart picks up where it stopped.

## Write your own handler

Every consumer has a `handle(event)` function. Replace its body with your logic:

```python
def handle(event: Event) -> None:
    if event.table == "solana.pump_fun.buy":
        lamports = int(event.payload.get("sol_amount", 0))
        print(f"buy of {lamports / 1e9:.3f} SOL in slot {event.slot}")
```

**Make handlers idempotent.** After a restart or a rebalance, a record that was handled but not yet committed is read again. Use `event.event_id` as a unique key (the Postgres bridge does this with `ON CONFLICT DO NOTHING`).

## Run the tests

The parsing tests need no services or credentials:

```bash
python -m unittest discover -s tests -v
```

## Requirements

- Python 3.10 or newer
- A NoLimitNodes plan with HyperPipes, and a pipe delivering to your destination. Set it up in the [NoLimitNodes dashboard](https://dash.nolimitnodes.com/app).
- Your own Kafka, Redpanda, Redis, NATS or ClickHouse that HyperPipes can reach

## Related

- [HyperPipes](https://nolimitnodes.com/products/hyperpipes): the delivery service these consumers read from
- [Program Streams](https://nolimitnodes.com/products/program-streams): decoded Solana program streams you read over gRPC
- [every-solana-program-decoded](https://github.com/no-limit-nodes/every-solana-program-decoded): instruction and event reference pages for 37 programs
- [solana-programs-data-streaming-reference](https://github.com/no-limit-nodes/solana-programs-data-streaming-reference): gRPC stream clients in 7 languages

## License

[MIT](LICENSE)
