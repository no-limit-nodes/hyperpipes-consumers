<h1 align="center">Solana Events to Kafka, Redis, NATS and ClickHouse: HyperPipes Consumers in Python</h1>

<p align="center">
  <b>Read decoded Solana program events from your own Kafka, Redpanda, Redis Streams, NATS JetStream or ClickHouse, and bridge them on to Postgres, S3 or a webhook.</b><br>
  <sub>Ready-to-run Python consumers and bridges for <a href="https://nolimitnodes.com/products/hyperpipes">HyperPipes</a> by <a href="https://nolimitnodes.com">NoLimitNodes</a>. One <code>Event</code> shape for every destination.</sub>
</p>

<p align="center">
  <a href="./LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-lightgrey?style=flat-square"></a>
  <a href="#requirements"><img alt="Python 3.10+" src="https://img.shields.io/badge/python-3.10%2B-blue?style=flat-square"></a>
  <a href="#what-is-in-this-repo"><img alt="4 consumers" src="https://img.shields.io/badge/consumers-4-green?style=flat-square"></a>
  <a href="#bridges-to-postgres-s3-and-webhooks"><img alt="3 bridges" src="https://img.shields.io/badge/bridges-3-green?style=flat-square"></a>
  <a href="https://nolimitnodes.com"><img alt="Powered by NoLimitNodes" src="https://img.shields.io/badge/powered%20by-NoLimitNodes-FBDE00?style=flat-square&labelColor=000000"></a>
  <a href="#how-hyperpipes-events-arrive"><img alt="Kafka, Redpanda, Redis, NATS, ClickHouse" src="https://img.shields.io/badge/destinations-Kafka%20%7C%20Redpanda%20%7C%20Redis%20%7C%20NATS%20%7C%20ClickHouse-brightgreen?style=flat-square"></a>
  <a href="https://solana.com"><img alt="Solana" src="https://img.shields.io/badge/chain-solana-9945FF?style=flat-square"></a>
</p>

<p align="center">
  <a href="#quickstart-read-hyperpipes-events-from-kafka">Quickstart</a> ·
  <a href="#what-is-in-this-repo">Scripts</a> ·
  <a href="#how-hyperpipes-events-arrive">Event format</a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#bridges-to-postgres-s3-and-webhooks">Bridges</a> ·
  <a href="#use-cases">Use cases</a> ·
  <a href="#faq">FAQ</a>
</p>

---

## What this is

This repo is the consumer side of **Solana events delivered to Kafka, Redis, NATS and ClickHouse**. [HyperPipes](https://nolimitnodes.com/products/hyperpipes) by NoLimitNodes delivers decoded Solana program events, one table per instruction or event (such as `solana.spl_token.transfer_checked` or `solana.pump_fun.buy`), into your own **Redis Streams, NATS JetStream, ClickHouse, Kafka or Redpanda**. The scripts here read those events, plus bridges that carry them on to **Postgres, S3 or a webhook**.

You pick a program and its tables in the NoLimitNodes dashboard, connect a destination, and press start. Delivery starts at the chain head and is ordered per table. See the [HyperPipes product page](https://nolimitnodes.com/products/hyperpipes) for plans, the data allowance and pricing. Every script here turns what arrives into one `Event(table, event_id, slot, payload)`, so your handler code is the same for every destination.

**If you've been looking for any of these, you're in the right place:**

- A **Solana Kafka consumer** for decoded program events
- **Solana events in Redpanda**, read with the same Kafka code
- A **Redis Streams consumer group** for Solana data, with crash recovery
- A **NATS JetStream consumer** for Solana instructions and events
- **Query Solana events in ClickHouse**: row counts, slot ranges and newest rows
- **Stream Solana events into Postgres** without duplicates
- **Archive Solana events to S3**, R2 or MinIO as gzipped JSON Lines
- **Solana events to a webhook** with retries and HMAC signatures
- **PumpFun buy events** and **SPL token transfers** in your own infrastructure

## Who this is for

- **Data engineers** landing decoded Solana events in Kafka, ClickHouse, Postgres or S3
- **Backend developers** who want Solana events in the queue or stream they already run
- **Trading and alert bot builders** reacting to events such as `solana.pump_fun.buy` from Redis or NATS
- **Analytics teams** querying HyperPipes tables in ClickHouse
- **Teams without a streaming stack** who need events at an HTTPS endpoint, through the webhook bridge

## Quickstart: read HyperPipes events from Kafka

### Step 1. Set up a pipe

Create a NoLimitNodes account at **[app.nolimitnodes.com/register](https://app.nolimitnodes.com/register)**. In the dashboard, pick a program and its tables, connect your own destination (here, Kafka or Redpanda), and press start. You need a NoLimitNodes plan with HyperPipes, and a destination HyperPipes can reach.

### Step 2. Clone, install and run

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

*Example output with made-up values. Each line is slot, table, event id and payload. Amounts are raw integers: lamports for SOL, base units for tokens.*

The other consumers run the same way:

```bash
REDIS_URL=redis://localhost:6379 HP_TABLES=solana.spl_token.transfer_checked,solana.pump_fun.buy python consumers/redis_streams.py
NATS_URL=nats://localhost:4222 python consumers/nats_jetstream.py
CLICKHOUSE_HOST=localhost python consumers/clickhouse_query.py transfer_checked
HP_TOPICS=solana.spl_token.transfer_checked python consumers/kafka_consumer.py
```

## What is in this repo

| Script | Reads from | What it does |
|---|---|---|
| [`consumers/kafka_consumer.py`](./consumers/kafka_consumer.py) | Kafka or Redpanda | Subscribes to every `solana.*` topic (or the ones you list) and commits offsets after your code handles each record |
| [`consumers/redis_streams.py`](./consumers/redis_streams.py) | Redis Streams | Reads with a consumer group (`XREADGROUP`), acknowledges with `XACK`, and recovers pending entries after a crash |
| [`consumers/nats_jetstream.py`](./consumers/nats_jetstream.py) | NATS JetStream | Creates a stream on `solana.>` if missing and pulls with a durable consumer |
| [`consumers/clickhouse_query.py`](./consumers/clickhouse_query.py) | ClickHouse | Lists the HyperPipes tables with row counts and slot ranges, and prints the newest rows |
| [`bridges/kafka_to_postgres.py`](./bridges/kafka_to_postgres.py) | Kafka or Redpanda | Inserts events into a Postgres `jsonb` table keyed by event id, with no duplicates |
| [`bridges/kafka_to_s3.py`](./bridges/kafka_to_s3.py) | Kafka or Redpanda | Writes gzipped JSON Lines files per table and day to S3, R2, MinIO or any S3-compatible store |
| [`bridges/kafka_to_webhook.py`](./bridges/kafka_to_webhook.py) | Kafka or Redpanda | POSTs each event to your HTTPS endpoint with retries, an `Idempotency-Key` and an optional HMAC signature |

Every script reads its settings from environment variables or a `.env` file in the working directory. Variables already set in the environment win over `.env`.

### Consumer details

- **Kafka / Redpanda.** Redpanda speaks the Kafka protocol, so one script covers both. With `HP_TOPICS` empty it subscribes to the regex `^solana\..*`, so new tables are picked up too. Auto-commit is off. Each offset is committed after `handle()` returns.
- **Redis Streams.** Reads every stream you list in `HP_TABLES` under the `HP_REDIS_PREFIX` key prefix. The group is created from the first entry (`id="0"`). On start it first reads its own pending, unacknowledged entries, then switches to new ones (`>`). Each entry is acknowledged with `XACK` after `handle()` returns.
- **NATS JetStream.** Creates a stream named `HYPERPIPES` on `solana.>` if it is missing, then pulls batches with a durable consumer and acks each message after `handle()`. `Nats-Msg-Id` also lets JetStream drop duplicates on its own.
- **ClickHouse.** Lists every table in the database that has a `slot` column, with its row count and slot range. Pass a table name to print its 10 newest rows by slot.

## How HyperPipes events arrive

Each event carries the same three things, wherever it lands: the **table name**, a stable **event id**, and the **decoded event as JSON**.

| Destination | Table name | Event id | Slot | Body |
|---|---|---|---|---|
| Kafka, Redpanda | Topic, such as `solana.pump_fun.buy` | Record key | `X-Block-Num` header | Record value |
| NATS JetStream | Subject, such as `solana.pump_fun.buy` | `Nats-Msg-Id` header | `X-Block-Num` header | Message data |
| Redis Streams | Stream key from your key pattern, such as `ds:solana.pump_fun.buy` | `event_id` field | `slot` field | `payload` field |
| ClickHouse | Table named after the last part, such as `buy` | Not a column | `slot` column | One row per event |

[`hyperpipes/events.py`](./hyperpipes/events.py) turns all of these into one `Event(table, event_id, slot, payload)`. It also gives you `event.program` (such as `spl_token`) and `event.name` (such as `transfer_checked`). When the slot header or field is missing, it falls back to a `slot` key in the payload. For Redis it accepts a `data` field when there is no `payload` field, and a `topic` field when present.

## Write your own handler

Every consumer has a `handle(event)` function. Replace its body with your logic:

```python
def handle(event: Event) -> None:
    if event.table == "solana.pump_fun.buy":
        lamports = int(event.payload.get("sol_amount", 0))
        print(f"buy of {lamports / 1e9:.3f} SOL in slot {event.slot}")
```

**Make handlers idempotent.** After a restart or a rebalance, a record that was handled but not yet committed is read again. Use `event.event_id` as a unique key (the Postgres bridge does this with `ON CONFLICT DO NOTHING`).

## Bridges to Postgres, S3 and webhooks

HyperPipes does not deliver to Postgres, S3 or webhooks directly. It delivers to Redis Streams, NATS JetStream, ClickHouse, Kafka and Redpanda. To land the data in Postgres or S3, or to call a webhook, deliver to Kafka or Redpanda and run one of the bridges in [`bridges/`](./bridges). Each bridge commits its Kafka offset only after the data is safely written, so a restart picks up where it stopped.

| Bridge | Run it | What it writes |
|---|---|---|
| Postgres | `PG_DSN=postgresql://user:pass@localhost:5432/solana python bridges/kafka_to_postgres.py` | Creates `PG_TABLE` (default `hyperpipes_events`) with `event_id` primary key, `hp_table`, `slot`, `payload jsonb` and `received_at`, plus an index on `(hp_table, slot)`. A record with no event id is keyed `topic:partition:offset`. Inserts in batches of `HP_BATCH` with `ON CONFLICT (event_id) DO NOTHING`, then commits the offset. |
| S3 | `S3_BUCKET=my-bucket python bridges/kafka_to_s3.py` | Buffers events per table and writes `<S3_PREFIX>/<table>/date=YYYY-MM-DD/<first-slot>-<last-slot>-<unix-time>.jsonl.gz`. Flushes every `HP_FLUSH_EVENTS` (10,000) events or `HP_FLUSH_SECONDS` (60) seconds. Set `S3_ENDPOINT_URL` for R2, MinIO or another S3-compatible store. |
| Webhook | `WEBHOOK_URL=https://example.com/solana-events WEBHOOK_SECRET=change-me python bridges/kafka_to_webhook.py` | POSTs `{"event_id","table","slot","data"}` as JSON with an `Idempotency-Key` header. With `WEBHOOK_SECRET` set, adds `X-Signature: sha256=<HMAC-SHA256 of the body>`. Retries network errors, 429 and 5xx with backoff up to `WEBHOOK_RETRIES` (6) attempts. Commits the offset only after a 2xx. |

## Configuration

All settings come from the environment or `.env`. See [`.env.example`](./.env.example).

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `HP_TOPICS` | every `solana.*` topic | Kafka consumer, bridges | Comma-separated Kafka or Redpanda topics |
| `HP_TABLES` | `solana.spl_token.transfer_checked` | Redis | Comma-separated tables to read |
| `HP_REDIS_PREFIX` | `ds:` | Redis | Prefix from your HyperPipes key pattern (`ds:{topic}` gives `ds:`) |
| `HP_GROUP` | `hyperpipes-consumers` for consumers; `hyperpipes-to-postgres`, `hyperpipes-to-s3`, `hyperpipes-to-webhook` for bridges | all | Kafka group id, Redis consumer group, NATS durable name |
| `HP_CONSUMER` | `consumer-1` | Redis | Consumer name inside the group |
| `HP_BATCH` | `500` | Redis, NATS, Postgres | Entries per read, or rows per insert batch |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka | Bootstrap servers |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Kafka | librdkafka `security.protocol` |
| `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | empty | Kafka | SASL settings, used when a mechanism is set |
| `KAFKA_CA_LOCATION` | empty | Kafka | CA file for TLS |
| `KAFKA_OFFSET_RESET` | `earliest` | Kafka | `auto.offset.reset` for a new group |
| `REDIS_URL` | `redis://localhost:6379` | Redis | Redis connection URL |
| `NATS_URL` | `nats://localhost:4222` | NATS | NATS server URL |
| `HP_NATS_STREAM` | `HYPERPIPES` | NATS | JetStream stream name |
| `HP_NATS_SUBJECTS` | `solana.>` | NATS | Subjects the stream captures |
| `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT` | `localhost`, `8123` | ClickHouse | HTTP interface (8123, or 8443 with `CLICKHOUSE_SECURE=true`) |
| `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DATABASE` | `default`, empty, `default` | ClickHouse | Credentials and database |
| `CLICKHOUSE_SECURE` | `false` | ClickHouse | Use HTTPS |
| `PG_DSN` | required | Postgres bridge | Postgres connection string |
| `PG_TABLE` | `hyperpipes_events` | Postgres bridge | Target table |
| `S3_BUCKET` | required | S3 bridge | Bucket name |
| `S3_PREFIX` | `hyperpipes` | S3 bridge | Key prefix |
| `S3_ENDPOINT_URL` | empty | S3 bridge | Endpoint for S3-compatible stores |
| `HP_FLUSH_EVENTS`, `HP_FLUSH_SECONDS` | `10000`, `60` | S3 bridge | Flush thresholds |
| `WEBHOOK_URL` | required | Webhook bridge | Your HTTPS endpoint |
| `WEBHOOK_SECRET` | empty | Webhook bridge | HMAC-SHA256 key for `X-Signature` |
| `WEBHOOK_RETRIES` | `6` | Webhook bridge | Attempts per event |

**Note on `HP_GROUP`.** `.env.example` sets `HP_GROUP=hyperpipes-consumers`. If you run a bridge next to the Kafka consumer with that `.env`, both join the same Kafka group and split the partitions between them. Give each process its own `HP_GROUP` if each should see every event.

## Run the tests

The parsing tests need no services or credentials:

```bash
python -m unittest discover -s tests -v
```

## Requirements

- Python 3.10 or newer
- `confluent-kafka`, `redis`, `nats-py`, `clickhouse-connect`, `psycopg[binary]` and `boto3` (see [`requirements.txt`](./requirements.txt))
- A NoLimitNodes plan with HyperPipes, and a pipe delivering to your destination. Set it up in the NoLimitNodes dashboard.
- Your own Kafka, Redpanda, Redis, NATS or ClickHouse that HyperPipes can reach

## Use cases

### Real-time reactions

- **Alerts and bots.** Read `solana.pump_fun.buy` from Redis or NATS and act on each buy as it arrives.
- **Webhook fan-out.** Feed an existing HTTPS service through the webhook bridge, with an `Idempotency-Key` and HMAC signature on each POST.

### Storage and analytics

- **SQL over decoded events.** Query the HyperPipes tables in ClickHouse, or land everything in a Postgres `jsonb` table with the Postgres bridge.
- **Long-term archive.** Write gzipped JSON Lines per table and day to S3, R2 or MinIO.

### Stream processing

- **Kafka pipelines.** Subscribe to every `solana.*` topic, or a chosen list, and plug the records into your existing Kafka tooling.

## How it works

HyperPipes writes one message per decoded Solana program event into your destination, named after its table. Each consumer reads with that destination's at-least-once pattern (Kafka manual commits, Redis `XREADGROUP`/`XACK`, JetStream durable pull and ack) and calls `handle(event)` with the normalized `Event`. The commit or ack happens only after `handle()` returns, so a crash never loses an event, but it can deliver one twice. Use `event_id` to skip repeats.

## HyperPipes vs Program Streams: when to pick which

**Pick HyperPipes** when you want decoded Solana events to land in infrastructure you run (Kafka, Redpanda, Redis Streams, NATS JetStream or ClickHouse) and read them with the tools you already have. That is what this repo is for.

**Pick [Program Streams](https://nolimitnodes.com/products/program-streams)** when you want to read decoded Solana program streams directly over gRPC from your own client, with no broker in between.

## Repo layout

```
.
├── consumers/
│   ├── kafka_consumer.py      # Kafka or Redpanda, manual offset commits
│   ├── redis_streams.py       # Redis Streams consumer group, XACK, pending recovery
│   ├── nats_jetstream.py      # NATS JetStream durable pull consumer
│   └── clickhouse_query.py    # list HyperPipes tables, print newest rows
├── bridges/
│   ├── kafka_to_postgres.py   # Kafka -> Postgres jsonb, ON CONFLICT DO NOTHING
│   ├── kafka_to_s3.py         # Kafka -> gzipped JSON Lines on S3/R2/MinIO
│   └── kafka_to_webhook.py    # Kafka -> HTTPS POST with retries and HMAC
├── hyperpipes/
│   ├── __init__.py
│   ├── events.py              # Event(table, event_id, slot, payload) parsers
│   ├── kafka.py               # shared Kafka consumer config and record loop
│   └── config.py              # env and .env helpers
├── tests/
│   └── test_events.py         # parsing tests, no services needed
├── .env.example
├── requirements.txt
├── LICENSE                    # MIT
└── README.md
```

## FAQ

<details>
<summary><b>Can HyperPipes deliver Solana events to Postgres, S3 or a webhook?</b></summary>

Not directly. HyperPipes delivers to Redis Streams, NATS JetStream, ClickHouse, Kafka and Redpanda. To reach Postgres, S3 or a webhook, deliver to Kafka or Redpanda and run the matching bridge in `bridges/`. Each bridge commits its Kafka offset only after the data is safely written, so a restart resumes where it stopped.
</details>

<details>
<summary><b>How do I consume Solana events from Kafka in Python?</b></summary>

Run `consumers/kafka_consumer.py` with `KAFKA_BOOTSTRAP` pointing at your brokers. It subscribes to every `solana.*` topic, or the list in `HP_TOPICS`, using `confluent-kafka` with auto-commit off. Each record becomes an `Event` with table, event id, slot and payload, and its offset is committed after `handle()` returns.
</details>

<details>
<summary><b>Does the Kafka consumer work with Redpanda?</b></summary>

Yes. Redpanda speaks the Kafka protocol, so `consumers/kafka_consumer.py` and all three bridges work against Redpanda unchanged. Set `KAFKA_BOOTSTRAP` to your Redpanda brokers and, if needed, the SASL and TLS variables such as `KAFKA_SASL_MECHANISM` and `KAFKA_CA_LOCATION`. HyperPipes lists Kafka and Redpanda as separate destinations.
</details>

<details>
<summary><b>How do I avoid processing the same Solana event twice?</b></summary>

Make your handler idempotent with `event.event_id`. Every consumer commits or acks only after `handle()` returns, so after a crash, restart or rebalance a handled but uncommitted record is read again. The Postgres bridge uses `event_id` as the primary key with `ON CONFLICT DO NOTHING`. JetStream can also drop duplicates using `Nats-Msg-Id`.
</details>

<details>
<summary><b>What happens to Redis Streams entries after a crash?</b></summary>

They stay pending in the consumer group. On start, `consumers/redis_streams.py` reads with id `0`, which returns entries this consumer read but never acknowledged. Once none are left, it switches to `>` for new entries. Each entry is acknowledged with `XACK` only after `handle()` returns, so a crash does not lose one.
</details>

<details>
<summary><b>How are HyperPipes tables named in ClickHouse?</b></summary>

HyperPipes inserts one row per event into a table named after the last part of the HyperPipes table name. So `solana.spl_token.transfer_checked` lands in `<database>.transfer_checked`. Run `consumers/clickhouse_query.py` to list tables that have a `slot` column, with row counts and slot ranges, and pass a table name to print its 10 newest rows.
</details>

<details>
<summary><b>Are amounts in HyperPipes events in SOL or lamports?</b></summary>

Amounts are raw integers. SOL values are in lamports, so divide by 1e9 for SOL. Token amounts are in base units, so divide by 10 to the power of the mint's decimals. The handler example converts `sol_amount` on `solana.pump_fun.buy` from lamports to SOL this way before printing it.
</details>

## Learn more on NoLimitNodes Academy

- [Ways to get real-time Solana data, compared](https://nolimitnodes.com/academy/ways-to-get-real-time-solana-data-compared). Where delivery into your own Kafka, Redis or NATS fits among the options.
- [PumpFun graduations SQL workbook](https://nolimitnodes.com/academy/pumpfun-graduations-sql-workbook). SQL practice that carries over to querying events in ClickHouse or Postgres.
- [PumpFun WebSocket vs gRPC vs decoded stream](https://nolimitnodes.com/academy/pumpfun-websocket-vs-grpc-vs-decoded-stream). Context on decoded events such as `solana.pump_fun.buy`.
- [NoLimitNodes Academy](https://nolimitnodes.com/academy). The full set of guides and workbooks.

## Contributing

Issues and pull requests are welcome. New consumers should turn what they read into an `Event` with the helpers in `hyperpipes/events.py`, keep a replaceable `handle(event)`, and commit or ack only after it returns. Add parsing tests to `tests/test_events.py`.

## License

[MIT](./LICENSE).

## Related resources

- [HyperPipes](https://nolimitnodes.com/products/hyperpipes): the delivery service these consumers read from
- [Program Streams](https://nolimitnodes.com/products/program-streams): decoded Solana program streams you read over gRPC
- [Program Streams docs](https://nolimitnodes.com/docs/api-reference/program-streams/overview) and [payload formats](https://nolimitnodes.com/docs/api-reference/program-streams/payload-formats)
- [NoLimitNodes documentation](https://nolimitnodes.com/docs/)
- [every-solana-program-decoded](https://github.com/no-limit-nodes/every-solana-program-decoded): instruction and event reference pages for 37 programs
- [solana-programs-data-streaming-reference](https://github.com/no-limit-nodes/solana-programs-data-streaming-reference): gRPC stream clients in 7 languages
- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream)
- [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)
- [ClickHouse documentation](https://clickhouse.com/docs)

---

<p align="center">
  <b>Ready to get decoded Solana events into your own stack?</b><br>
  <a href="https://app.nolimitnodes.com/register">Register, get a 5-day free Pro trial, grab your API key →</a>
</p>
