"""Query the rows HyperPipes inserted into ClickHouse.

HyperPipes inserts one row per event into a table named after the last part of the HyperPipes table:
solana.spl_token.transfer_checked lands in <database>.transfer_checked. This script lists those
tables with their row counts and slot ranges, then prints the newest rows of one of them.

    CLICKHOUSE_HOST=localhost python consumers/clickhouse_query.py transfer_checked
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import clickhouse_connect  # noqa: E402

from hyperpipes import env, env_int  # noqa: E402


def client():
    return clickhouse_connect.get_client(
        host=env("CLICKHOUSE_HOST", "localhost"),
        port=env_int("CLICKHOUSE_PORT", 8123),
        username=env("CLICKHOUSE_USER", "default"),
        password=env("CLICKHOUSE_PASSWORD", ""),
        database=env("CLICKHOUSE_DATABASE", "default"),
        secure=env("CLICKHOUSE_SECURE", "false").lower() == "true",
    )


def tables_with_slot(ch, database: str) -> list[str]:
    """Tables in the database that have a slot column, which is how HyperPipes rows look."""
    rows = ch.query(
        "SELECT table FROM system.columns WHERE database = {db:String} AND name = 'slot' ORDER BY table",
        parameters={"db": database},
    ).result_rows
    return [r[0] for r in rows]


def main() -> None:
    ch = client()
    database = env("CLICKHOUSE_DATABASE", "default")
    tables = tables_with_slot(ch, database)
    for table in tables:
        count, lo, hi = ch.query(f"SELECT count(), min(slot), max(slot) FROM `{database}`.`{table}`").result_rows[0]
        print(f"{table:40} {count:>12,} rows   slots {lo} to {hi}")

    if len(sys.argv) > 1:
        table = sys.argv[1]
        if table not in tables:
            raise SystemExit(f"No table {table} with a slot column in {database}")
        result = ch.query(f"SELECT * FROM `{database}`.`{table}` ORDER BY slot DESC LIMIT 10")
        print("\n" + "\t".join(result.column_names))
        for row in result.result_rows:
            print("\t".join(str(v) for v in row))


if __name__ == "__main__":
    main()
