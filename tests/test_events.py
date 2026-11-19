import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hyperpipes import from_headers, from_redis, table_from_key  # noqa: E402

PAYLOAD = {"table": "solana.spl_token.transfer_checked", "slot": 381204117, "source": "7xKX...9fQe", "amount": 2500000, "decimals": 6}


class RedisEntries(unittest.TestCase):
    def test_entry_with_payload_field(self):
        fields = {b"event_id": b"9f3c2e...b71a:0:0", b"slot": b"381204117", b"topic": b"solana.spl_token.transfer_checked", b"payload": json.dumps(PAYLOAD).encode()}
        e = from_redis(b"ds:solana.spl_token.transfer_checked", fields)
        self.assertEqual(e.table, "solana.spl_token.transfer_checked")
        self.assertEqual(e.event_id, "9f3c2e...b71a:0:0")
        self.assertEqual(e.slot, 381204117)
        self.assertEqual(e.payload["amount"], 2500000)
        self.assertEqual(e.program, "spl_token")
        self.assertEqual(e.name, "transfer_checked")

    def test_entry_with_data_field_and_no_topic(self):
        e = from_redis("ds:solana.pump_fun.buy", {"data": json.dumps({"slot": 5, "sol_amount": 1})})
        self.assertEqual(e.table, "solana.pump_fun.buy")
        self.assertEqual(e.slot, 5)
        self.assertIsNone(e.event_id)

    def test_key_prefix(self):
        self.assertEqual(table_from_key("ds:solana.x.y"), "solana.x.y")
        self.assertEqual(table_from_key("solana.x.y"), "solana.x.y")


class KafkaAndNats(unittest.TestCase):
    def test_kafka_record(self):
        e = from_headers("solana.pump_fun.buy", b"abc:0:1", {"X-Block-Num": b"42"}, json.dumps(PAYLOAD).encode())
        self.assertEqual((e.event_id, e.slot), ("abc:0:1", 42))

    def test_nats_message(self):
        e = from_headers("solana.pump_fun.buy", None, {"Nats-Msg-Id": "abc:0:1"}, json.dumps(PAYLOAD), id_header="Nats-Msg-Id")
        self.assertEqual(e.event_id, "abc:0:1")
        self.assertEqual(e.slot, 381204117)  # falls back to the payload's slot

    def test_no_headers(self):
        e = from_headers("solana.pump_fun.buy", None, None, b"")
        self.assertEqual((e.event_id, e.slot, e.payload), (None, None, {}))


if __name__ == "__main__":
    unittest.main()
