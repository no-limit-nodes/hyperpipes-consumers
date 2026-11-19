"""Turn what HyperPipes delivers into one plain Event, whatever the destination.

HyperPipes writes one message per decoded Solana program event. The table name (for example
solana.spl_token.transfer_checked) is the Redis stream key suffix, the NATS subject, the Kafka or
Redpanda topic, or the ClickHouse table. The event id travels as a Redis field, the NATS
Nats-Msg-Id header or the Kafka record key, and the slot as a Redis field or the X-Block-Num header.
The body is the decoded event as one JSON object.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class Event:
    """One decoded program event, as delivered by HyperPipes."""

    table: str
    """The HyperPipes table, such as solana.spl_token.transfer_checked."""
    event_id: str | None
    """Stable id of the event. Use it to make your consumer idempotent."""
    slot: int | None
    """The slot the event was in."""
    payload: dict[str, Any] = field(default_factory=dict)
    """The decoded event: accounts and arguments, raw integer amounts."""

    @property
    def program(self) -> str:
        """The program part of the table name, such as spl_token."""
        parts = self.table.split(".")
        return parts[1] if len(parts) >= 3 else ""

    @property
    def name(self) -> str:
        """The instruction or event part of the table name, such as transfer_checked."""
        return self.table.rsplit(".", 1)[-1]


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return str(value)


def _int(value: Any) -> int | None:
    text = _text(value)
    if text is None or text == "":
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _json(value: Any) -> dict[str, Any]:
    text = _text(value)
    if not text:
        return {}
    obj = json.loads(text)
    return obj if isinstance(obj, dict) else {"value": obj}


def _slot_from(payload: Mapping[str, Any]) -> int | None:
    return _int(payload.get("slot"))


def table_from_key(key: str, prefix: str = "ds:") -> str:
    """Strip the Redis key prefix from a stream key: ds:solana.x.y -> solana.x.y."""
    return key[len(prefix):] if prefix and key.startswith(prefix) else key


def from_redis(stream_key: str | bytes, fields: Mapping[Any, Any], prefix: str = "ds:") -> Event:
    """An entry read from a Redis stream (XREAD or XREADGROUP)."""
    f = {_text(k): v for k, v in fields.items()}
    body = f.get("payload", f.get("data"))
    payload = _json(body)
    table = _text(f.get("topic")) or table_from_key(_text(stream_key) or "", prefix)
    slot = _int(f.get("slot"))
    return Event(table=table, event_id=_text(f.get("event_id")), slot=slot if slot is not None else _slot_from(payload), payload=payload)


def from_headers(table: str, key: Any, headers: Mapping[str, Any] | None, value: Any, id_header: str | None = None) -> Event:
    """A Kafka or Redpanda record (key = event id), or a NATS message (id_header = Nats-Msg-Id)."""
    h = {k.lower(): v for k, v in (headers or {}).items()}
    payload = _json(value)
    event_id = _text(h.get(id_header.lower())) if id_header else _text(key)
    slot = _int(h.get("x-block-num"))
    return Event(table=table, event_id=event_id, slot=slot if slot is not None else _slot_from(payload), payload=payload)
