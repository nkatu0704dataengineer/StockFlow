"""
Kafka message schema definitions for StockFlow.

Defines the standardized trade message structure used across
the entire pipeline: Producer -> Kafka -> Bronze -> Silver -> Gold.
"""

from __future__ import annotations

import json
import math
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional


def _parse_finite_float(value: Any, field_name: str) -> float:
    """Convert value to a finite float, rejecting None, booleans, NaN, and Inf."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"Non-finite {field_name}: {value!r}")
    return parsed


def _parse_positive_float(value: Any, field_name: str) -> float:
    """Convert value to a strictly positive finite float."""
    parsed = _parse_finite_float(value, field_name)
    if parsed <= 0:
        raise ValueError(f"Non-positive {field_name}: {value!r}")
    return parsed


def _parse_positive_int(value: Any, field_name: str) -> int:
    """Convert value to a positive integer epoch timestamp or trade ID."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"Non-finite {field_name}: {value!r}")
    parsed = int(value)
    if parsed <= 0:
        raise ValueError(f"Non-positive {field_name}: {value!r}")
    return parsed


def _parse_trade_conditions(raw_conditions: Any) -> List[str]:
    """Normalize Finnhub trade conditions ('c'), turning None/missing into []."""
    if not raw_conditions:
        return []
    if isinstance(raw_conditions, list):
        return [str(code) for code in raw_conditions if code is not None]
    return [str(raw_conditions)]


@dataclass(frozen=True)
class TradeMessage:
    """
    Normalized trade message published to Kafka.

    Transforms exchange WebSocket payloads (Finnhub or Binance) into a
    single canonical structure with fixed schema across Bronze/Silver/Gold.
    """

    symbol: str
    price: float
    volume: float
    source_timestamp: int
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    trade_conditions: List[str] = field(default_factory=list)
    ingestion_timestamp: int = field(default_factory=lambda: int(time.time() * 1000))

    def to_json(self) -> str:
        """Serialize to JSON string for Kafka producer."""
        return json.dumps(asdict(self), ensure_ascii=False)

    def to_bytes(self) -> bytes:
        """Serialize to UTF-8 bytes for Kafka producer value."""
        return self.to_json().encode("utf-8")

    @staticmethod
    def key_bytes(symbol: str) -> bytes:
        """
        Generate the Kafka message key from the symbol.

        Using symbol as key ensures all trades for the same ticker
        land on the same Kafka partition, preserving time ordering.
        """
        return symbol.encode("utf-8")

    @classmethod
    def from_finnhub(cls, raw: dict) -> TradeMessage:
        """
        Build a validated TradeMessage from a single Finnhub trade object.

        Finnhub WebSocket sends:
            {"p": 150.25, "s": "AAPL", "t": 1629837237123, "v": 12.5, "c": ["1"]}
        Note: Finnhub frequently sends ``"c": null`` for crypto pairs.
        """
        if not isinstance(raw, dict):
            raise TypeError(f"Expected dict trade payload, got {type(raw).__name__}")

        raw_symbol = raw.get("s")
        if not isinstance(raw_symbol, str) or not raw_symbol.strip():
            raise ValueError(f"Invalid symbol: {raw_symbol!r}")

        price = _parse_finite_float(raw.get("p"), "price")
        volume = _parse_finite_float(raw.get("v"), "volume")
        source_ts = _parse_positive_int(raw.get("t"), "source_timestamp")
        conditions = _parse_trade_conditions(raw.get("c") or [])

        return cls(
            symbol=raw_symbol.strip(),
            price=price,
            volume=volume,
            source_timestamp=source_ts,
            trade_conditions=conditions,
        )

    @classmethod
    def from_binance(cls, payload: dict) -> Optional[TradeMessage]:
        """
        Build a validated TradeMessage from a Binance public WebSocket payload.

        Supports both combined-stream envelopes:
            {"stream": "btcusdt@trade", "data": {"e": "trade", "s": "BTCUSDT", ...}}
        and raw trade payloads:
            {"e": "trade", "s": "BTCUSDT", "t": 12345, "p": "49058.78", "q": "0.01", "T": 1798818995119}

        Returns ``None`` for non-trade events (e.g., subscription acks or other event types).
        Uses Binance's per-symbol trade ID ``t`` in ``event_id`` to stay collision-free
        even when multiple trades occur within the same millisecond.
        """
        if not isinstance(payload, dict):
            raise TypeError(f"Expected dict payload, got {type(payload).__name__}")

        data = payload.get("data") if "stream" in payload and isinstance(payload.get("data"), dict) else payload

        if data.get("e") != "trade":
            return None

        raw_symbol = data.get("s")
        if not isinstance(raw_symbol, str) or not raw_symbol.strip():
            raise ValueError(f"Invalid Binance symbol: {raw_symbol!r}")

        canonical_symbol = raw_symbol.strip().upper()
        if not canonical_symbol.startswith("BINANCE:"):
            canonical_symbol = f"BINANCE:{canonical_symbol}"

        price = _parse_positive_float(data.get("p"), "price")
        volume = _parse_positive_float(data.get("q"), "volume")
        source_ts = _parse_positive_int(data.get("T"), "source_timestamp")

        raw_trade_id = data.get("t")
        if raw_trade_id is not None:
            trade_id = _parse_positive_int(raw_trade_id, "trade_id")
            event_id = f"binance:{canonical_symbol}:{trade_id}"
        else:
            event_id = str(uuid.uuid4())

        return cls(
            symbol=canonical_symbol,
            price=price,
            volume=volume,
            source_timestamp=source_ts,
            event_id=event_id,
            trade_conditions=[],
        )


def parse_binance_trade(payload: dict) -> Optional[Dict[str, Any]]:
    """
    Pure helper parsing a Binance WS trade payload into a canonical TradeMessage dict.

    Matches the exact 7-key schema of ``asdict(TradeMessage.from_finnhub(...))``:
    ``symbol``, ``price``, ``volume``, ``source_timestamp``, ``event_id``,
    ``trade_conditions``, ``ingestion_timestamp``.
    """
    msg = TradeMessage.from_binance(payload)
    return asdict(msg) if msg is not None else None
