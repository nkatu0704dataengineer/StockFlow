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
from typing import Any, List


def _parse_finite_float(value: Any, field_name: str) -> float:
    """Convert value to a finite float, rejecting None, booleans, NaN, and Inf."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}: {value!r}")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"Non-finite {field_name}: {value!r}")
    return parsed


def _parse_positive_int(value: Any, field_name: str) -> int:
    """Convert value to a positive integer epoch timestamp."""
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

    Transforms Finnhub's compact WebSocket payload (single-letter keys
    like 'p', 's', 't', 'v', 'c') into a self-documenting structure.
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
