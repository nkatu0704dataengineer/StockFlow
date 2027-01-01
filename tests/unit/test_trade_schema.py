"""Offline unit tests for src.schemas.trade_schema."""

import json
from dataclasses import asdict
import pytest

from src.schemas.trade_schema import TradeMessage, parse_binance_trade


class TestTradeMessageFromFinnhub:
    def test_valid_stock_payload(self):
        raw = {"s": " AAPL ", "p": 185.5, "v": 100, "t": 1700000000123, "c": ["1", "12"]}
        msg = TradeMessage.from_finnhub(raw)
        assert msg.symbol == "AAPL"
        assert msg.price == 185.5
        assert msg.volume == 100.0
        assert msg.source_timestamp == 1700000000123
        assert msg.trade_conditions == ["1", "12"]
        assert msg.event_id
        assert msg.ingestion_timestamp > 0

        parsed = json.loads(msg.to_json())
        assert parsed["symbol"] == "AAPL"
        assert msg.to_bytes() == msg.to_json().encode("utf-8")
        assert TradeMessage.key_bytes("AAPL") == b"AAPL"

    def test_crypto_null_conditions_normalized_to_empty_list(self):
        raw = {"s": "BINANCE:BTCUSDT", "p": 65000.25, "v": 0.05, "t": 1700000000500, "c": None}
        msg = TradeMessage.from_finnhub(raw)
        assert msg.trade_conditions == []

    def test_missing_conditions_normalized_to_empty_list(self):
        raw = {"s": "BINANCE:ETHUSDT", "p": 3200.0, "v": 1.2, "t": 1700000000500}
        msg = TradeMessage.from_finnhub(raw)
        assert msg.trade_conditions == []

    @pytest.mark.parametrize(
        "bad_payload",
        [
            {"p": 100.0, "v": 1.0, "t": 1700000000000},  # missing symbol
            {"s": "   ", "p": 100.0, "v": 1.0, "t": 1700000000000},  # blank symbol
            {"s": "AAPL", "p": None, "v": 1.0, "t": 1700000000000},  # None price
            {"s": "AAPL", "p": float("nan"), "v": 1.0, "t": 1700000000000},  # NaN price
            {"s": "AAPL", "p": float("inf"), "v": 1.0, "t": 1700000000000},  # Inf price
            {"s": "AAPL", "p": True, "v": 1.0, "t": 1700000000000},  # bool price
            {"s": "AAPL", "p": 100.0, "v": False, "t": 1700000000000},  # bool volume
            {"s": "AAPL", "p": 100.0, "v": 1.0, "t": 0},  # zero timestamp
            {"s": "AAPL", "p": 100.0, "v": 1.0, "t": -100},  # negative timestamp
            {"s": "AAPL", "p": 100.0, "v": 1.0, "t": None},  # None timestamp
        ],
    )
    def test_invalid_fields_raise_value_error(self, bad_payload):
        with pytest.raises(ValueError):
            TradeMessage.from_finnhub(bad_payload)

    def test_non_dict_payload_raises_type_error(self):
        with pytest.raises(TypeError):
            TradeMessage.from_finnhub(["not", "a", "dict"])  # type: ignore[arg-type]


class TestParseBinanceTrade:
    def test_combined_stream_envelope_matches_finnhub_schema_exactly(self):
        fh = asdict(
            TradeMessage.from_finnhub(
                {"s": "AAPL", "p": 150.0, "v": 10.0, "t": 1700000000123, "c": ["1"]}
            )
        )
        envelope = {
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "E": 1798818995120,
                "s": "BTCUSDT",
                "t": 987654321,
                "p": "49058.78000000",
                "q": "0.00579000",
                "T": 1798818995119,
            },
        }
        bn = parse_binance_trade(envelope)
        assert bn is not None
        assert set(bn.keys()) == set(fh.keys())
        assert bn["symbol"] == "BINANCE:BTCUSDT"
        assert bn["price"] == pytest.approx(49058.78)
        assert bn["volume"] == pytest.approx(0.00579)
        assert bn["source_timestamp"] == 1798818995119
        assert bn["trade_conditions"] == []
        assert bn["event_id"] == "binance:BINANCE:BTCUSDT:987654321"

    def test_raw_payload_and_distinct_event_id_same_millisecond(self):
        raw1 = {"e": "trade", "s": "ethusdt", "t": 1001, "p": "3100.5", "q": "1.25", "T": 1798818995119}
        raw2 = {"e": "trade", "s": "ethusdt", "t": 1002, "p": "3100.6", "q": "0.50", "T": 1798818995119}
        m1 = parse_binance_trade(raw1)
        m2 = parse_binance_trade(raw2)
        assert m1 is not None and m2 is not None
        assert m1["symbol"] == "BINANCE:ETHUSDT"
        assert m1["source_timestamp"] == m2["source_timestamp"]
        assert m1["event_id"] != m2["event_id"]

    def test_non_trade_events_return_none(self):
        assert parse_binance_trade({"result": None, "id": 1}) is None
        assert parse_binance_trade({"stream": "btcusdt@kline_1m", "data": {"e": "kline"}}) is None

    @pytest.mark.parametrize(
        "bad_data",
        [
            {"e": "trade", "s": "", "t": 1, "p": "100", "q": "1", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "0", "q": "1", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "-5", "q": "1", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "nan", "q": "1", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "100", "q": "0", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "100", "q": "-0.1", "T": 1700000000000},
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": "100", "q": "1"},  # missing T
            {"e": "trade", "s": "BTCUSDT", "t": 1, "p": None, "q": "1", "T": 1700000000000},
        ],
    )
    def test_invalid_binance_trade_raises_value_error(self, bad_data):
        with pytest.raises(ValueError):
            parse_binance_trade(bad_data)
