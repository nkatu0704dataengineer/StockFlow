"""Offline unit tests for src.streaming.gold_stream."""

from datetime import timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.streaming import gold_stream


class TestAggregateOhlcv1m:
    def test_deterministic_tie_break_on_same_millisecond(self):
        # Three trades at the EXACT same source_timestamp (same ms):
        # Earlier ingestion/event_id has price 105.0 (NOT min!),
        # Middle has price 100.0 (lowest),
        # Last ingestion/event_id has price 102.0 (NOT max!).
        trades = pd.DataFrame(
            [
                {
                    "event_id": "id-b",
                    "symbol": "NVDA",
                    "asset_class": "Stock",
                    "price": 100.0,
                    "volume": 2.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000010,
                    "trade_time": "2023-11-14T22:13:20Z",
                },
                {
                    "event_id": "id-a",
                    "symbol": "NVDA",
                    "asset_class": "Stock",
                    "price": 105.0,
                    "volume": 1.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000005,
                    "trade_time": "2023-11-14T22:13:20Z",
                },
                {
                    "event_id": "id-c",
                    "symbol": "NVDA",
                    "asset_class": "Stock",
                    "price": 102.0,
                    "volume": 3.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000010,
                    "trade_time": "2023-11-14T22:13:20Z",
                },
            ]
        )

        agg = gold_stream.aggregate_ohlcv_1m_pandas(trades)
        assert len(agg) == 1
        row = agg.iloc[0]
        assert row["asset_class"] == "stock"
        assert row["open"] == 105.0   # First by (source_ts, ingestion_ts, event_id)
        assert row["high"] == 105.0
        assert row["low"] == 100.0
        assert row["close"] == 102.0  # Last by (source_ts, ingestion_ts, event_id)
        assert row["volume"] == 6.0
        assert row["tick_count"] == 3
        expected_vwap = (105.0 * 1.0 + 100.0 * 2.0 + 102.0 * 3.0) / 6.0
        assert row["vwap"] == pytest.approx(expected_vwap)

    def test_zero_volume_yields_none_vwap(self):
        trades = pd.DataFrame(
            [
                {
                    "event_id": "e1",
                    "symbol": "AAPL",
                    "asset_class": "stock",
                    "price": 150.0,
                    "volume": 0.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000001,
                    "trade_time": "2023-11-14T22:13:20Z",
                }
            ]
        )
        agg = gold_stream.aggregate_ohlcv_1m_pandas(trades)
        assert agg.iloc[0]["vwap"] is None


class TestBuildGoldRecords:
    def test_preserves_none_for_null_and_nan_vwap_never_zero(self):
        pdf = pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "asset_class": "Stock",
                    "window_start": pd.Timestamp("2026-01-15 14:30:00", tz="UTC"),
                    "open": 150.0,
                    "high": 151.0,
                    "low": 149.0,
                    "close": 150.5,
                    "volume": 10.0,
                    "vwap": None,
                    "tick_count": 2,
                },
                {
                    "symbol": "BINANCE:BTCUSDT",
                    "asset_class": "Crypto",
                    "window_start": pd.Timestamp("2026-01-15 14:31:00"),
                    "open": 60000.0,
                    "high": 60100.0,
                    "low": 59900.0,
                    "close": 60050.0,
                    "volume": 0.5,
                    "vwap": float("nan"),
                    "tick_count": 5,
                },
            ]
        )

        records = gold_stream.build_gold_records(pdf)
        assert len(records) == 2
        # Tuple index 8 is vwap, index 1 is asset_class, index 2 is window_start
        assert records[0][1] == "stock"
        assert records[0][2].tzinfo == timezone.utc
        assert records[0][8] is None
        assert records[1][1] == "crypto"
        assert records[1][2].tzinfo == timezone.utc
        assert records[1][8] is None


class TestForeachBatchErrorHandling:
    def test_write_to_postgres_foreach_rolls_back_and_reraises(self, monkeypatch):
        fake_batch = MagicMock()
        fake_batch.toPandas.return_value = pd.DataFrame(
            [
                {
                    "symbol": "AAPL",
                    "asset_class": "stock",
                    "window_start": pd.Timestamp("2026-01-15 14:30:00", tz="UTC"),
                    "open": 150.0,
                    "high": 151.0,
                    "low": 149.0,
                    "close": 150.5,
                    "volume": 10.0,
                    "vwap": 150.25,
                    "tick_count": 3,
                }
            ]
        )

        fake_conn = MagicMock()
        monkeypatch.setattr(gold_stream, "get_pg_connection", lambda: fake_conn)
        monkeypatch.setattr(
            gold_stream,
            "execute_values",
            MagicMock(side_effect=RuntimeError("DB connection lost")),
        )

        with pytest.raises(RuntimeError, match="DB connection lost"):
            gold_stream.write_to_postgres_foreach(fake_batch, batch_id=7)

        fake_conn.rollback.assert_called_once()
        fake_conn.close.assert_called_once()


class TestWaitForSilverTable:
    def test_retries_on_false_and_missing_delta_error_then_succeeds(self):
        import threading

        calls = {"n": 0}

        def fake_check(spark, uri):
            calls["n"] += 1
            if calls["n"] == 1:
                return False
            if calls["n"] == 2:
                raise RuntimeError("[DELTA_SCHEMA_NOT_SET] Table schema is not set.")
            return True

        ready = gold_stream.wait_for_silver_table(
            spark=None,
            silver_uri="s3a://bucket/silver/trades",
            poll_interval_s=0,
            stop_event=threading.Event(),
            check_fn=fake_check,
        )
        assert ready is True
        assert calls["n"] == 3

    def test_returns_false_immediately_when_stop_event_is_set(self):
        import threading

        stop = threading.Event()

        def fake_check(spark, uri):
            stop.set()
            return False

        ready = gold_stream.wait_for_silver_table(
            spark=None,
            silver_uri="s3a://bucket/silver/trades",
            poll_interval_s=10,
            stop_event=stop,
            check_fn=fake_check,
        )
        assert ready is False

    def test_reraises_fatal_iam_or_auth_error(self):
        import threading

        def fake_check(spark, uri):
            raise RuntimeError("com.amazonaws.services.s3.model.AmazonS3Exception: Access Denied (403)")

        with pytest.raises(RuntimeError, match="Access Denied"):
            gold_stream.wait_for_silver_table(
                spark=None,
                silver_uri="s3a://bucket/silver/trades",
                poll_interval_s=1,
                stop_event=threading.Event(),
                check_fn=fake_check,
            )
