"""Offline unit tests for src.ingestion.yahoo_batch."""

import pandas as pd
import pytest

from src.ingestion.yahoo_batch import (
    clean_daily_dataframe,
    map_symbol_to_yahoo,
    normalize_to_utc,
)


class TestMapSymbolToYahoo:
    @pytest.mark.parametrize(
        "finnhub_sym,expected",
        [
            ("AAPL", "AAPL"),
            (" MSFT ", "MSFT"),
            ("BINANCE:BTCUSDT", "BTC-USD"),
            ("BINANCE:ETHUSDC", "ETH-USD"),
            ("BINANCE:SOLBUSD", "SOL-USD"),
            ("BINANCE:ADAUSD", "ADA-USD"),
            ("BINANCE:DOGEBTC", "DOGEBTC"),
        ],
    )
    def test_symbol_mapping(self, finnhub_sym, expected):
        assert map_symbol_to_yahoo(finnhub_sym) == expected


class TestNormalizeToUtc:
    def test_naive_dates_localized_to_utc(self):
        s = pd.Series(["2026-01-15", "2026-01-16"])
        result = normalize_to_utc(s)
        assert str(result.dt.tz) == "UTC"
        assert result.iloc[0] == pd.Timestamp("2026-01-15 00:00:00+00:00")

    def test_tz_aware_series_converted_to_utc(self):
        s = pd.Series(pd.date_range("2026-01-15 09:30", periods=2, freq="D", tz="America/New_York"))
        result = normalize_to_utc(s)
        assert str(result.dt.tz) == "UTC"
        assert result.iloc[0] == pd.Timestamp("2026-01-15 14:30:00+00:00")


class TestCleanDailyDataframe:
    def test_flattens_multiindex_and_drops_any_missing_ohlcv(self):
        idx = pd.to_datetime(["2026-02-01", "2026-02-02", "2026-02-03"])
        idx.name = "Date"
        cols = pd.MultiIndex.from_tuples(
            [
                ("Open", "AAPL"),
                ("High", "AAPL"),
                ("Low", "AAPL"),
                ("Close", "AAPL"),
                ("Volume", "AAPL"),
            ]
        )
        raw = pd.DataFrame(
            [
                [100.0, 105.0, 99.0, 104.0, 1_000_000],
                [None, 106.0, 100.0, 105.0, 900_000],  # missing open -> must drop
                [105.0, 108.0, 104.0, 107.0, None],    # missing volume -> must drop
            ],
            index=idx,
            columns=cols,
        )

        cleaned = clean_daily_dataframe(raw, "AAPL")
        assert len(cleaned) == 1
        assert list(cleaned.columns) == ["symbol", "window_start", "open", "high", "low", "close", "volume"]
        assert cleaned.iloc[0]["symbol"] == "AAPL"
        assert str(cleaned["window_start"].dt.tz) == "UTC"
        assert cleaned.iloc[0]["window_start"] == pd.Timestamp("2026-02-01 00:00:00+00:00")
