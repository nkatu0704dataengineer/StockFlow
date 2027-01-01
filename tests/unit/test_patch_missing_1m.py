"""Offline unit tests for src.ingestion.patch_missing_1m."""

from datetime import datetime, timezone

import pandas as pd

from src.ingestion.patch_missing_1m import (
    clamp_lookback_hours,
    clean_1m_dataframe,
    find_missing_minutes,
)


class TestClampLookbackHours:
    def test_bounds_safely_within_yahoo_limit(self):
        assert clamp_lookback_hours(0) == 1
        assert clamp_lookback_hours(-10) == 1
        assert clamp_lookback_hours(48) == 48
        assert clamp_lookback_hours(500) == 160


class TestClean1mDataframeTimezone:
    def test_converts_est_winter_to_utc(self):
        idx = pd.DatetimeIndex(
            ["2026-01-15 09:30:15-05:00", "2026-01-15 09:31:00-05:00"],
            name="Datetime",
        )
        raw = pd.DataFrame(
            {
                "Open": [150.0, 151.0],
                "High": [152.0, 153.0],
                "Low": [149.5, 150.5],
                "Close": [151.0, 152.5],
                "Volume": [1000.0, 2000.0],
            },
            index=idx,
        )
        cleaned = clean_1m_dataframe(raw, "AAPL", "stock")
        assert str(cleaned["window_start"].dt.tz) == "UTC"
        # EST is UTC-5, and seconds are floored to minute boundary
        assert cleaned.iloc[0]["window_start"] == pd.Timestamp("2026-01-15 14:30:00+00:00")
        assert cleaned.iloc[1]["window_start"] == pd.Timestamp("2026-01-15 14:31:00+00:00")
        assert cleaned.iloc[0]["asset_class"] == "stock"

    def test_converts_edt_summer_to_utc(self):
        idx = pd.DatetimeIndex(["2026-07-15 09:30:00-04:00"], name="Datetime")
        raw = pd.DataFrame(
            {"Open": [200.0], "High": [201.0], "Low": [199.0], "Close": [200.5], "Volume": [500.0]},
            index=idx,
        )
        cleaned = clean_1m_dataframe(raw, "AAPL", "stock")
        # EDT is UTC-4
        assert cleaned.iloc[0]["window_start"] == pd.Timestamp("2026-07-15 13:30:00+00:00")


class TestFindMissingMinutes:
    def test_detects_mid_series_gap_and_respects_lookback(self):
        # Candidate minutes: 13:59 (before cutoff), 14:00, 14:01, 14:02, 14:03, 14:04
        minutes = pd.date_range("2026-01-15 13:59:00", periods=6, freq="min", tz="UTC")
        candidates = pd.DataFrame(
            {
                "symbol": ["AAPL"] * 6,
                "asset_class": ["stock"] * 6,
                "window_start": minutes,
                "open": [100.0] * 6,
                "high": [101.0] * 6,
                "low": [99.0] * 6,
                "close": [100.5] * 6,
                "volume": [10.0] * 6,
            }
        )
        # Existing DB has 14:00, 14:01, and 14:04 -> hole is at 14:02 and 14:03!
        existing = [
            datetime(2026, 1, 15, 14, 0, tzinfo=timezone.utc),
            datetime(2026, 1, 15, 14, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 15, 14, 4, tzinfo=timezone.utc),
        ]
        cutoff = datetime(2026, 1, 15, 14, 0, tzinfo=timezone.utc)

        missing = find_missing_minutes(candidates, existing, cutoff)
        found_ts = list(missing["window_start"])
        assert found_ts == [
            pd.Timestamp("2026-01-15 14:02:00+00:00"),
            pd.Timestamp("2026-01-15 14:03:00+00:00"),
        ]
