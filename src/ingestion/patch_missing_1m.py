"""
Yahoo Finance 1-Minute Backfill (The Healer).

Performs true UTC gap detection over a configurable lookback window
(default 48h, capped at Yahoo Finance's 7-day 1m limit) and inserts ONLY
missing 1-minute candles into PostgreSQL ``ohlcv_1m`` using
``ON CONFLICT (symbol, window_start) DO NOTHING`` so real-time candles are
never overwritten.
"""

from __future__ import annotations

import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Iterable, Set

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import yfinance as yf

from src.config.settings import (
    PATCH_LOOKBACK_HOURS,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    WATCHLIST,
    normalize_asset_class,
    validate_settings,
)
from src.ingestion.yahoo_batch import map_symbol_to_yahoo, normalize_to_utc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.ingestion.patch1m")

# Canonical schema lives in infra/db/init.sql (kept here as idempotent fallback).
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS ohlcv_1m (
    id              BIGSERIAL        PRIMARY KEY,
    symbol          VARCHAR(50)      NOT NULL,
    asset_class     VARCHAR(20)      NOT NULL,
    window_start    TIMESTAMPTZ      NOT NULL,
    open            DOUBLE PRECISION NOT NULL,
    high            DOUBLE PRECISION NOT NULL,
    low             DOUBLE PRECISION NOT NULL,
    close           DOUBLE PRECISION NOT NULL,
    volume          DOUBLE PRECISION NOT NULL,
    vwap            DOUBLE PRECISION,
    tick_count      INTEGER          NOT NULL,
    created_at      TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ohlcv_1m_symbol_window UNIQUE (symbol, window_start)
);
"""

# Healer MUST only fill missing candles and never overwrite real-time stream candles.
# vwap is stored as NULL (Yahoo does not provide true tick-level VWAP).
# tick_count is 0 (column is NOT NULL in init.sql) to unambiguously mark backfilled rows
# vs real-time streamed candles (which always have tick_count >= 1).
INSERT_MISSING_1M_SQL = """
INSERT INTO ohlcv_1m (
    symbol, asset_class, window_start, open, high, low, close, volume, vwap, tick_count
)
VALUES %s
ON CONFLICT (symbol, window_start) DO NOTHING
"""

OHLCV_COLS = ["open", "high", "low", "close", "volume"]
MAX_YF_1M_LOOKBACK_HOURS = 160  # Safely inside Yahoo Finance's 7-day (168h) 1m window
FAILURE_EXIT_RATIO = 0.5


# ---------------------------------------------------------------------------
# Pure Gap-Detection & Transformation Helpers (unit-testable offline)
# ---------------------------------------------------------------------------
def clamp_lookback_hours(hours: int) -> int:
    """Clamp lookback hours safely into [1, MAX_YF_1M_LOOKBACK_HOURS]."""
    return max(1, min(int(hours), MAX_YF_1M_LOOKBACK_HOURS))


def clean_1m_dataframe(
    df: pd.DataFrame,
    original_symbol: str,
    asset_class: str,
) -> pd.DataFrame:
    """Standardize yfinance 1m OHLCV frame into UTC-floored minute candles."""
    expected_cols = ["symbol", "asset_class", "window_start", *OHLCV_COLS]
    if df is None or df.empty:
        return pd.DataFrame(columns=expected_cols)

    frame = df.reset_index().copy()
    if isinstance(frame.columns, pd.MultiIndex):
        frame.columns = [str(c[0]).lower() for c in frame.columns]
    else:
        frame.columns = [str(c).lower() for c in frame.columns]

    time_col = "datetime" if "datetime" in frame.columns else ("date" if "date" in frame.columns else None)
    if time_col is None:
        raise ValueError(f"Could not find datetime/date column in {list(frame.columns)}")

    missing_cols = [col for col in OHLCV_COLS if col not in frame.columns]
    if missing_cols:
        raise ValueError(f"Missing OHLCV columns {missing_cols} for {original_symbol}")

    # Crucial: convert US stock America/New_York and crypto UTC both to UTC TIMESTAMPTZ
    frame["window_start"] = normalize_to_utc(frame[time_col]).dt.floor("min")
    for col in OHLCV_COLS:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")

    cleaned = frame[["window_start", *OHLCV_COLS]].dropna(subset=["window_start", *OHLCV_COLS]).copy()
    cleaned["symbol"] = original_symbol
    cleaned["asset_class"] = asset_class
    cleaned = cleaned.drop_duplicates(subset=["symbol", "window_start"], keep="last")
    return cleaned[expected_cols]


def find_missing_minutes(
    candidate_df: pd.DataFrame,
    existing_timestamps: Iterable[datetime],
    window_start_utc: datetime,
) -> pd.DataFrame:
    """
    Return only candidate 1m rows inside [window_start_utc, now) that are absent
    from ``existing_timestamps`` (true gap detection, including mid-series holes).
    """
    if candidate_df.empty:
        return candidate_df

    cutoff_ts = pd.Timestamp(window_start_utc)
    if cutoff_ts.tzinfo is None:
        cutoff_ts = cutoff_ts.tz_localize("UTC")
    else:
        cutoff_ts = cutoff_ts.tz_convert("UTC")

    existing_utc: Set[pd.Timestamp] = set()
    for ts in existing_timestamps:
        pts = pd.Timestamp(ts)
        if pts.tzinfo is None:
            pts = pts.tz_localize("UTC")
        else:
            pts = pts.tz_convert("UTC")
        existing_utc.add(pts.floor("min"))

    in_window = candidate_df[candidate_df["window_start"] >= cutoff_ts]
    if existing_utc:
        return in_window[~in_window["window_start"].isin(existing_utc)].copy()
    return in_window.copy()


# ---------------------------------------------------------------------------
# Database Helpers
# ---------------------------------------------------------------------------
def get_pg_connection():
    """Create a PostgreSQL connection with session timezone locked to UTC."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        options="-c timezone=UTC",
    )


def get_existing_1m_windows(conn, symbol: str, since_utc: datetime) -> Set[datetime]:
    """Fetch all existing UTC window_start timestamps for symbol since ``since_utc``."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT window_start
            FROM ohlcv_1m
            WHERE symbol = %s AND window_start >= %s
            """,
            (symbol, since_utc),
        )
        rows = cur.fetchall()
    return {row[0] for row in rows if row and row[0] is not None}


# ---------------------------------------------------------------------------
# Main Healer Job
# ---------------------------------------------------------------------------
def patch_missing(lookback_hours: int = PATCH_LOOKBACK_HOURS) -> int:
    """Detect and heal missing 1m candles across watchlist; return exit code (0 or 1)."""
    validate_settings("healer")

    effective_hours = clamp_lookback_hours(lookback_hours)
    now_utc = datetime.now(timezone.utc)
    since_utc = (now_utc - timedelta(hours=effective_hours)).replace(second=0, microsecond=0)
    # Fetch slightly earlier date boundary from yfinance to avoid date-string truncation issues
    yf_start_str = (since_utc - timedelta(days=1)).strftime("%Y-%m-%d")

    symbols_map = {
        s: (map_symbol_to_yahoo(s), normalize_asset_class(s))
        for s in WATCHLIST
    }
    logger.info(
        "Starting 1m gap healer | symbols=%d | lookback=%dh | since=%s",
        len(symbols_map),
        effective_hours,
        since_utc.isoformat(),
    )

    succeeded = 0
    failed = 0
    total_patched = 0

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
        conn.commit()

        for original_symbol, (yf_symbol, asset_class) in symbols_map.items():
            try:
                existing_windows = get_existing_1m_windows(conn, original_symbol, since_utc)
                raw_df = yf.download(
                    yf_symbol,
                    start=yf_start_str,
                    interval="1m",
                    auto_adjust=False,
                    progress=False,
                )

                if raw_df is None or raw_df.empty:
                    logger.warning("No 1m data returned for %s since %s", yf_symbol, yf_start_str)
                    succeeded += 1
                    continue

                candidates = clean_1m_dataframe(raw_df, original_symbol, asset_class)
                missing_df = find_missing_minutes(candidates, existing_windows, since_utc)

                if missing_df.empty:
                    logger.info("No missing 1m gaps for %s (existing=%d).", original_symbol, len(existing_windows))
                    succeeded += 1
                    continue

                records = [
                    (
                        row.symbol,
                        row.asset_class,
                        row.window_start.to_pydatetime(),
                        float(row.open),
                        float(row.high),
                        float(row.low),
                        float(row.close),
                        float(row.volume),
                        None,  # vwap is NULL for Yahoo-patched candles
                        0,     # tick_count=0 marks backfilled candles (NOT NULL column)
                    )
                    for row in missing_df.itertuples(index=False)
                ]

                logger.info(
                    "Healing %d missing 1m candles for %s (existing=%d)...",
                    len(records),
                    original_symbol,
                    len(existing_windows),
                )
                with conn.cursor() as cur:
                    execute_values(cur, INSERT_MISSING_1M_SQL, records)
                conn.commit()
                total_patched += len(records)
                succeeded += 1
                time.sleep(1.5)

            except Exception as exc:
                conn.rollback()
                failed += 1
                logger.error("Error healing %s (%s): %s", original_symbol, yf_symbol, exc)
    finally:
        conn.close()

    total = len(symbols_map)
    logger.info(
        "1m gap healer finished | total=%d | succeeded=%d | failed=%d | patched_rows=%d",
        total,
        succeeded,
        failed,
        total_patched,
    )

    if total > 0 and (succeeded == 0 or (failed / total) > FAILURE_EXIT_RATIO):
        logger.error(
            "1m healer exceeded failure threshold (failed=%d/%d); exiting with code 1.",
            failed,
            total,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(patch_missing())
