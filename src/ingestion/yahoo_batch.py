"""
Yahoo Finance Daily Batch Ingestion Script.

Fetches daily historical OHLCV data for watchlist symbols and upserts into
PostgreSQL ``ohlcv_daily`` (UTC TIMESTAMPTZ). Optionally backs up raw data
to S3 without letting S3 errors block database writes.
"""

from __future__ import annotations

import logging
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import yfinance as yf

from src.config.settings import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    S3_BUCKET_NAME,
    S3_REGION,
    WATCHLIST,
    validate_settings,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.ingestion.yahoo")

# Canonical schema lives in infra/db/init.sql (kept here as idempotent fallback).
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS ohlcv_daily (
    id              BIGSERIAL        PRIMARY KEY,
    symbol          VARCHAR(50)      NOT NULL,
    window_start    TIMESTAMPTZ      NOT NULL,
    open            DOUBLE PRECISION NOT NULL,
    high            DOUBLE PRECISION NOT NULL,
    low             DOUBLE PRECISION NOT NULL,
    close           DOUBLE PRECISION NOT NULL,
    volume          DOUBLE PRECISION NOT NULL,
    created_at      TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ohlcv_daily_symbol_window UNIQUE (symbol, window_start)
);
CREATE INDEX IF NOT EXISTS idx_ohlcv_daily_symbol_window ON ohlcv_daily (symbol, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_daily_window ON ohlcv_daily (window_start DESC);
"""

UPSERT_SQL = """
INSERT INTO ohlcv_daily (symbol, window_start, open, high, low, close, volume)
VALUES %s
ON CONFLICT (symbol, window_start) DO UPDATE SET
    open       = EXCLUDED.open,
    high       = EXCLUDED.high,
    low        = EXCLUDED.low,
    close      = EXCLUDED.close,
    volume     = EXCLUDED.volume,
    created_at = NOW()
"""

OHLCV_COLS = ["open", "high", "low", "close", "volume"]
FAILURE_EXIT_RATIO = 0.5


# ---------------------------------------------------------------------------
# Pure Transformation Helpers (unit-testable offline)
# ---------------------------------------------------------------------------
def map_symbol_to_yahoo(symbol: str) -> str:
    """Convert Finnhub symbol format to Yahoo Finance ticker format."""
    cleaned = symbol.strip()
    if cleaned.upper().startswith("BINANCE:"):
        pair = cleaned.split(":", 1)[1].upper()
        for quote in ("USDT", "USDC", "BUSD", "USD"):
            if pair.endswith(quote) and len(pair) > len(quote):
                return f"{pair[:-len(quote)]}-USD"
        return pair
    return cleaned


def normalize_to_utc(series: pd.Series) -> pd.Series:
    """Normalize a datetime Series to timezone-aware UTC timestamps."""
    ts = pd.to_datetime(series)
    if getattr(ts.dt, "tz", None) is not None:
        return ts.dt.tz_convert("UTC")
    return ts.dt.tz_localize("UTC")


def clean_daily_dataframe(df: pd.DataFrame, original_symbol: str) -> pd.DataFrame:
    """Standardize yfinance daily OHLCV DataFrame into UTC TIMESTAMPTZ records."""
    if df.empty:
        return pd.DataFrame(columns=["symbol", "window_start", *OHLCV_COLS])

    frame = df.reset_index().copy()
    if isinstance(frame.columns, pd.MultiIndex):
        frame.columns = [str(c[0]).lower() for c in frame.columns]
    else:
        frame.columns = [str(c).lower() for c in frame.columns]

    time_col = "date" if "date" in frame.columns else ("datetime" if "datetime" in frame.columns else None)
    if time_col is None:
        raise ValueError(f"Missing date/datetime column in yfinance frame: {list(frame.columns)}")

    missing_cols = [col for col in OHLCV_COLS if col not in frame.columns]
    if missing_cols:
        raise ValueError(f"Missing OHLCV columns {missing_cols} for {original_symbol}")

    frame["window_start"] = normalize_to_utc(frame[time_col])
    for col in OHLCV_COLS:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")

    cleaned = frame[["window_start", *OHLCV_COLS]].dropna(subset=["window_start", *OHLCV_COLS]).copy()
    cleaned["symbol"] = original_symbol
    cleaned = cleaned.drop_duplicates(subset=["symbol", "window_start"], keep="last")
    return cleaned[["symbol", "window_start", *OHLCV_COLS]]


# ---------------------------------------------------------------------------
# Database & S3 Helpers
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


def get_max_date(conn, symbol: str) -> Optional[datetime]:
    """Return latest UTC window_start for symbol in ohlcv_daily, or None."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(window_start) FROM ohlcv_daily WHERE symbol = %s",
            (symbol,),
        )
        res = cur.fetchone()
        if res and res[0] is not None:
            dt = res[0]
            if dt.tzinfo is None:
                return dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
    return None


def _backup_to_s3_best_effort(df_clean: pd.DataFrame, original_symbol: str) -> None:
    """Upload daily parquet backup to S3 using UTC partition path (never blocks DB)."""
    if not AWS_ACCESS_KEY_ID or not AWS_SECRET_ACCESS_KEY or not S3_BUCKET_NAME:
        logger.debug("Skipping S3 backup for %s (AWS credentials/bucket not configured).", original_symbol)
        return

    now_utc = datetime.now(timezone.utc)
    safe_symbol = original_symbol.replace(":", "_")
    s3_path = (
        f"s3://{S3_BUCKET_NAME}/Raw_yh/trades/"
        f"year={now_utc.year}/month={now_utc.month:02d}/day={now_utc.day:02d}/"
        f"{safe_symbol}_historical.parquet"
    )
    storage_options = {
        "key": AWS_ACCESS_KEY_ID,
        "secret": AWS_SECRET_ACCESS_KEY,
        "client_kwargs": {"region_name": S3_REGION},
    }
    try:
        logger.info("Backing up %d daily records to %s", len(df_clean), s3_path)
        df_clean.to_parquet(s3_path, index=False, storage_options=storage_options)
    except Exception as exc:
        logger.warning(
            "S3 backup failed for %s (continuing with PostgreSQL upsert): %s",
            original_symbol,
            exc,
        )


# ---------------------------------------------------------------------------
# Main Batch Job
# ---------------------------------------------------------------------------
def fetch_and_process() -> int:
    """Run incremental daily OHLCV sync and return process exit code (0 or 1)."""
    validate_settings("batch")

    symbols_map = {s: map_symbol_to_yahoo(s) for s in WATCHLIST}
    logger.info("Starting daily batch for %d symbols (UTC).", len(symbols_map))

    succeeded = 0
    failed = 0

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
        conn.commit()
        logger.info("Verified PostgreSQL table ohlcv_daily (TIMESTAMPTZ/UTC).")

        for original_symbol, yf_symbol in symbols_map.items():
            try:
                max_date = get_max_date(conn, original_symbol)
                if max_date is not None:
                    start_date_str = max_date.strftime("%Y-%m-%d")
                    logger.info("Incremental load for %s from %s (UTC)...", yf_symbol, start_date_str)
                    raw_df = yf.download(
                        yf_symbol,
                        start=start_date_str,
                        interval="1d",
                        auto_adjust=False,
                        progress=False,
                    )
                else:
                    logger.info("Full 3y load for %s...", yf_symbol)
                    raw_df = yf.download(
                        yf_symbol,
                        period="3y",
                        interval="1d",
                        auto_adjust=False,
                        progress=False,
                    )

                if raw_df is None or raw_df.empty:
                    logger.warning("No daily data returned for %s", yf_symbol)
                    succeeded += 1
                    continue

                df_clean = clean_daily_dataframe(raw_df, original_symbol)
                if df_clean.empty:
                    logger.warning("All daily rows dropped as invalid/NaN for %s", yf_symbol)
                    succeeded += 1
                    continue

                # Isolated best-effort S3 backup (must not block DB upsert)
                _backup_to_s3_best_effort(df_clean, original_symbol)

                records = [
                    (
                        row.symbol,
                        row.window_start.to_pydatetime(),
                        float(row.open),
                        float(row.high),
                        float(row.low),
                        float(row.close),
                        float(row.volume),
                    )
                    for row in df_clean.itertuples(index=False)
                ]

                logger.info(
                    "Upserting %d daily records into ohlcv_daily for %s...",
                    len(records),
                    original_symbol,
                )
                with conn.cursor() as cur:
                    execute_values(cur, UPSERT_SQL, records)
                conn.commit()
                succeeded += 1
                time.sleep(1.5)

            except Exception as exc:
                conn.rollback()
                failed += 1
                logger.error("Error processing %s (%s): %s", original_symbol, yf_symbol, exc)
    finally:
        conn.close()

    total = len(symbols_map)
    logger.info(
        "Daily batch finished | total=%d | succeeded=%d | failed=%d",
        total,
        succeeded,
        failed,
    )

    if total > 0 and (succeeded == 0 or (failed / total) > FAILURE_EXIT_RATIO):
        logger.error(
            "Daily batch exceeded failure threshold (failed=%d/%d); exiting with code 1.",
            failed,
            total,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(fetch_and_process())
