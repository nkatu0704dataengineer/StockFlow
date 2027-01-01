"""
Gold Stream Processor - PySpark Structured Streaming (UTC).

Reads cleaned trade events from the Silver Delta Lake table on AWS S3,
aggregates 1-minute OHLCV + VWAP + tick_count candles using stateful
watermarking in UTC, and writes results to PostgreSQL ``ohlcv_1m`` via
``foreachBatch``.

Streaming & Upsert Semantics
----------------------------
- ``spark.sql.session.timeZone`` is strictly locked to ``UTC``.
- With ``outputMode("update")`` + ``withWatermark("trade_time_ts", "5 minutes")``,
  Spark maintains the FULL cumulative aggregate state for each active
  ``(1m window, symbol, asset_class)`` inside the 5-minute watermark. Each
  micro-batch emits the complete updated candle for modified windows, so
  ``ON CONFLICT (symbol, window_start) DO UPDATE`` does NOT lose volume from
  earlier micro-batches of the same minute.
- Exceptions in ``foreachBatch`` roll back the PostgreSQL transaction and are
  re-raised so Spark NEVER advances ``checkpointLocation`` past a failed write.
- ``silver_stream.py`` uses insert-only Delta MERGE (zero file removals),
  keeping Silver append-compatible with Spark Structured Streaming.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
from datetime import timezone
from typing import Any, Callable, List, Optional, Tuple

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from src.config.settings import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    GOLD_WAIT_SILVER_SECONDS,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    S3_BUCKET_NAME,
    S3_REGION,
    validate_settings,
)

# Only configure Windows Hadoop helper when genuinely running on Windows
if os.name == "nt" and os.path.isdir(r"C:\hadoop"):
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    hadoop_bin = os.path.join(os.environ["HADOOP_HOME"], "bin")
    if hadoop_bin not in os.environ.get("PATH", "").split(os.pathsep):
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.streaming.gold")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
SILVER_URI = f"s3a://{S3_BUCKET_NAME}/silver/trades"
# Persistent S3 checkpoint by default (survives container rebuilds/restarts)
CHECKPOINT_DIR = os.getenv(
    "GOLD_CHECKPOINT_DIR",
    f"s3a://{S3_BUCKET_NAME}/checkpoints/gold_stream",
)

# ---------------------------------------------------------------------------
# PostgreSQL Setup (Canonical schema lives in infra/db/init.sql)
# ---------------------------------------------------------------------------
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

CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_symbol_window ON ohlcv_1m (symbol, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_window ON ohlcv_1m (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_asset_created ON ohlcv_1m (LOWER(asset_class), created_at DESC);
"""

UPSERT_SQL = """
INSERT INTO ohlcv_1m (
    symbol, asset_class, window_start, open, high, low, close, volume, vwap, tick_count
)
VALUES %s
ON CONFLICT (symbol, window_start) DO UPDATE SET
    asset_class = EXCLUDED.asset_class,
    open        = EXCLUDED.open,
    high        = EXCLUDED.high,
    low         = EXCLUDED.low,
    close       = EXCLUDED.close,
    volume      = EXCLUDED.volume,
    vwap        = EXCLUDED.vwap,
    tick_count  = EXCLUDED.tick_count,
    created_at  = NOW()
"""


# ---------------------------------------------------------------------------
# Pure Formatting & Aggregation Helpers (unit-testable offline)
# ---------------------------------------------------------------------------
def safe_round_optional(value: Any, digits: int = 6) -> Optional[float]:
    """Round finite numeric value, returning None for NaN/None (never 0.0)."""
    if value is None or pd.isna(value):
        return None
    fval = float(value)
    if pd.isna(fval) or fval != fval or fval in (float("inf"), float("-inf")):
        return None
    return round(fval, digits)


def build_gold_records(pdf: pd.DataFrame) -> List[Tuple[Any, ...]]:
    """
    Convert an aggregated Pandas micro-batch DataFrame into PostgreSQL tuples.

    Ensures UTC-aware ``window_start``, lowercase ``asset_class``, and strict
    NULL preservation for ``vwap`` (no NaN leakage, no fake 0.0).
    """
    if pdf.empty:
        return []

    records: List[Tuple[Any, ...]] = []
    for row in pdf.itertuples(index=False):
        ts = pd.Timestamp(row.window_start)
        if ts.tzinfo is None:
            ts = ts.tz_localize("UTC")
        else:
            ts = ts.tz_convert("UTC")

        records.append(
            (
                str(row.symbol).strip(),
                str(row.asset_class).strip().lower(),
                ts.to_pydatetime().astimezone(timezone.utc),
                round(float(row.open), 6),
                round(float(row.high), 6),
                round(float(row.low), 6),
                round(float(row.close), 6),
                round(float(row.volume), 6),
                safe_round_optional(row.vwap, 6),
                int(row.tick_count),
            )
        )
    return records


def aggregate_ohlcv_1m_pandas(trades_df: pd.DataFrame) -> pd.DataFrame:
    """
    Reference pure-Python 1-minute OHLCV + VWAP aggregator mirroring the Spark
    expression semantics (deterministic tie-break + safe VWAP) for offline tests.
    """
    cols = [
        "symbol",
        "asset_class",
        "window_start",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "tick_count",
    ]
    if trades_df.empty:
        return pd.DataFrame(columns=cols)

    df = trades_df.copy()
    df["trade_time_ts"] = pd.to_datetime(df["trade_time"], utc=True)
    df["window_start"] = df["trade_time_ts"].dt.floor("min")
    df["asset_class"] = df["asset_class"].astype(str).str.strip().str.lower()

    # Deterministic ordering matching Spark struct(source_timestamp, ingestion_timestamp, event_id, price)
    df = df.sort_values(
        by=["source_timestamp", "ingestion_timestamp", "event_id"],
        ascending=[True, True, True],
    )

    rows = []
    for (window_start, symbol, asset_class), grp in df.groupby(
        ["window_start", "symbol", "asset_class"], sort=True
    ):
        total_vol = float(grp["volume"].sum())
        vwap = (
            float((grp["price"] * grp["volume"]).sum()) / total_vol
            if total_vol > 0
            else None
        )
        rows.append(
            {
                "symbol": symbol,
                "asset_class": asset_class,
                "window_start": window_start,
                "open": float(grp["price"].iloc[0]),
                "high": float(grp["price"].max()),
                "low": float(grp["price"].min()),
                "close": float(grp["price"].iloc[-1]),
                "volume": total_vol,
                "vwap": vwap,
                "tick_count": int(len(grp)),
            }
        )
    return pd.DataFrame(rows, columns=cols)


# ---------------------------------------------------------------------------
# PostgreSQL Writer
# ---------------------------------------------------------------------------
def get_pg_connection():
    """Open PostgreSQL connection with session timezone locked to UTC."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        options="-c timezone=UTC",
    )


def init_database() -> None:
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
        conn.commit()
        logger.info("PostgreSQL ohlcv_1m table verified (TIMESTAMPTZ/UTC).")
    finally:
        conn.close()


def write_to_postgres_foreach(batch_df: Any, batch_id: int) -> None:
    """
    Persist each Spark micro-batch of 1-minute candles to PostgreSQL.

    Any database error triggers a rollback and is re-raised so Spark aborts
    the batch and retries from checkpoint without losing candles.
    """
    pdf = batch_df.toPandas()
    if pdf.empty:
        return

    records = build_gold_records(pdf)
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT_SQL, records)
        conn.commit()
        logger.info(
            "Batch %d: Upserted %d candles to PostgreSQL (symbols=%d).",
            batch_id,
            len(records),
            pdf["symbol"].nunique(),
        )
    except Exception as exc:
        conn.rollback()
        logger.error(
            "Batch %d: Failed writing %d candles to PostgreSQL (rolling back & re-raising): %s",
            batch_id,
            len(records),
            exc,
            exc_info=True,
        )
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Startup Guard: Wait for Silver Delta Table (prevents crash-loop on empty S3)
# ---------------------------------------------------------------------------
_MISSING_DELTA_MARKERS = (
    "DELTA_SCHEMA_NOT_SET",
    "is not a Delta table",
    "Path does not exist",
    "FileNotFoundException",
    "NoSuchKey",
)


def is_missing_delta_error(exc: Exception) -> bool:
    """Return True if exception indicates the Delta path/schema does not exist yet."""
    msg = str(exc)
    return any(marker in msg for marker in _MISSING_DELTA_MARKERS)


def _default_is_delta_table(spark: Any, silver_uri: str) -> bool:
    from delta.tables import DeltaTable

    return bool(DeltaTable.isDeltaTable(spark, silver_uri))


def wait_for_silver_table(
    spark: Any,
    silver_uri: str,
    poll_interval_s: int = GOLD_WAIT_SILVER_SECONDS,
    stop_event: Optional[threading.Event] = None,
    check_fn: Optional[Callable[[Any, str], bool]] = None,
) -> bool:
    """
    Poll until the Silver Delta Lake table exists at ``silver_uri`` or shutdown
    is requested via ``stop_event``.

    Returns True when the table is ready, or False if stopped cleanly before ready.
    Non-missing errors (e.g. IAM/AccessDenied/S3 credentials) are logged and re-raised
    rather than swallowed.
    """
    event = stop_event or threading.Event()
    checker = check_fn or _default_is_delta_table
    interval = max(1, int(poll_interval_s))

    while not event.is_set():
        try:
            if checker(spark, silver_uri):
                logger.info("Silver Delta table detected at %s.", silver_uri)
                return True
        except Exception as exc:
            if not is_missing_delta_error(exc):
                logger.error(
                    "Fatal error checking Silver Delta table at %s: %s",
                    silver_uri,
                    exc,
                    exc_info=True,
                )
                raise
            logger.debug("Silver Delta table not ready yet (%s): %s", silver_uri, exc)

        logger.info(
            "Waiting for Silver Delta table at %s (retry in %ds)...",
            silver_uri,
            interval,
        )
        if event.wait(interval):
            break

    logger.info("Shutdown requested while waiting for Silver Delta table.")
    return False


# ---------------------------------------------------------------------------
# Main Spark Application
# ---------------------------------------------------------------------------
def run_gold_stream() -> None:
    validate_settings("gold")
    init_database()

    stop_event = threading.Event()
    active_query: dict[str, Any] = {"query": None}

    def _signal_handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, shutting down Gold Stream...", signum)
        stop_event.set()
        q = active_query.get("query")
        if q is not None:
            try:
                q.stop()
            except Exception as exc:
                logger.debug("Error stopping streaming query: %s", exc)

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    # Lazy PySpark imports so offline unit tests can import pure helpers without JVM
    from pyspark.sql import SparkSession
    import pyspark.sql.functions as F

    logger.info("Initializing PySpark Session (UTC)...")
    spark_builder = (
        SparkSession.builder.appName("GoldStream_PySpark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4",
        )
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY_ID)
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{S3_REGION}.amazonaws.com")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "4")
    )

    ivy_cache = os.getenv("IVY_CACHE_DIR")
    if ivy_cache:
        spark_builder = spark_builder.config("spark.jars.ivy", ivy_cache)

    spark = spark_builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        if not wait_for_silver_table(
            spark,
            SILVER_URI,
            poll_interval_s=GOLD_WAIT_SILVER_SECONDS,
            stop_event=stop_event,
        ):
            return

        logger.info("Reading Silver Delta Lake stream from %s...", SILVER_URI)
        df = spark.readStream.format("delta").load(SILVER_URI)
        df = (
            df.withColumn("trade_time_ts", F.to_timestamp(F.col("trade_time")))
            .withColumn("asset_class", F.lower(F.col("asset_class")))
        )

        # Stateful 1-minute aggregation with 5-minute UTC watermark.
        # Open/Close tie-break deterministically on (source_timestamp, ingestion_timestamp, event_id).
        # VWAP guards against zero-volume division and yields SQL NULL instead of NaN/0.0.
        order_struct = F.struct(
            F.col("source_timestamp"),
            F.col("ingestion_timestamp"),
            F.col("event_id"),
            F.col("price"),
        )
        total_volume = F.sum(F.col("volume"))

        agg_df = (
            df.withWatermark("trade_time_ts", "5 minutes")
            .groupBy(
                F.window(F.col("trade_time_ts"), "1 minute"),
                F.col("symbol"),
                F.col("asset_class"),
            )
            .agg(
                F.min(order_struct).getField("price").alias("open"),
                F.max(F.col("price")).alias("high"),
                F.min(F.col("price")).alias("low"),
                F.max(order_struct).getField("price").alias("close"),
                total_volume.alias("volume"),
                F.when(
                    total_volume > 0,
                    F.sum(F.col("price") * F.col("volume")) / total_volume,
                )
                .otherwise(F.lit(None).cast("double"))
                .alias("vwap"),
                F.count("*").alias("tick_count"),
            )
            .withColumn("window_start", F.col("window.start"))
            .drop("window")
        )

        logger.info(
            "Starting Streaming Query to PostgreSQL | checkpoint=%s", CHECKPOINT_DIR
        )
        query = (
            agg_df.writeStream.outputMode("update")
            .foreachBatch(write_to_postgres_foreach)
            .option("checkpointLocation", CHECKPOINT_DIR)
            .trigger(processingTime="30 seconds")
            .start()
        )
        active_query["query"] = query
        query.awaitTermination()
    finally:
        spark.stop()
        logger.info("Gold Stream stopped cleanly.")


if __name__ == "__main__":
    try:
        run_gold_stream()
    except Exception as exc:
        logger.error("Gold Stream terminated with error: %s", exc, exc_info=True)
        sys.exit(1)
