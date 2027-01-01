"""
Silver Stream Processor - Pure Python (Pandas + PyArrow + DeltaLake).

Reads raw Parquet trade batches from the Bronze layer in AWS S3, performs
data quality filtering, UTC normalization, lowercase asset_class enrichment,
and cross-batch idempotent deduplication into the Silver Delta Lake table.

Key Safety Guarantees
---------------------
- Single-writer S3 Delta mode is controlled via ``AWS_S3_ALLOW_UNSAFE_RENAME``
  from settings (NOT hardcoded). Do NOT run >1 Silver replica concurrently when
  unsafe rename is enabled without an external DynamoDB lock provider.
- Checkpoint persistence uses atomic temp-file + ``os.replace`` writes to a
  configurable durable path (``SILVER_CHECKPOINT_PATH``).
- Batch size is bounded by ``MAX_FILES_PER_BATCH`` to prevent OOM on backlogs.
- Existing Delta tables receive insert-only ``DeltaTable.merge`` on ``event_id``
  (``when_not_matched_insert_all``), ensuring cross-batch idempotency without
  rewriting/removing files so downstream Spark Structured Streaming remains
  100% append-compatible.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set

import boto3
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
import pandas as pd
import pyarrow as pa

from src.config.settings import (
    AWS_ACCESS_KEY_ID,
    AWS_S3_ALLOW_UNSAFE_RENAME,
    AWS_SECRET_ACCESS_KEY,
    MAX_FILES_PER_BATCH,
    S3_BUCKET_NAME,
    S3_REGION,
    SILVER_CHECKPOINT_PATH,
    normalize_asset_class,
    validate_settings,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.streaming.silver")

# ---------------------------------------------------------------------------
# Constants & Configuration
# ---------------------------------------------------------------------------
POLL_INTERVAL_SEC = 10
BRONZE_PREFIX = "bronze/trades/"
SILVER_URI = f"s3://{S3_BUCKET_NAME}/silver/trades"
SILVER_SCAN_DAYS = int(os.getenv("SILVER_SCAN_DAYS", "3"))
SILVER_FULL_SCAN = os.getenv("SILVER_FULL_SCAN", "false").strip().lower() == "true"

SILVER_COLUMNS = [
    "event_id",
    "symbol",
    "price",
    "volume",
    "source_timestamp",
    "ingestion_timestamp",
    "year",
    "month",
    "day",
    "trade_time",
    "asset_class",
]

# Explicit microsecond UTC Arrow schema compatible with both deltalake and delta-spark 3.1.0
SILVER_ARROW_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("symbol", pa.string()),
        ("price", pa.float64()),
        ("volume", pa.float64()),
        ("source_timestamp", pa.int64()),
        ("ingestion_timestamp", pa.int64()),
        ("year", pa.string()),
        ("month", pa.string()),
        ("day", pa.string()),
        ("trade_time", pa.timestamp("us", tz="UTC")),
        ("asset_class", pa.string()),
    ]
)


def _build_delta_storage_options() -> Dict[str, str]:
    """
    Build storage_options for deltalake.

    WARNING: AWS_S3_ALLOW_UNSAFE_RENAME=true is ONLY safe for a single Silver
    writer instance. Never scale silver-stream to multiple replicas without a
    Delta S3 lock provider (e.g., DynamoDB).
    """
    options = {
        "AWS_ACCESS_KEY_ID": AWS_ACCESS_KEY_ID,
        "AWS_SECRET_ACCESS_KEY": AWS_SECRET_ACCESS_KEY,
        "AWS_REGION": S3_REGION,
    }
    if AWS_S3_ALLOW_UNSAFE_RENAME == "true":
        options["AWS_S3_ALLOW_UNSAFE_RENAME"] = "true"
    return options


def _build_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=S3_REGION,
    )


# ---------------------------------------------------------------------------
# Atomic Checkpoint Management
# ---------------------------------------------------------------------------
def load_checkpoint(checkpoint_path: str = SILVER_CHECKPOINT_PATH) -> Set[str]:
    """Load set of processed Bronze S3 keys from checkpoint file."""
    if os.path.exists(checkpoint_path):
        try:
            with open(checkpoint_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
                return set(data.get("processed_files", []))
        except Exception as exc:
            logger.error("Error reading checkpoint %s: %s", checkpoint_path, exc)
    return set()


def save_checkpoint(
    processed_files: Set[str],
    checkpoint_path: str = SILVER_CHECKPOINT_PATH,
) -> None:
    """Atomically write checkpoint JSON via temp file + os.replace."""
    parent = os.path.dirname(os.path.abspath(checkpoint_path))
    if parent:
        os.makedirs(parent, exist_ok=True)

    tmp_path = f"{checkpoint_path}.tmp"
    payload = {"processed_files": sorted(processed_files)}
    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, checkpoint_path)
    except Exception as exc:
        logger.error("Error saving checkpoint %s: %s", checkpoint_path, exc)
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


# ---------------------------------------------------------------------------
# Pure Transformation & Predicate Helpers (unit-testable offline)
# ---------------------------------------------------------------------------
def clean_silver_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply Silver data quality rules, UTC conversion, lowercase asset_class
    enrichment, and intra-batch deduplication on ``event_id``.
    """
    if df.empty:
        return pd.DataFrame(columns=SILVER_COLUMNS)

    cleaned = df.copy()
    if "__index_level_0__" in cleaned.columns:
        cleaned = cleaned.drop(columns=["__index_level_0__"])

    for num_col in ("price", "volume", "source_timestamp", "ingestion_timestamp"):
        if num_col in cleaned.columns:
            cleaned[num_col] = pd.to_numeric(cleaned[num_col], errors="coerce")

    cleaned["symbol"] = cleaned["symbol"].astype("string").str.strip()
    cleaned["event_id"] = cleaned["event_id"].astype("string").str.strip()

    # Data quality filters
    valid_mask = (
        cleaned["event_id"].notna()
        & (cleaned["event_id"] != "")
        & cleaned["symbol"].notna()
        & (cleaned["symbol"] != "")
        & cleaned["price"].notna()
        & (cleaned["price"] > 0)
        & cleaned["volume"].notna()
        & (cleaned["volume"] > 0)
        & cleaned["source_timestamp"].notna()
        & (cleaned["source_timestamp"] > 0)
        & cleaned["ingestion_timestamp"].notna()
    )
    cleaned = cleaned.loc[valid_mask].copy()
    if cleaned.empty:
        return pd.DataFrame(columns=SILVER_COLUMNS)

    cleaned["source_timestamp"] = cleaned["source_timestamp"].astype("int64")
    cleaned["ingestion_timestamp"] = cleaned["ingestion_timestamp"].astype("int64")
    cleaned["trade_time"] = pd.to_datetime(
        cleaned["source_timestamp"], unit="ms", utc=True
    ).astype("datetime64[us, UTC]")

    # Derive/normalize partition columns from UTC event timestamp when absent
    if "year" not in cleaned.columns:
        cleaned["year"] = cleaned["trade_time"].dt.strftime("%Y")
    if "month" not in cleaned.columns:
        cleaned["month"] = cleaned["trade_time"].dt.strftime("%m")
    if "day" not in cleaned.columns:
        cleaned["day"] = cleaned["trade_time"].dt.strftime("%d")

    cleaned["year"] = cleaned["year"].astype(str)
    cleaned["month"] = cleaned["month"].astype(str)
    cleaned["day"] = cleaned["day"].astype(str)
    cleaned["event_id"] = cleaned["event_id"].astype(str)
    cleaned["symbol"] = cleaned["symbol"].astype(str)

    # Standardized lowercase asset_class ('stock' | 'crypto')
    cleaned["asset_class"] = cleaned["symbol"].map(normalize_asset_class)

    # Intra-batch deduplication
    cleaned = cleaned.drop_duplicates(subset=["event_id"], keep="first")

    return cleaned[SILVER_COLUMNS].reset_index(drop=True)


def build_merge_predicate(df: pd.DataFrame) -> str:
    """
    Build a partition-pruned Delta MERGE predicate on ``event_id``.

    Adding safe partition predicates on (asset_class, year, month, day) lets
    Delta skip unrelated partitions during cross-batch deduplication.
    """
    clauses = ["t.event_id = s.event_id"]
    for col in ("asset_class", "year", "month", "day"):
        values = sorted({str(v) for v in df[col].dropna().unique() if str(v).replace("-", "").isalnum()})
        if values:
            quoted = ", ".join(f"'{v}'" for v in values)
            clauses.append(f"t.{col} IN ({quoted})")
    return " AND ".join(clauses)


def build_scan_prefixes(
    now_utc: Optional[datetime] = None,
    scan_days: int = SILVER_SCAN_DAYS,
    full_scan: bool = SILVER_FULL_SCAN,
) -> List[str]:
    """Return S3 prefixes to scan (recent UTC day partitions or full bronze prefix)."""
    if full_scan or scan_days <= 0:
        return [BRONZE_PREFIX]

    ref = now_utc or datetime.now(timezone.utc)
    prefixes = []
    for offset in range(scan_days - 1, -1, -1):
        day = ref - timedelta(days=offset)
        prefixes.append(
            f"{BRONZE_PREFIX}year={day.year}/month={day.month:02d}/day={day.day:02d}/"
        )
    return prefixes


# ---------------------------------------------------------------------------
# S3 Polling & Delta Writing
# ---------------------------------------------------------------------------
def get_new_bronze_files(
    s3_client: Any,
    processed_files: Set[str],
    max_files: int = MAX_FILES_PER_BATCH,
) -> List[str]:
    """Poll S3 for unprocessed Bronze Parquet keys, capped at ``max_files``."""
    new_files: List[str] = []
    prefixes = build_scan_prefixes()
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        for prefix in prefixes:
            for page in paginator.paginate(Bucket=S3_BUCKET_NAME, Prefix=prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if key.endswith(".parquet") and key not in processed_files:
                        new_files.append(key)
    except ClientError as exc:
        logger.error("Failed to list S3 objects: %s", exc)
        return []

    new_files.sort()
    if len(new_files) > max_files:
        logger.info(
            "Found %d pending bronze files; capping micro-batch to %d files.",
            len(new_files),
            max_files,
        )
        return new_files[:max_files]
    return new_files


def _write_or_merge_delta(table: pa.Table, df: pd.DataFrame) -> None:
    """
    Create Silver Delta table on first write, or execute insert-only MERGE
    (``when_not_matched_insert_all``) on ``event_id`` for cross-batch idempotency.

    Because the merge only inserts unmatched rows (no updates/deletes), it
    produces append-only Delta commits compatible with Spark Structured Streaming.
    """
    storage_options = _build_delta_storage_options()
    table_exists = DeltaTable.is_deltatable(SILVER_URI, storage_options=storage_options)

    if not table_exists:
        logger.info("Initializing new Silver Delta Lake table at %s...", SILVER_URI)
        write_deltalake(
            SILVER_URI,
            table,
            mode="append",
            partition_by=["asset_class", "year", "month", "day"],
            storage_options=storage_options,
        )
        return

    dt = DeltaTable(SILVER_URI, storage_options=storage_options)
    predicate = build_merge_predicate(df)
    logger.info("Merging %d valid records into Silver Delta table (%s)...", len(df), SILVER_URI)
    metrics = (
        dt.merge(
            source=table,
            predicate=predicate,
            source_alias="s",
            target_alias="t",
        )
        .when_not_matched_insert_all()
        .execute()
    )
    logger.info("Delta MERGE complete | metrics=%s", metrics)


def process_files(file_keys: List[str]) -> bool:
    """Read a bounded batch of Bronze Parquet files, clean, and merge into Silver."""
    if not file_keys:
        return True

    logger.info("Processing micro-batch of %d Bronze files...", len(file_keys))

    s3fs_options = {
        "key": AWS_ACCESS_KEY_ID,
        "secret": AWS_SECRET_ACCESS_KEY,
        "client_kwargs": {"region_name": S3_REGION},
    }

    dfs: List[pd.DataFrame] = []
    try:
        for key in file_keys:
            s3_uri = f"s3://{S3_BUCKET_NAME}/{key}"
            df_part = pd.read_parquet(s3_uri, storage_options=s3fs_options)
            for part in key.split("/"):
                if "=" in part:
                    k, v = part.split("=", 1)
                    if k in ("year", "month", "day"):
                        df_part[k] = v
            dfs.append(df_part)
        raw_df = pd.concat(dfs, ignore_index=True)
    except Exception as exc:
        logger.error("Error reading Bronze files: %s", exc, exc_info=True)
        return False

    initial_count = len(raw_df)
    df = clean_silver_dataframe(raw_df)
    final_count = len(df)
    logger.info(
        "Filtered %d invalid/duplicate records; valid=%d",
        initial_count - final_count,
        final_count,
    )

    if final_count == 0:
        return True

    try:
        table = pa.Table.from_pandas(df, schema=SILVER_ARROW_SCHEMA, preserve_index=False)
        _write_or_merge_delta(table, df)
        logger.info("Successfully committed %d records to Silver Delta Lake.", final_count)
        return True
    except Exception as exc:
        logger.error("Error writing/merging to Delta Lake: %s", exc, exc_info=True)
        return False


# ---------------------------------------------------------------------------
# Main Loop
# ---------------------------------------------------------------------------
def run_silver_stream() -> None:
    validate_settings("silver")

    if AWS_S3_ALLOW_UNSAFE_RENAME != "true":
        logger.warning(
            "AWS_S3_ALLOW_UNSAFE_RENAME is not 'true'; S3 Delta writes without a "
            "lock client (e.g., DynamoDB) may fail unless configured."
        )

    s3_client = _build_s3_client()
    processed_files = load_checkpoint(SILVER_CHECKPOINT_PATH)
    logger.info(
        "Silver Stream started | checkpoint=%s (%d files) | max_batch=%d | scan_days=%d | full_scan=%s",
        SILVER_CHECKPOINT_PATH,
        len(processed_files),
        MAX_FILES_PER_BATCH,
        SILVER_SCAN_DAYS,
        SILVER_FULL_SCAN,
    )

    running = True

    def _signal_handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, shutting down Silver Stream...", signum)
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    while running:
        new_files = get_new_bronze_files(s3_client, processed_files, MAX_FILES_PER_BATCH)

        if new_files:
            success = process_files(new_files)
            if success:
                processed_files.update(new_files)
                save_checkpoint(processed_files, SILVER_CHECKPOINT_PATH)
                # If we hit the batch cap, immediately drain next batch without sleeping
                if len(new_files) >= MAX_FILES_PER_BATCH and running:
                    continue
        else:
            logger.debug("No new Bronze files found. Waiting...")

        for _ in range(POLL_INTERVAL_SEC):
            if not running:
                break
            time.sleep(1)

    logger.info("Silver Stream stopped.")


if __name__ == "__main__":
    try:
        run_silver_stream()
    except Exception as exc:
        logger.error("Silver Stream terminated with error: %s", exc, exc_info=True)
        sys.exit(1)
