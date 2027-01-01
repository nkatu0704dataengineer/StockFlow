"""
Bronze Stream Consumer - Kafka -> S3 (UTC-Partitioned Parquet).

Consumes normalized TradeMessage records from ``finnhub_realtime_trades``
and flushes micro-batches to AWS S3 partitioned by UTC event date:

    s3://<bucket>/bronze/trades/year=YYYY/month=MM/day=DD/batch_<epoch>_<uuid>.parquet

Reliability & Backpressure
--------------------------
- Offsets are committed synchronously ONLY after a successful S3 upload
  (at-least-once delivery).
- On S3 failure, flush retries use exponential backoff (preventing tight retry
  storms) and Kafka consumption pauses automatically if the in-memory buffer
  reaches ``MAX_BUFFER_SIZE`` (preventing OOM).
"""

from __future__ import annotations

import json
import logging
import signal
import time
import uuid
from typing import Any, Dict, List

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError
import pandas as pd

from src.config.settings import (
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_TRADES,
    S3_BUCKET_NAME,
    S3_REGION,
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
logger = logging.getLogger("stockflow.streaming.bronze")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
CONSUMER_GROUP_ID = "stockflow-bronze-consumer"
BATCH_SIZE = 5_000
MAX_BUFFER_SIZE = 20_000
FLUSH_INTERVAL_SEC = 30
INITIAL_RETRY_BACKOFF_SEC = 5.0
MAX_RETRY_BACKOFF_SEC = 120.0
S3_BRONZE_PREFIX = "bronze/trades"


# ---------------------------------------------------------------------------
# Pure Partitioning Helper (unit-testable offline)
# ---------------------------------------------------------------------------
def partition_records_by_utc_date(
    records: List[Dict[str, Any]],
) -> List[tuple[tuple[str, str, str], pd.DataFrame]]:
    """
    Convert raw trade dicts into UTC date-partitioned DataFrames.

    Rows with invalid/missing ``source_timestamp`` are dropped with a warning
    so a single malformed record cannot poison-pill the entire batch.
    """
    if not records:
        return []

    df = pd.DataFrame(records)
    if "source_timestamp" not in df.columns:
        logger.warning("Dropping %d records missing 'source_timestamp'", len(df))
        return []

    trade_time = pd.to_datetime(
        pd.to_numeric(df["source_timestamp"], errors="coerce"),
        unit="ms",
        utc=True,
        errors="coerce",
    )
    valid_mask = trade_time.notna()
    dropped = int((~valid_mask).sum())
    if dropped > 0:
        logger.warning("Dropped %d records with invalid source_timestamp", dropped)

    if not valid_mask.any():
        return []

    valid_df = df.loc[valid_mask].copy()
    valid_ts = trade_time.loc[valid_mask]
    valid_df["_year"] = valid_ts.dt.strftime("%Y")
    valid_df["_month"] = valid_ts.dt.strftime("%m")
    valid_df["_day"] = valid_ts.dt.strftime("%d")

    partitions: List[tuple[tuple[str, str, str], pd.DataFrame]] = []
    for (year, month, day), group_df in valid_df.groupby(["_year", "_month", "_day"]):
        write_df = group_df.drop(columns=["_year", "_month", "_day"])
        partitions.append(((str(year), str(month), str(day)), write_df))
    return partitions


# ---------------------------------------------------------------------------
# S3 Writer
# ---------------------------------------------------------------------------
class S3ParquetWriter:
    """Writes micro-batch trade DataFrames to S3 as UTC-partitioned Parquet."""

    def __init__(self) -> None:
        self._s3_client = boto3.client(
            "s3",
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            region_name=S3_REGION,
        )
        self._bucket = S3_BUCKET_NAME
        self._total_files_written = 0
        self._total_records_written = 0

        logger.info(
            "S3 writer initialized -> s3://%s/%s | region: %s",
            self._bucket,
            S3_BRONZE_PREFIX,
            S3_REGION,
        )

    def write_batch(self, records: List[Dict[str, Any]]) -> bool:
        """Write records to S3 grouped by UTC event date; returns True on success."""
        if not records:
            return True

        try:
            partitions = partition_records_by_utc_date(records)
            if not partitions:
                # All records were malformed; acknowledge so consumer does not stall
                return True

            for (year, month, day), write_df in partitions:
                partition_path = (
                    f"{S3_BRONZE_PREFIX}/year={year}/month={month}/day={day}/"
                )
                batch_id = str(uuid.uuid4())[:8]
                epoch = int(time.time())
                s3_key = f"{partition_path}batch_{epoch}_{batch_id}.parquet"

                parquet_buffer = write_df.to_parquet(index=False)
                self._s3_client.put_object(
                    Bucket=self._bucket,
                    Key=s3_key,
                    Body=parquet_buffer,
                    ContentType="application/octet-stream",
                )

                self._total_files_written += 1
                self._total_records_written += len(write_df)

                logger.info(
                    "S3 WRITE -> s3://%s/%s | records: %d | size: %.1f KB",
                    self._bucket,
                    s3_key,
                    len(write_df),
                    len(parquet_buffer) / 1024,
                )

            return True

        except ClientError as exc:
            logger.error("S3 upload failed: %s", exc)
            return False
        except Exception as exc:
            logger.error("Batch write error: %s", exc, exc_info=True)
            return False

    @property
    def stats(self) -> Dict[str, int]:
        return {
            "total_files": self._total_files_written,
            "total_records": self._total_records_written,
        }


# ---------------------------------------------------------------------------
# Bronze Consumer
# ---------------------------------------------------------------------------
class BronzeStreamConsumer:
    """
    Kafka consumer with manual post-flush offset commit, exponential retry
    backoff on S3 failure, and partition pause/resume backpressure.
    """

    def __init__(self) -> None:
        validate_settings("bronze")

        self._consumer = self._build_consumer()
        self._writer = S3ParquetWriter()
        self._buffer: List[Dict[str, Any]] = []
        self._last_flush_time: float = time.monotonic()
        self._retry_backoff_sec: float = INITIAL_RETRY_BACKOFF_SEC
        self._next_retry_at: float = 0.0
        self._paused: bool = False
        self._running: bool = False
        self._total_consumed: int = 0

    @staticmethod
    def _build_consumer() -> Consumer:
        conf = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": CONSUMER_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.min.bytes": 1024,
            "fetch.wait.max.ms": 500,
            "max.poll.interval.ms": 300_000,
            "session.timeout.ms": 30_000,
        }
        consumer = Consumer(conf)
        logger.info(
            "Kafka consumer initialized -> %s | group: %s | topic: %s",
            KAFKA_BOOTSTRAP_SERVERS,
            CONSUMER_GROUP_ID,
            KAFKA_TOPIC_TRADES,
        )
        return consumer

    def _pause_consumption(self) -> None:
        if self._paused:
            return
        assigned = self._consumer.assignment()
        if assigned:
            self._consumer.pause(assigned)
            self._paused = True
            logger.warning(
                "Backpressure: paused %d Kafka partitions (buffer=%d >= max=%d)",
                len(assigned),
                len(self._buffer),
                MAX_BUFFER_SIZE,
            )

    def _resume_consumption(self) -> None:
        if not self._paused:
            return
        assigned = self._consumer.assignment()
        if assigned:
            self._consumer.resume(assigned)
            logger.info("Backpressure cleared: resumed %d Kafka partitions", len(assigned))
        self._paused = False

    def _should_flush(self) -> bool:
        if not self._buffer:
            return False
        now = time.monotonic()
        if self._next_retry_at > 0.0:
            return now >= self._next_retry_at
        if len(self._buffer) >= BATCH_SIZE:
            return True
        if now - self._last_flush_time >= FLUSH_INTERVAL_SEC:
            return True
        return False

    def _flush_buffer(self) -> None:
        if not self._buffer:
            self._last_flush_time = time.monotonic()
            return

        batch_size = len(self._buffer)
        logger.info("Flushing buffer -> %d records to S3...", batch_size)

        success = self._writer.write_batch(self._buffer)
        now = time.monotonic()

        if success:
            self._consumer.commit(asynchronous=False)
            self._buffer.clear()
            self._last_flush_time = now
            self._retry_backoff_sec = INITIAL_RETRY_BACKOFF_SEC
            self._next_retry_at = 0.0
            self._resume_consumption()
            logger.info(
                "Flush complete | Total consumed: %d | S3 stats: %s",
                self._total_consumed,
                self._writer.stats,
            )
        else:
            self._next_retry_at = now + self._retry_backoff_sec
            logger.error(
                "Flush FAILED - retaining %d records in buffer; next retry in %.1fs",
                batch_size,
                self._retry_backoff_sec,
            )
            self._retry_backoff_sec = min(
                MAX_RETRY_BACKOFF_SEC, self._retry_backoff_sec * 2.0
            )
            if len(self._buffer) >= MAX_BUFFER_SIZE:
                self._pause_consumption()

    def start(self) -> None:
        """Consume from Kafka and flush to S3 until stop() is called."""
        self._running = True
        self._consumer.subscribe([KAFKA_TOPIC_TRADES])
        logger.info(
            "BronzeStreamConsumer started | batch_size=%d | max_buffer=%d | flush_interval=%ds",
            BATCH_SIZE,
            MAX_BUFFER_SIZE,
            FLUSH_INTERVAL_SEC,
        )

        try:
            while self._running:
                # Poll keeps group heartbeats alive even when partitions are paused
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    if self._should_flush():
                        self._flush_buffer()
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(
                            "Reached end of partition %s [%d] at offset %d",
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                        )
                    else:
                        logger.error("Consumer error: %s", msg.error())
                    continue

                # Guard Kafka tombstone messages (value is None)
                raw_value = msg.value()
                if raw_value is None:
                    logger.debug(
                        "Skipping tombstone message at partition=%d offset=%d",
                        msg.partition(),
                        msg.offset(),
                    )
                    continue

                try:
                    trade_data = json.loads(raw_value.decode("utf-8"))
                    if not isinstance(trade_data, dict):
                        logger.warning(
                            "Skipping non-dict message at offset %d", msg.offset()
                        )
                        continue
                    self._buffer.append(trade_data)
                    self._total_consumed += 1
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    logger.warning(
                        "Skipped undecodable message at offset %d: %s",
                        msg.offset(),
                        exc,
                    )
                    continue

                if len(self._buffer) >= MAX_BUFFER_SIZE:
                    self._pause_consumption()

                if self._should_flush():
                    self._flush_buffer()

                if self._total_consumed % 1_000 == 0:
                    logger.info(
                        "Progress: %d messages consumed | buffer: %d",
                        self._total_consumed,
                        len(self._buffer),
                    )

        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            if self._buffer:
                self._next_retry_at = 0.0
                self._flush_buffer()
            self._consumer.close()
            logger.info(
                "BronzeStreamConsumer stopped | Total consumed: %d | S3 stats: %s",
                self._total_consumed,
                self._writer.stats,
            )

    def stop(self) -> None:
        """Signal the consumer loop to stop."""
        logger.info("Stopping BronzeStreamConsumer...")
        self._running = False


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> None:
    """Launch the Bronze stream consumer with graceful shutdown."""
    consumer = BronzeStreamConsumer()

    def _signal_handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, stopping...", signum)
        consumer.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    consumer.start()


if __name__ == "__main__":
    main()
