"""Offline unit & local Delta Lake tests for src.streaming.silver_stream."""

import glob
import json
import os

from deltalake import DeltaTable, write_deltalake
import pandas as pd
import pyarrow as pa

from src.streaming.silver_stream import (
    SILVER_ARROW_SCHEMA,
    build_merge_predicate,
    clean_silver_dataframe,
    load_checkpoint,
    save_checkpoint,
)


class TestCleanSilverDataframe:
    def test_filters_anomalies_dedups_and_lowercases_asset_class(self):
        raw = pd.DataFrame(
            [
                # Valid stock
                {
                    "event_id": "e1",
                    "symbol": "AAPL",
                    "price": 180.0,
                    "volume": 10.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000050,
                    "year": "2023",
                    "month": "11",
                    "day": "14",
                },
                # Intra-batch duplicate event_id
                {
                    "event_id": "e1",
                    "symbol": "AAPL",
                    "price": 180.0,
                    "volume": 10.0,
                    "source_timestamp": 1700000000000,
                    "ingestion_timestamp": 1700000000050,
                    "year": "2023",
                    "month": "11",
                    "day": "14",
                },
                # Valid crypto
                {
                    "event_id": "e2",
                    "symbol": "BINANCE:BTCUSDT",
                    "price": 65000.0,
                    "volume": 0.25,
                    "source_timestamp": 1700000001000,
                    "ingestion_timestamp": 1700000001050,
                    "year": "2023",
                    "month": "11",
                    "day": "14",
                },
                # Invalid negative price
                {
                    "event_id": "bad1",
                    "symbol": "AAPL",
                    "price": -5.0,
                    "volume": 10.0,
                    "source_timestamp": 1700000002000,
                    "ingestion_timestamp": 1700000002050,
                    "year": "2023",
                    "month": "11",
                    "day": "14",
                },
                # Invalid zero volume
                {
                    "event_id": "bad2",
                    "symbol": "AAPL",
                    "price": 180.0,
                    "volume": 0.0,
                    "source_timestamp": 1700000003000,
                    "ingestion_timestamp": 1700000003050,
                    "year": "2023",
                    "month": "11",
                    "day": "14",
                },
            ]
        )

        cleaned = clean_silver_dataframe(raw)
        assert len(cleaned) == 2
        assert list(cleaned["event_id"]) == ["e1", "e2"]
        assert list(cleaned["asset_class"]) == ["stock", "crypto"]
        assert str(cleaned["trade_time"].dtype) == "datetime64[us, UTC]"


class TestBuildMergePredicate:
    def test_includes_event_id_and_partition_pruning(self):
        df = pd.DataFrame(
            [
                {"asset_class": "stock", "year": "2026", "month": "10", "day": "01"},
                {"asset_class": "crypto", "year": "2026", "month": "10", "day": "02"},
            ]
        )
        pred = build_merge_predicate(df)
        assert "t.event_id = s.event_id" in pred
        assert "t.asset_class IN ('crypto', 'stock')" in pred
        assert "t.year IN ('2026')" in pred
        assert "t.day IN ('01', '02')" in pred


class TestAtomicCheckpoint:
    def test_save_and_load_atomic_without_tmp_residue(self, tmp_path):
        ckpt = tmp_path / "state" / "silver_checkpoint.json"
        files = {"bronze/trades/year=2026/month=10/day=01/b1.parquet", "bronze/trades/year=2026/month=10/day=01/b2.parquet"}
        save_checkpoint(files, str(ckpt))

        assert ckpt.exists()
        assert not (tmp_path / "state" / "silver_checkpoint.json.tmp").exists()
        assert load_checkpoint(str(ckpt)) == files


class TestLocalDeltaMergeIdempotency:
    def test_insert_only_merge_prevents_cross_batch_duplicates_and_stays_spark_compatible(self, tmp_path):
        delta_dir = str(tmp_path / "silver_trades")

        batch1 = clean_silver_dataframe(
            pd.DataFrame(
                [
                    {
                        "event_id": "e1",
                        "symbol": "AAPL",
                        "price": 180.0,
                        "volume": 10.0,
                        "source_timestamp": 1700000000000,
                        "ingestion_timestamp": 1700000000050,
                        "year": "2023",
                        "month": "11",
                        "day": "14",
                    }
                ]
            )
        )
        table1 = pa.Table.from_pandas(batch1, schema=SILVER_ARROW_SCHEMA, preserve_index=False)
        write_deltalake(
            delta_dir,
            table1,
            mode="append",
            partition_by=["asset_class", "year", "month", "day"],
        )

        # Batch 2 replays e1 (duplicate!) and adds e2 (new)
        batch2 = clean_silver_dataframe(
            pd.DataFrame(
                [
                    {
                        "event_id": "e1",
                        "symbol": "AAPL",
                        "price": 180.0,
                        "volume": 10.0,
                        "source_timestamp": 1700000000000,
                        "ingestion_timestamp": 1700000000050,
                        "year": "2023",
                        "month": "11",
                        "day": "14",
                    },
                    {
                        "event_id": "e2",
                        "symbol": "AAPL",
                        "price": 181.5,
                        "volume": 5.0,
                        "source_timestamp": 1700000001000,
                        "ingestion_timestamp": 1700000001050,
                        "year": "2023",
                        "month": "11",
                        "day": "14",
                    },
                ]
            )
        )
        table2 = pa.Table.from_pandas(batch2, schema=SILVER_ARROW_SCHEMA, preserve_index=False)
        dt = DeltaTable(delta_dir)
        metrics = (
            dt.merge(
                source=table2,
                predicate=build_merge_predicate(batch2),
                source_alias="s",
                target_alias="t",
            )
            .when_not_matched_insert_all()
            .execute()
        )

        assert metrics["num_target_rows_inserted"] == 1
        assert metrics["num_target_files_removed"] == 0

        final_df = DeltaTable(delta_dir).to_pandas()
        assert len(final_df) == 2
        assert sorted(final_df["event_id"].tolist()) == ["e1", "e2"]

        # Verify Delta log protocol is compatible with delta-spark 3.1.0 and has 0 remove actions
        protocols = []
        removes = []
        for log_path in sorted(glob.glob(os.path.join(delta_dir, "_delta_log", "*.json"))):
            with open(log_path, encoding="utf-8") as fh:
                for line in fh:
                    entry = json.loads(line)
                    if "protocol" in entry:
                        protocols.append(entry["protocol"])
                    if "remove" in entry:
                        removes.append(entry["remove"])

        assert len(protocols) >= 1
        assert protocols[-1]["minReaderVersion"] <= 3
        assert protocols[-1]["minWriterVersion"] <= 7
        assert len(removes) == 0
