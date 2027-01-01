"""Offline unit tests for src.streaming.bronze_stream."""

from unittest.mock import MagicMock

from src.streaming.bronze_stream import (
    BronzeStreamConsumer,
    partition_records_by_utc_date,
)


class TestPartitionRecordsByUtcDate:
    def test_splits_across_utc_midnight_and_drops_bad_timestamps(self):
        # 2026-10-01T23:59:59Z = 1790899199000 ms
        # 2026-10-02T00:00:01Z = 1790899201000 ms
        records = [
            {"event_id": "e1", "symbol": "AAPL", "price": 100.0, "volume": 1.0, "source_timestamp": 1790899199000},
            {"event_id": "e2", "symbol": "AAPL", "price": 101.0, "volume": 2.0, "source_timestamp": 1790899201000},
            {"event_id": "bad", "symbol": "AAPL", "price": 102.0, "volume": 1.0, "source_timestamp": "not-a-ts"},
            {"event_id": "bad2", "symbol": "AAPL", "price": 103.0, "volume": 1.0, "source_timestamp": None},
        ]

        parts = dict(partition_records_by_utc_date(records))
        assert set(parts.keys()) == {("2026", "10", "01"), ("2026", "10", "02")}
        assert list(parts[("2026", "10", "01")]["event_id"]) == ["e1"]
        assert list(parts[("2026", "10", "02")]["event_id"]) == ["e2"]

    def test_empty_or_all_invalid_returns_empty_list(self):
        assert partition_records_by_utc_date([]) == []
        assert partition_records_by_utc_date([{"symbol": "AAPL"}]) == []


class TestTombstoneGuard:
    def test_tombstone_message_skipped_without_attribute_error(self, monkeypatch):
        tombstone = MagicMock()
        tombstone.error.return_value = None
        tombstone.value.return_value = None
        tombstone.partition.return_value = 0
        tombstone.offset.return_value = 42

        consumer = BronzeStreamConsumer.__new__(BronzeStreamConsumer)
        consumer._buffer = []
        consumer._total_consumed = 0
        consumer._running = True
        consumer._paused = False
        consumer._last_flush_time = 0.0
        consumer._retry_backoff_sec = 5.0
        consumer._next_retry_at = 0.0
        consumer._writer = MagicMock()
        consumer._writer.stats = {"total_files": 0, "total_records": 0}

        mock_kafka = MagicMock()
        call_count = {"n": 0}

        def fake_poll(timeout=1.0):
            call_count["n"] += 1
            if call_count["n"] == 1:
                return tombstone
            consumer._running = False
            return None

        mock_kafka.poll.side_effect = fake_poll
        consumer._consumer = mock_kafka

        # Must run cleanly without raising AttributeError on tombstone.value() == None
        consumer.start()
        assert consumer._total_consumed == 0
        assert consumer._buffer == []
        mock_kafka.close.assert_called_once()
