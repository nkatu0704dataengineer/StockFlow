"""Offline unit tests for src.config.settings."""

import pytest

from src.config import settings


class TestParseWatchlist:
    def test_strips_whitespace_and_drops_empty_entries(self):
        raw = " AAPL , , MSFT,  BINANCE:BTCUSDT ,  ,NVDA "
        assert settings.parse_watchlist(raw) == [
            "AAPL",
            "MSFT",
            "BINANCE:BTCUSDT",
            "NVDA",
        ]

    def test_empty_or_whitespace_string_returns_empty_list(self):
        assert settings.parse_watchlist("") == []
        assert settings.parse_watchlist(" , ,  ") == []


class TestNormalizeAssetClass:
    @pytest.mark.parametrize(
        "symbol,expected",
        [
            ("AAPL", "stock"),
            ("MSFT", "stock"),
            ("BINANCE:BTCUSDT", "crypto"),
            ("binance:ethusdt", "crypto"),
            ("BINANCE:SOLUSDC", "crypto"),
        ],
    )
    def test_canonical_lowercase_asset_class(self, symbol, expected):
        assert settings.normalize_asset_class(symbol) == expected


class TestValidateSettings:
    def _clear_all_settings(self, monkeypatch):
        for attr in (
            "FINNHUB_API_KEY",
            "KAFKA_BOOTSTRAP_SERVERS",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "S3_BUCKET_NAME",
            "S3_REGION",
            "POSTGRES_HOST",
            "POSTGRES_PORT",
            "POSTGRES_DB",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
        ):
            monkeypatch.setattr(settings, attr, "")
        monkeypatch.setattr(settings, "WATCHLIST", [])

    def test_unknown_role_raises_value_error(self):
        with pytest.raises(ValueError, match="Unknown settings role"):
            settings.validate_settings("unknown_role")

    def test_producer_only_requires_producer_vars(self, monkeypatch):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "FINNHUB_API_KEY", "test-key")
        monkeypatch.setattr(settings, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
        monkeypatch.setattr(settings, "WATCHLIST", ["AAPL"])
        # Must pass without AWS or PostgreSQL credentials
        settings.validate_settings("producer")

    def test_producer_missing_key_fails_fast(self, monkeypatch):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
        monkeypatch.setattr(settings, "WATCHLIST", ["AAPL"])
        with pytest.raises(ValueError, match="FINNHUB_API_KEY"):
            settings.validate_settings("producer")

    def test_bronze_requires_kafka_and_s3(self, monkeypatch):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        monkeypatch.setattr(settings, "AWS_ACCESS_KEY_ID", "ak")
        monkeypatch.setattr(settings, "AWS_SECRET_ACCESS_KEY", "sk")
        monkeypatch.setattr(settings, "S3_BUCKET_NAME", "bucket")
        monkeypatch.setattr(settings, "S3_REGION", "ap-southeast-2")
        settings.validate_settings("bronze")

    def test_silver_requires_only_s3(self, monkeypatch):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "AWS_ACCESS_KEY_ID", "ak")
        monkeypatch.setattr(settings, "AWS_SECRET_ACCESS_KEY", "sk")
        monkeypatch.setattr(settings, "S3_BUCKET_NAME", "bucket")
        monkeypatch.setattr(settings, "S3_REGION", "ap-southeast-2")
        settings.validate_settings("silver")

    def test_gold_requires_s3_and_postgres(self, monkeypatch):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "AWS_ACCESS_KEY_ID", "ak")
        monkeypatch.setattr(settings, "AWS_SECRET_ACCESS_KEY", "sk")
        monkeypatch.setattr(settings, "S3_BUCKET_NAME", "bucket")
        monkeypatch.setattr(settings, "S3_REGION", "ap-southeast-2")
        with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
            settings.validate_settings("gold")

        monkeypatch.setattr(settings, "POSTGRES_HOST", "postgres")
        monkeypatch.setattr(settings, "POSTGRES_PORT", "5432")
        monkeypatch.setattr(settings, "POSTGRES_DB", "stockflow_gold")
        monkeypatch.setattr(settings, "POSTGRES_USER", "stockflow")
        monkeypatch.setattr(settings, "POSTGRES_PASSWORD", "secret")
        settings.validate_settings("gold")

    @pytest.mark.parametrize("role", ["batch", "healer"])
    def test_batch_and_healer_require_postgres_and_watchlist(self, monkeypatch, role):
        self._clear_all_settings(monkeypatch)
        monkeypatch.setattr(settings, "POSTGRES_HOST", "postgres")
        monkeypatch.setattr(settings, "POSTGRES_PORT", "5432")
        monkeypatch.setattr(settings, "POSTGRES_DB", "stockflow_gold")
        monkeypatch.setattr(settings, "POSTGRES_USER", "stockflow")
        monkeypatch.setattr(settings, "POSTGRES_PASSWORD", "secret")
        monkeypatch.setattr(settings, "WATCHLIST", ["AAPL"])
        settings.validate_settings(role)
