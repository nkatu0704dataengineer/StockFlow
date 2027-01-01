"""Offline unit tests for src.ingestion.scheduler."""

import subprocess
from unittest.mock import MagicMock

import pytest

from src.ingestion.scheduler import build_cron_trigger, run_module_subprocess


class TestBuildCronTrigger:
    def test_parses_utc_and_custom_timezones(self):
        trigger_utc = build_cron_trigger("0 2 * * *", "UTC")
        assert str(trigger_utc.timezone) == "UTC"

        trigger_ny = build_cron_trigger("0 */8 * * *", "America/New_York")
        assert str(trigger_ny.timezone) == "America/New_York"

    def test_invalid_cron_raises_value_error(self):
        with pytest.raises(ValueError):
            build_cron_trigger("invalid cron", "UTC")


class TestRunModuleSubprocess:
    def test_returns_zero_on_success(self, monkeypatch):
        completed = MagicMock(returncode=0)
        monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: completed)
        assert run_module_subprocess("src.ingestion.yahoo_batch", "TEST JOB", timeout_sec=30) == 0

    def test_returns_nonzero_on_failure_and_logs_error(self, monkeypatch, caplog):
        completed = MagicMock(returncode=1)
        monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: completed)
        with caplog.at_level("ERROR"):
            code = run_module_subprocess("src.ingestion.yahoo_batch", "TEST JOB", timeout_sec=30)
        assert code == 1
        assert "FAILED with exit code 1" in caplog.text

    def test_returns_124_on_timeout_and_logs_error(self, monkeypatch, caplog):
        def raise_timeout(*args, **kwargs):
            raise subprocess.TimeoutExpired(cmd=["python"], timeout=5)

        monkeypatch.setattr(subprocess, "run", raise_timeout)
        with caplog.at_level("ERROR"):
            code = run_module_subprocess("src.ingestion.patch_missing_1m", "HEALER JOB", timeout_sec=5)
        assert code == 124
        assert "TIMED OUT" in caplog.text
