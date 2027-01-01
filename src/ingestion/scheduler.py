"""
Lightweight Standalone Scheduler (APScheduler).

Replaces the legacy Airflow DAG (stockflow_dag.py) and naive sleep loop.
Executes ``yahoo_batch`` and ``patch_missing_1m`` in isolated subprocesses
so pandas/yfinance memory is returned to the OS immediately after each run.

Environment Variables
---------------------
SCHEDULER_TIMEZONE        : IANA timezone for CronTriggers (default: UTC)
YAHOO_BATCH_CRON          : 5-field cron expression (default: "0 2 * * *")
PATCH_1M_CRON             : 5-field cron expression (default: "0 */8 * * *")
RUN_ON_STARTUP            : "true" to trigger jobs once on boot (default: "false")
SCHEDULER_JOB_TIMEOUT_SEC : Max seconds per subprocess job (default: 1800)
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
from typing import Any

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.scheduler")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SCHEDULER_TIMEZONE: str = os.getenv("SCHEDULER_TIMEZONE", "UTC").strip() or "UTC"
YAHOO_BATCH_CRON: str = os.getenv("YAHOO_BATCH_CRON", "0 2 * * *").strip()
PATCH_1M_CRON: str = os.getenv("PATCH_1M_CRON", "0 */8 * * *").strip()
RUN_ON_STARTUP: bool = os.getenv("RUN_ON_STARTUP", "false").strip().lower() == "true"
SCHEDULER_JOB_TIMEOUT_SEC: int = int(os.getenv("SCHEDULER_JOB_TIMEOUT_SEC", "1800"))


def build_cron_trigger(cron_expr: str, tz: str = SCHEDULER_TIMEZONE) -> CronTrigger:
    """Parse a standard 5-field crontab expression into an APScheduler CronTrigger."""
    return CronTrigger.from_crontab(cron_expr, timezone=tz)


def run_module_subprocess(
    module_name: str,
    job_label: str,
    timeout_sec: int = SCHEDULER_JOB_TIMEOUT_SEC,
) -> int:
    """
    Execute a Python module in a fresh subprocess and report its exit status.

    Never swallows non-zero exit codes or timeouts: logs clearly at ERROR level
    so operators and monitoring catch batch failures immediately.
    """
    logger.info("=== STARTING %s (%s) ===", job_label, module_name)
    cmd = [sys.executable, "-m", module_name]
    try:
        result = subprocess.run(cmd, check=False, timeout=timeout_sec)
        if result.returncode != 0:
            logger.error(
                "=== %s FAILED with exit code %d ===",
                job_label,
                result.returncode,
            )
        else:
            logger.info("=== %s COMPLETED SUCCESSFULLY ===", job_label)
        return result.returncode
    except subprocess.TimeoutExpired:
        logger.error(
            "=== %s TIMED OUT after %d seconds ===",
            job_label,
            timeout_sec,
        )
        return 124
    except Exception as exc:
        logger.error(
            "=== %s CRASHED to launch: %s ===",
            job_label,
            exc,
            exc_info=True,
        )
        return 1


def run_yahoo_batch() -> None:
    run_module_subprocess("src.ingestion.yahoo_batch", "DAILY YAHOO BATCH")


def run_patch_1m() -> None:
    run_module_subprocess("src.ingestion.patch_missing_1m", "1M HEALER PATCH")


def create_scheduler() -> BlockingScheduler:
    """Configure BlockingScheduler with UTC CronTriggers and overlap protection."""
    scheduler = BlockingScheduler(
        timezone=SCHEDULER_TIMEZONE,
        job_defaults={
            "coalesce": True,
            "max_instances": 1,
        },
    )

    scheduler.add_job(
        run_yahoo_batch,
        trigger=build_cron_trigger(YAHOO_BATCH_CRON, SCHEDULER_TIMEZONE),
        id="stockflow_daily_batch",
        name="Yahoo Finance Daily OHLCV Batch",
        misfire_grace_time=3600,
        replace_existing=True,
    )

    scheduler.add_job(
        run_patch_1m,
        trigger=build_cron_trigger(PATCH_1M_CRON, SCHEDULER_TIMEZONE),
        id="stockflow_1m_healer",
        name="Yahoo Finance 1m Gap Healer",
        misfire_grace_time=1800,
        replace_existing=True,
    )

    return scheduler


def main() -> None:
    scheduler = create_scheduler()

    def _handle_shutdown(signum: int, frame: Any) -> None:
        logger.info("Received signal %d; shutting down scheduler gracefully...", signum)
        scheduler.shutdown(wait=True)

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    logger.info(
        "StockFlow APScheduler started | tz=%s | daily='%s' | healer='%s' | run_on_startup=%s",
        SCHEDULER_TIMEZONE,
        YAHOO_BATCH_CRON,
        PATCH_1M_CRON,
        RUN_ON_STARTUP,
    )

    if RUN_ON_STARTUP:
        logger.info("RUN_ON_STARTUP=true -> running initial healer & daily batch once...")
        run_patch_1m()
        run_yahoo_batch()

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        logger.info("StockFlow APScheduler stopped.")


if __name__ == "__main__":
    main()
