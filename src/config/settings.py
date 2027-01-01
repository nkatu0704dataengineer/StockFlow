"""
StockFlow configuration management.

Centralizes all environment variables, normalization conventions, and
role-scoped fail-fast validation. Uses python-dotenv to load from .env.
"""

from __future__ import annotations

import os
from typing import Dict, List

from dotenv import load_dotenv

load_dotenv()


# === Asset Class Convention (standardized lowercase across all layers) ===
ASSET_CLASS_STOCK: str = "stock"
ASSET_CLASS_CRYPTO: str = "crypto"


def parse_watchlist(raw: str) -> List[str]:
    """Parse comma-separated watchlist, stripping whitespace and dropping blanks."""
    if not raw:
        return []
    return [symbol.strip() for symbol in raw.split(",") if symbol.strip()]


def normalize_asset_class(symbol: str) -> str:
    """Return canonical lowercase asset class ('crypto' or 'stock') for a symbol."""
    if "BINANCE" in symbol.upper():
        return ASSET_CLASS_CRYPTO
    return ASSET_CLASS_STOCK


# === Finnhub API ===
FINNHUB_API_KEY: str = os.getenv("FINNHUB_API_KEY", "").strip()
FINNHUB_WS_URL: str = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"

# === Kafka ===
# Host default matches docker-compose.yml PLAINTEXT_HOST (localhost:9094).
# Inside Docker containers, docker-compose.yml overrides this with kafka:29092.
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"
).strip()
KAFKA_TOPIC_TRADES: str = "finnhub_realtime_trades"

# === AWS S3 ===
AWS_ACCESS_KEY_ID: str = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
AWS_SECRET_ACCESS_KEY: str = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
S3_BUCKET_NAME: str = os.getenv("S3_BUCKET_NAME", "stockflow-lakehouse").strip()
S3_REGION: str = os.getenv("S3_REGION", "ap-southeast-2").strip()
# Single-writer Delta Lake S3 rename toggle (read from env; default safe 'false')
AWS_S3_ALLOW_UNSAFE_RENAME: str = (
    os.getenv("AWS_S3_ALLOW_UNSAFE_RENAME", "false").strip().lower()
)

# === Symbols to track ===
_default_symbols = "AAPL,MSFT,GOOGL,AMZN,NVDA,TSLA,META,BINANCE:BTCUSDT"
WATCHLIST: List[str] = parse_watchlist(os.getenv("WATCHLIST", _default_symbols))

# === PostgreSQL (Gold Layer - UTC) ===
POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "localhost").strip()
POSTGRES_PORT: str = os.getenv("POSTGRES_PORT", "5433").strip()
POSTGRES_DB: str = os.getenv("POSTGRES_DB", "stockflow_gold").strip()
POSTGRES_USER: str = os.getenv("POSTGRES_USER", "stockflow").strip()
POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "")
POSTGRES_URL: str = (
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

# === Pipeline Tuning & State Paths ===
SILVER_CHECKPOINT_PATH: str = os.getenv(
    "SILVER_CHECKPOINT_PATH", "./scratch/silver_checkpoint.json"
).strip()
MAX_FILES_PER_BATCH: int = int(os.getenv("MAX_FILES_PER_BATCH", "30"))
PATCH_LOOKBACK_HOURS: int = int(os.getenv("PATCH_LOOKBACK_HOURS", "48"))
ENABLE_BINANCE_WS: bool = (
    os.getenv("ENABLE_BINANCE_WS", "true").strip().lower() == "true"
)
GOLD_WAIT_SILVER_SECONDS: int = int(os.getenv("GOLD_WAIT_SILVER_SECONDS", "20"))

# === Role-based Required Environment Variables ===
_ROLE_REQUIRED_VARS: Dict[str, List[str]] = {
    "producer": ["FINNHUB_API_KEY", "KAFKA_BOOTSTRAP_SERVERS", "WATCHLIST"],
    "bronze": [
        "KAFKA_BOOTSTRAP_SERVERS",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "S3_BUCKET_NAME",
        "S3_REGION",
    ],
    "silver": [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "S3_BUCKET_NAME",
        "S3_REGION",
    ],
    "gold": [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "S3_BUCKET_NAME",
        "S3_REGION",
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ],
    "batch": [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "WATCHLIST",
    ],
    "healer": [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "WATCHLIST",
    ],
}


def validate_settings(role: str) -> None:
    """
    Fail-fast validation for required settings of a specific pipeline role.

    Raises
    ------
    ValueError
        If ``role`` is unknown or any required variable for that role is missing/empty.
    """
    if role not in _ROLE_REQUIRED_VARS:
        valid_roles = ", ".join(sorted(_ROLE_REQUIRED_VARS.keys()))
        raise ValueError(f"Unknown settings role '{role}'. Expected one of: {valid_roles}")

    current_values = {
        "FINNHUB_API_KEY": FINNHUB_API_KEY,
        "KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP_SERVERS,
        "AWS_ACCESS_KEY_ID": AWS_ACCESS_KEY_ID,
        "AWS_SECRET_ACCESS_KEY": AWS_SECRET_ACCESS_KEY,
        "S3_BUCKET_NAME": S3_BUCKET_NAME,
        "S3_REGION": S3_REGION,
        "WATCHLIST": WATCHLIST,
        "POSTGRES_HOST": POSTGRES_HOST,
        "POSTGRES_PORT": POSTGRES_PORT,
        "POSTGRES_DB": POSTGRES_DB,
        "POSTGRES_USER": POSTGRES_USER,
        "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
    }

    missing = [name for name in _ROLE_REQUIRED_VARS[role] if not current_values.get(name)]
    if missing:
        raise ValueError(
            f"Missing required configuration for role '{role}': {', '.join(missing)}. "
            "Please populate your .env file (see .env.example)."
        )
