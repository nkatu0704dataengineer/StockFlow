-- ============================================================
-- StockFlow Gold Layer Database Schema (PostgreSQL 16, UTC)
-- ============================================================
-- All timestamp columns strictly use TIMESTAMPTZ in UTC.
-- Convention: asset_class values should be lowercase ('stock', 'crypto').
-- (Phase 2 will normalize silver_stream.py to write lowercase values.)
-- ============================================================

SET TIME ZONE 'UTC';

-- ------------------------------------------------------------
-- 1. 1-Minute OHLCV Candles (Real-time Gold Stream + 1m Healer)
-- ------------------------------------------------------------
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

COMMENT ON TABLE ohlcv_1m IS '1-minute OHLCV candles aggregated from real-time trades and 1m gap healer (UTC).';
COMMENT ON COLUMN ohlcv_1m.asset_class IS 'Standardized lowercase asset class: stock | crypto.';
COMMENT ON COLUMN ohlcv_1m.window_start IS 'Start of the 1-minute candle window in UTC.';

CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_symbol_window
    ON ohlcv_1m (symbol, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_window
    ON ohlcv_1m (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_asset_created
    ON ohlcv_1m (LOWER(asset_class), created_at DESC);

-- ------------------------------------------------------------
-- 2. Daily OHLCV Historical Candles (Yahoo Finance Batch)
-- ------------------------------------------------------------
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

COMMENT ON TABLE ohlcv_daily IS 'Daily historical OHLCV candles ingested from Yahoo Finance (UTC).';
COMMENT ON COLUMN ohlcv_daily.window_start IS 'Trading day boundary timestamp in UTC.';

CREATE INDEX IF NOT EXISTS idx_ohlcv_daily_symbol_window
    ON ohlcv_daily (symbol, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_ohlcv_daily_window
    ON ohlcv_daily (window_start DESC);
