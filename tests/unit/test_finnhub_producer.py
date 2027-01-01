"""Offline unit tests for src.ingestion.finnhub_producer routing helpers."""

from src.ingestion.finnhub_producer import build_binance_stream_urls, split_watchlist


class TestSplitWatchlist:
    def test_splits_stocks_and_binance_crypto_when_enabled(self):
        wl = [" AAPL ", "MSFT", "BINANCE:BTCUSDT", "binance:ethusdt", " ", "NVDA"]
        stocks, cryptos = split_watchlist(wl, enable_binance_ws=True)
        assert stocks == ["AAPL", "MSFT", "NVDA"]
        assert cryptos == ["BINANCE:BTCUSDT", "BINANCE:ETHUSDT"]

    def test_keeps_all_on_finnhub_when_binance_ws_disabled(self):
        wl = ["AAPL", "BINANCE:BTCUSDT"]
        stocks, cryptos = split_watchlist(wl, enable_binance_ws=False)
        assert stocks == ["AAPL", "BINANCE:BTCUSDT"]
        assert cryptos == []


class TestBuildBinanceStreamUrls:
    def test_builds_lowercase_combined_stream_url_and_chunks(self):
        symbols = ["BINANCE:BTCUSDT", "BINANCE:ETHUSDT", "BINANCE:SOLUSDT"]
        urls = build_binance_stream_urls(symbols, chunk_size=2)
        assert urls == [
            "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade",
            "wss://stream.binance.com:9443/stream?streams=solusdt@trade",
        ]

    def test_empty_symbols_returns_empty_list(self):
        assert build_binance_stream_urls([]) == []
