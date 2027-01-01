"""
Multi-Source Real-Time Trade Producer (Finnhub Equities + Binance Public Crypto).

Routes watchlist symbols cleanly into Kafka topic ``finnhub_realtime_trades``:
- US equities (non-``BINANCE:*`` symbols) -> Finnhub WebSocket API
- Crypto pairs (``BINANCE:*`` symbols)   -> Binance public combined WebSocket
  (when ``ENABLE_BINANCE_WS=true``, 0 API keys required, 24/7 live ticks)

Both streams normalize into the exact same ``TradeMessage`` schema, share a
single thread-safe idempotent Kafka Producer, reconnect with exponential
backoff + jitter, emit periodic 60s heartbeats, and shut down cleanly on
SIGINT / SIGTERM.
"""

from __future__ import annotations

import json
import logging
import random
import signal
import threading
import time
from typing import Any, List, Tuple

import websocket
from confluent_kafka import KafkaError, Producer

from src.config.settings import (
    ENABLE_BINANCE_WS,
    FINNHUB_WS_URL,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_TRADES,
    WATCHLIST,
    validate_settings,
)
from src.schemas.trade_schema import TradeMessage


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockflow.producer.finnhub")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BINANCE_COMBINED_WS_BASE = "wss://stream.binance.com:9443/stream?streams="
BINANCE_STREAMS_PER_CONN = 50
INITIAL_BACKOFF_SEC = 2.0
MAX_BACKOFF_SEC = 60.0
PRODUCE_MAX_RETRIES = 10
PRODUCE_POLL_TIMEOUT_SEC = 0.1
PROGRESS_LOG_EVERY = 500
HEARTBEAT_INTERVAL_SEC = 60.0


# ---------------------------------------------------------------------------
# Pure Routing Helpers (unit-testable offline)
# ---------------------------------------------------------------------------
def split_watchlist(
    watchlist: List[str],
    enable_binance_ws: bool = True,
) -> Tuple[List[str], List[str]]:
    """
    Split watchlist into ``(finnhub_symbols, binance_symbols)``.

    When ``enable_binance_ws`` is True, all ``BINANCE:*`` symbols are routed
    to Binance's public WebSocket while remaining symbols stay on Finnhub.
    """
    cleaned = [s.strip() for s in watchlist if s and s.strip()]
    if not enable_binance_ws:
        return cleaned, []

    finnhub_symbols: List[str] = []
    binance_symbols: List[str] = []
    for sym in cleaned:
        if sym.upper().startswith("BINANCE:"):
            binance_symbols.append(sym.upper())
        else:
            finnhub_symbols.append(sym)
    return finnhub_symbols, binance_symbols


def build_binance_stream_urls(
    binance_symbols: List[str],
    chunk_size: int = BINANCE_STREAMS_PER_CONN,
) -> List[str]:
    """Build chunked Binance combined trade stream URLs from ``BINANCE:*`` symbols."""
    streams: List[str] = []
    for sym in binance_symbols:
        raw = sym.split(":", 1)[1] if ":" in sym else sym
        pair = raw.strip().lower()
        if pair:
            streams.append(f"{pair}@trade")

    if not streams:
        return []

    safe_chunk = max(1, int(chunk_size))
    return [
        BINANCE_COMBINED_WS_BASE + "/".join(streams[i : i + safe_chunk])
        for i in range(0, len(streams), safe_chunk)
    ]


# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------
def _build_kafka_producer() -> Producer:
    """Create and return an idempotent confluent-kafka Producer instance."""
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "stockflow-finnhub-producer",
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "delivery.timeout.ms": 30_000,
        "linger.ms": 5,
        "batch.size": 16384,
        "compression.type": "snappy",
    }
    producer = Producer(conf)
    logger.info(
        "Kafka producer initialized -> %s | topic: %s (idempotence=True, acks=all)",
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_TOPIC_TRADES,
    )
    return producer


def _delivery_callback(err: KafkaError | None, msg: Any) -> None:
    """Log Kafka delivery result (success or failure)."""
    if err is not None:
        logger.error("DELIVERY FAILED [%s]: %s", msg.key(), err)
    else:
        logger.debug(
            "Delivered -> topic=%s partition=%s offset=%s key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key(),
        )


# ---------------------------------------------------------------------------
# Multi-Source WebSocket Producer
# ---------------------------------------------------------------------------
class FinnhubProducer:
    """
    Bridges Finnhub WebSocket (US equities) and Binance Public WebSocket
    (24/7 crypto) into a shared idempotent Kafka producer.
    """

    def __init__(
        self,
        watchlist: List[str] | None = None,
        enable_binance_ws: bool = ENABLE_BINANCE_WS,
    ) -> None:
        validate_settings("producer")

        self._finnhub_symbols, self._binance_symbols = split_watchlist(
            WATCHLIST if watchlist is None else watchlist,
            enable_binance_ws=enable_binance_ws,
        )
        self._producer: Producer = _build_kafka_producer()
        self._kafka_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._active_sockets: List[websocket.WebSocketApp] = []
        self._sockets_lock = threading.Lock()

        # Per-source counters
        self._fh_trades: int = 0
        self._fh_pings: int = 0
        self._fh_errors: int = 0
        self._bn_trades: int = 0
        self._bn_errors: int = 0

    def _register_socket(self, ws: websocket.WebSocketApp) -> None:
        with self._sockets_lock:
            self._active_sockets.append(ws)

    def _unregister_socket(self, ws: websocket.WebSocketApp) -> None:
        with self._sockets_lock:
            if ws in self._active_sockets:
                self._active_sockets.remove(ws)

    def _produce_with_retry(self, message: TradeMessage, source: str) -> bool:
        """Thread-safely publish a TradeMessage to Kafka, handling BufferError."""
        key = TradeMessage.key_bytes(message.symbol)
        value = message.to_bytes()

        for attempt in range(1, PRODUCE_MAX_RETRIES + 1):
            try:
                with self._kafka_lock:
                    self._producer.produce(
                        topic=KAFKA_TOPIC_TRADES,
                        key=key,
                        value=value,
                        callback=_delivery_callback,
                    )
                    self._producer.poll(0)
                return True
            except BufferError:
                logger.warning(
                    "[%s] Kafka local queue full (attempt %d/%d); polling %.1fs...",
                    source,
                    attempt,
                    PRODUCE_MAX_RETRIES,
                    PRODUCE_POLL_TIMEOUT_SEC,
                )
                with self._kafka_lock:
                    self._producer.poll(PRODUCE_POLL_TIMEOUT_SEC)

        logger.error(
            "[%s] Dropped trade [%s] after %d BufferError retries",
            source,
            message.symbol,
            PRODUCE_MAX_RETRIES,
        )
        return False

    # ---- Finnhub worker loop ---------------------------------------------

    def _run_finnhub_loop(self) -> None:
        backoff = INITIAL_BACKOFF_SEC

        def on_open(ws: websocket.WebSocketApp) -> None:
            nonlocal backoff
            backoff = INITIAL_BACKOFF_SEC
            logger.info(
                "[finnhub] WebSocket connected (%d symbols)", len(self._finnhub_symbols)
            )
            for symbol in self._finnhub_symbols:
                ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))
                logger.info("[finnhub] Subscribed -> %s", symbol)

        def on_message(ws: websocket.WebSocketApp, raw_message: str) -> None:
            nonlocal backoff
            try:
                payload = json.loads(raw_message)
            except json.JSONDecodeError as exc:
                with self._stats_lock:
                    self._fh_errors += 1
                logger.warning("[finnhub] Invalid JSON frame: %s", exc)
                return

            msg_type = payload.get("type")
            if msg_type == "ping":
                with self._stats_lock:
                    self._fh_pings += 1
                return

            if msg_type == "error":
                with self._stats_lock:
                    self._fh_errors += 1
                logger.error("[finnhub] Error frame: %s", payload.get("msg", payload))
                return

            if msg_type != "trade":
                logger.debug("[finnhub] Ignoring frame type=%s", msg_type)
                return

            trades = payload.get("data") or []
            if not isinstance(trades, list):
                with self._stats_lock:
                    self._fh_errors += 1
                logger.warning("[finnhub] Unexpected 'data' type: %s", type(trades).__name__)
                return

            for raw_trade in trades:
                try:
                    message = TradeMessage.from_finnhub(raw_trade)
                except (KeyError, ValueError, TypeError) as exc:
                    with self._stats_lock:
                        self._fh_errors += 1
                    logger.warning("[finnhub] Skipped malformed trade: %s", exc)
                    continue

                if self._produce_with_retry(message, "finnhub"):
                    backoff = INITIAL_BACKOFF_SEC
                    with self._stats_lock:
                        self._fh_trades += 1
                        count = self._fh_trades
                        errs = self._fh_errors
                    if count == 1:
                        logger.info(
                            "[finnhub] First trade published -> %s @ %.4f (vol=%.4f)",
                            message.symbol,
                            message.price,
                            message.volume,
                        )
                    elif count % PROGRESS_LOG_EVERY == 0:
                        logger.info(
                            "[finnhub] Progress: %d trades published (errors=%d)",
                            count,
                            errs,
                        )
                else:
                    with self._stats_lock:
                        self._fh_errors += 1

        def on_error(ws: websocket.WebSocketApp, error: Exception) -> None:
            with self._stats_lock:
                self._fh_errors += 1
            logger.error("[finnhub] WebSocket error: %s", error)

        def on_close(
            ws: websocket.WebSocketApp, close_code: int | None, close_msg: str | None
        ) -> None:
            logger.warning(
                "[finnhub] WebSocket closed (code=%s, msg=%s)", close_code, close_msg
            )

        while not self._stop_event.is_set():
            ws = websocket.WebSocketApp(
                FINNHUB_WS_URL,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            self._register_socket(ws)
            try:
                ws.run_forever(ping_interval=30, ping_timeout=10)
            finally:
                self._unregister_socket(ws)

            if self._stop_event.is_set():
                break

            jitter = random.uniform(0.0, min(2.0, backoff * 0.25))
            delay = min(MAX_BACKOFF_SEC, backoff) + jitter
            logger.warning("[finnhub] Reconnecting in %.1fs...", delay)
            self._stop_event.wait(delay)
            backoff = min(MAX_BACKOFF_SEC, backoff * 2.0)

    # ---- Binance public WS worker loop -----------------------------------

    def _run_binance_loop(self, stream_url: str, chunk_idx: int) -> None:
        backoff = INITIAL_BACKOFF_SEC
        tag = f"binance-{chunk_idx}" if chunk_idx > 0 else "binance"

        def on_open(ws: websocket.WebSocketApp) -> None:
            nonlocal backoff
            backoff = INITIAL_BACKOFF_SEC
            logger.info(
                "[%s] Connected to Binance Public Combined WS (%d crypto pairs)",
                tag,
                len(self._binance_symbols),
            )

        def on_message(ws: websocket.WebSocketApp, raw_message: str) -> None:
            nonlocal backoff
            try:
                payload = json.loads(raw_message)
            except json.JSONDecodeError as exc:
                with self._stats_lock:
                    self._bn_errors += 1
                logger.warning("[%s] Invalid JSON frame: %s", tag, exc)
                return

            try:
                message = TradeMessage.from_binance(payload)
            except (KeyError, ValueError, TypeError) as exc:
                with self._stats_lock:
                    self._bn_errors += 1
                logger.warning("[%s] Skipped malformed trade: %s", tag, exc)
                return

            if message is None:
                return

            if self._produce_with_retry(message, tag):
                backoff = INITIAL_BACKOFF_SEC
                with self._stats_lock:
                    self._bn_trades += 1
                    count = self._bn_trades
                    errs = self._bn_errors
                if count == 1:
                    logger.info(
                        "[%s] First trade published -> %s @ %.4f (vol=%.6f)",
                        tag,
                        message.symbol,
                        message.price,
                        message.volume,
                    )
                elif count % PROGRESS_LOG_EVERY == 0:
                    logger.info(
                        "[%s] Progress: %d trades published (errors=%d)",
                        tag,
                        count,
                        errs,
                    )
            else:
                with self._stats_lock:
                    self._bn_errors += 1

        def on_error(ws: websocket.WebSocketApp, error: Exception) -> None:
            with self._stats_lock:
                self._bn_errors += 1
            logger.error("[%s] WebSocket error: %s", tag, error)

        def on_close(
            ws: websocket.WebSocketApp, close_code: int | None, close_msg: str | None
        ) -> None:
            logger.warning(
                "[%s] WebSocket closed (code=%s, msg=%s)", tag, close_code, close_msg
            )

        while not self._stop_event.is_set():
            ws = websocket.WebSocketApp(
                stream_url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            self._register_socket(ws)
            try:
                ws.run_forever(ping_interval=30, ping_timeout=10)
            finally:
                self._unregister_socket(ws)

            if self._stop_event.is_set():
                break

            jitter = random.uniform(0.0, min(2.0, backoff * 0.25))
            delay = min(MAX_BACKOFF_SEC, backoff) + jitter
            logger.warning("[%s] Reconnecting in %.1fs...", tag, delay)
            self._stop_event.wait(delay)
            backoff = min(MAX_BACKOFF_SEC, backoff * 2.0)

    # ---- Lifecycle -------------------------------------------------------

    def _log_heartbeat(self) -> None:
        with self._stats_lock:
            fh_t, fh_p, fh_e = self._fh_trades, self._fh_pings, self._fh_errors
            bn_t, bn_e = self._bn_trades, self._bn_errors

        if self._finnhub_symbols:
            logger.info(
                "Heartbeat [finnhub] symbols=%d | trades=%d | pings=%d | errors=%d",
                len(self._finnhub_symbols),
                fh_t,
                fh_p,
                fh_e,
            )
        if self._binance_symbols:
            logger.info(
                "Heartbeat [binance] symbols=%d | trades=%d | errors=%d",
                len(self._binance_symbols),
                bn_t,
                bn_e,
            )

    def start(self) -> None:
        """Launch Finnhub & Binance WebSocket workers and periodic heartbeat."""
        logger.info(
            "Starting Multi-Source Producer | finnhub_symbols=%d | binance_symbols=%d | enable_binance_ws=%s",
            len(self._finnhub_symbols),
            len(self._binance_symbols),
            bool(self._binance_symbols),
        )

        threads: List[threading.Thread] = []

        if self._finnhub_symbols:
            fh_thread = threading.Thread(
                target=self._run_finnhub_loop,
                name="finnhub-ws",
                daemon=True,
            )
            fh_thread.start()
            threads.append(fh_thread)

        binance_urls = build_binance_stream_urls(self._binance_symbols)
        for idx, url in enumerate(binance_urls):
            bn_thread = threading.Thread(
                target=self._run_binance_loop,
                args=(url, idx),
                name=f"binance-ws-{idx}",
                daemon=True,
            )
            bn_thread.start()
            threads.append(bn_thread)

        try:
            while not self._stop_event.wait(HEARTBEAT_INTERVAL_SEC):
                self._log_heartbeat()
        finally:
            self.stop()
            for th in threads:
                th.join(timeout=5.0)
            self._flush_and_log()

    def stop(self) -> None:
        """Signal all workers to exit and close active WebSocket connections."""
        if self._stop_event.is_set():
            return
        logger.info("Shutting down Multi-Source Producer...")
        self._stop_event.set()
        with self._sockets_lock:
            sockets = list(self._active_sockets)
        for ws in sockets:
            try:
                ws.close()
            except Exception as exc:
                logger.debug("Error closing WebSocket during shutdown: %s", exc)

    def _flush_and_log(self) -> None:
        """Flush buffered Kafka messages before process exit."""
        with self._kafka_lock:
            remaining = self._producer.flush(timeout=10)
        if remaining > 0:
            logger.warning("%d messages were NOT delivered before shutdown", remaining)

        with self._stats_lock:
            total_trades = self._fh_trades + self._bn_trades
            total_errors = self._fh_errors + self._bn_errors

        logger.info(
            "Shutdown complete | total_published=%d (finnhub=%d, binance=%d) | errors=%d",
            total_trades,
            self._fh_trades,
            self._bn_trades,
            total_errors,
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> None:
    """Launch the multi-source trade producer with graceful shutdown."""
    producer = FinnhubProducer()

    def _signal_handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, stopping...", signum)
        producer.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    producer.start()


if __name__ == "__main__":
    main()
