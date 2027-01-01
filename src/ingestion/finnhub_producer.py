"""
Finnhub WebSocket Kafka Producer.

Connects to Finnhub's real-time WebSocket feed, normalizes each
incoming trade into the StockFlow TradeMessage schema, and publishes
it to the ``finnhub_realtime_trades`` Kafka topic.

Usage
-----
    python -m src.ingestion.finnhub_producer

The producer runs indefinitely until interrupted (SIGINT / SIGTERM).
"""

from __future__ import annotations

import json
import logging
import random
import signal
import time
from typing import Any

import websocket
from confluent_kafka import KafkaError, Producer

from src.config.settings import (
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
INITIAL_BACKOFF_SEC = 2.0
MAX_BACKOFF_SEC = 60.0
PRODUCE_MAX_RETRIES = 10
PRODUCE_POLL_TIMEOUT_SEC = 0.1
PROGRESS_LOG_EVERY = 500


# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------
def _build_kafka_producer() -> Producer:
    """Create and return an idempotent confluent-kafka Producer instance."""
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "stockflow-finnhub-producer",
        # Reliability: idempotent producer with full ISR acknowledgement
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "delivery.timeout.ms": 30_000,
        # Batching: small latency budget suitable for real-time ticks
        "linger.ms": 5,
        "batch.size": 16384,
        # Compression: reduce network I/O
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
# WebSocket Producer
# ---------------------------------------------------------------------------
class FinnhubProducer:
    """
    Bridges Finnhub WebSocket to Kafka with bounded backpressure,
    exponential reconnect backoff + jitter, and graceful shutdown.
    """

    def __init__(self) -> None:
        validate_settings("producer")

        self._producer: Producer = _build_kafka_producer()
        self._ws: websocket.WebSocketApp | None = None
        self._running: bool = False
        self._msg_count: int = 0
        self._error_count: int = 0
        self._backoff_sec: float = INITIAL_BACKOFF_SEC

    def _produce_with_retry(self, message: TradeMessage) -> bool:
        """Publish a TradeMessage to Kafka, handling local BufferError cleanly."""
        key = TradeMessage.key_bytes(message.symbol)
        value = message.to_bytes()

        for attempt in range(1, PRODUCE_MAX_RETRIES + 1):
            try:
                self._producer.produce(
                    topic=KAFKA_TOPIC_TRADES,
                    key=key,
                    value=value,
                    callback=_delivery_callback,
                )
                return True
            except BufferError:
                logger.warning(
                    "Kafka local queue full (attempt %d/%d); polling %.1fs to drain...",
                    attempt,
                    PRODUCE_MAX_RETRIES,
                    PRODUCE_POLL_TIMEOUT_SEC,
                )
                self._producer.poll(PRODUCE_POLL_TIMEOUT_SEC)

        self._error_count += 1
        logger.error(
            "Dropped trade [%s] after %d BufferError retries",
            message.symbol,
            PRODUCE_MAX_RETRIES,
        )
        return False

    # ---- WebSocket event handlers ----------------------------------------

    def _on_open(self, ws: websocket.WebSocketApp) -> None:
        """Subscribe to every symbol in the watchlist upon connection."""
        logger.info("WebSocket connected to Finnhub (%d symbols)", len(WATCHLIST))
        self._backoff_sec = INITIAL_BACKOFF_SEC
        for symbol in WATCHLIST:
            payload = json.dumps({"type": "subscribe", "symbol": symbol})
            ws.send(payload)
            logger.info("Subscribed -> %s", symbol)

    def _on_message(self, ws: websocket.WebSocketApp, raw_message: str) -> None:
        """Parse incoming Finnhub frame, log errors, and publish trades to Kafka."""
        try:
            payload = json.loads(raw_message)
        except json.JSONDecodeError as exc:
            self._error_count += 1
            logger.warning("Skipped invalid JSON frame: %s | raw=%s", exc, raw_message[:200])
            return

        msg_type = payload.get("type")

        if msg_type == "ping":
            return

        if msg_type == "error":
            self._error_count += 1
            logger.error("Finnhub error frame received: %s", payload.get("msg", payload))
            return

        if msg_type != "trade":
            logger.debug("Ignoring non-trade frame type=%s", msg_type)
            return

        trades = payload.get("data") or []
        if not isinstance(trades, list):
            self._error_count += 1
            logger.warning("Unexpected 'data' payload type: %s", type(trades).__name__)
            return

        for raw_trade in trades:
            try:
                message = TradeMessage.from_finnhub(raw_trade)
            except (KeyError, ValueError, TypeError) as exc:
                self._error_count += 1
                logger.warning("Skipped malformed trade: %s | raw=%s", exc, str(raw_trade)[:200])
                continue

            if self._produce_with_retry(message):
                self._msg_count += 1
                self._backoff_sec = INITIAL_BACKOFF_SEC
                if self._msg_count % PROGRESS_LOG_EVERY == 0:
                    logger.info(
                        "Progress: %d messages published to Kafka (errors=%d)",
                        self._msg_count,
                        self._error_count,
                    )

        # Serve delivery callbacks without blocking
        self._producer.poll(0)

    def _on_error(self, ws: websocket.WebSocketApp, error: Exception) -> None:
        """Log WebSocket errors."""
        self._error_count += 1
        logger.error("WebSocket error: %s", error)

    def _on_close(
        self, ws: websocket.WebSocketApp, close_code: int | None, close_msg: str | None
    ) -> None:
        """Log WebSocket disconnect."""
        logger.warning(
            "WebSocket closed (code=%s, msg=%s). Total published: %d, errors: %d",
            close_code,
            close_msg,
            self._msg_count,
            self._error_count,
        )

    # ---- Public API ------------------------------------------------------

    def _sleep_interruptible(self, seconds: float) -> None:
        """Sleep in short slices so SIGINT/SIGTERM shuts down promptly."""
        deadline = time.monotonic() + seconds
        while self._running and time.monotonic() < deadline:
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))

    def start(self) -> None:
        """Run WebSocket client with exponential backoff + jitter until stopped."""
        self._running = True
        logger.info("Starting FinnhubProducer | watchlist_count=%d", len(WATCHLIST))

        try:
            while self._running:
                self._ws = websocket.WebSocketApp(
                    FINNHUB_WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )

                self._ws.run_forever(
                    ping_interval=30,
                    ping_timeout=10,
                )

                if not self._running:
                    break

                jitter = random.uniform(0.0, min(2.0, self._backoff_sec * 0.25))
                delay = min(MAX_BACKOFF_SEC, self._backoff_sec) + jitter
                logger.warning("Reconnecting to Finnhub in %.1fs...", delay)
                self._sleep_interruptible(delay)
                self._backoff_sec = min(MAX_BACKOFF_SEC, self._backoff_sec * 2.0)
        finally:
            self._flush_and_log()

    def stop(self) -> None:
        """Signal the producer loop to exit and close the active WebSocket."""
        if not self._running:
            return
        logger.info("Shutting down FinnhubProducer...")
        self._running = False
        if self._ws is not None:
            try:
                self._ws.close()
            except Exception as exc:
                logger.debug("Error closing WebSocket during shutdown: %s", exc)

    def _flush_and_log(self) -> None:
        """Flush buffered Kafka messages before process exit."""
        remaining = self._producer.flush(timeout=10)
        if remaining > 0:
            logger.warning("%d messages were NOT delivered before shutdown", remaining)

        logger.info(
            "Shutdown complete. Total published: %d | Errors: %d",
            self._msg_count,
            self._error_count,
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> None:
    """Launch the Finnhub -> Kafka producer with graceful shutdown."""
    producer = FinnhubProducer()

    def _signal_handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, stopping...", signum)
        producer.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    producer.start()


if __name__ == "__main__":
    main()
