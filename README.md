# StockFlow — Real-Time Market Data Lakehouse & Self-Healing Analytics Platform

[![Python 3.9](https://img.shields.io/badge/Python-3.9-3776AB.svg?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Confluent%20Local-7.5.0%20(Kafka%203.5)-231F20.svg?style=flat-square&logo=apachekafka)](https://kafka.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.0-E25A1C.svg?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-deltalake%201.2.1%20%7C%20delta--spark%203.1.0-00ADD4.svg?style=flat-square)](https://delta.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20(UTC)-4169E1.svg?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Grafana](https://img.shields.io/badge/Grafana-11.2.0-F46800.svg?style=flat-square&logo=grafana&logoColor=white)](https://grafana.com/)
[![InfluxDB](https://img.shields.io/badge/InfluxDB-2.7-22ADF6.svg?style=flat-square&logo=influxdb&logoColor=white)](https://www.influxdata.com/)
[![Tests](https://img.shields.io/badge/Unit%20Tests-77%20passed-2EA44F.svg?style=flat-square)](#8-testing--live-validation)

**StockFlow** is a standalone, containerized Data Engineering platform that combines a **multi-source real-time Medallion Lakehouse** (AWS S3 + Delta Lake + PySpark Structured Streaming + PostgreSQL) with a **scheduled batch & 1-minute gap-healing layer** (`APScheduler` + Yahoo Finance) and an **isolated TIG observability stack** (Telegraf, InfluxDB, Grafana).

Designed to run independently on a single developer workstation with strict memory/CPU ceilings, end-to-end UTC timestamps, idempotent writes, and zero hardcoded secrets.

---

## 1. Architecture & Data Flow

```mermaid
flowchart LR
    subgraph Sources ["1. Multi-Source Real-Time Feeds"]
        FH["Finnhub WebSocket<br/>(40 US Equities)"]
        BN["Binance Public Combined WS<br/>(10 BINANCE:* Crypto Pairs)"]
    end

    subgraph Ingestion ["2. Ingestion & Event Broker"]
        PROD["Multi-Source Producer<br/>(Canonical 7-field TradeMessage)"]
        KAFKA[("Apache Kafka<br/>finnhub_realtime_trades<br/>3 partitions, 2d retention")]
        FH --> PROD
        BN --> PROD
        PROD -->|acks=all, idempotent| KAFKA
    end

    subgraph Medallion ["3. Medallion Lakehouse (AWS S3 -> PostgreSQL UTC)"]
        BRONZE["Bronze Stream<br/>(Python + pause/resume backpressure)"]
        S3B[("AWS S3: bronze/trades/<br/>UTC Parquet")]
        SILVER["Silver Stream<br/>(deltalake insert-only MERGE)"]
        S3S[("AWS S3: silver/trades/<br/>Delta Lake r1/w2")]
        GOLD["Gold Stream<br/>(PySpark 3.5 Structured Streaming<br/>5m watermark, UTC)"]
        PG[("PostgreSQL 16 (UTC)<br/>ohlcv_1m & ohlcv_daily<br/>TIMESTAMPTZ")]

        KAFKA -->|consume & post-upload commit| BRONZE
        BRONZE --> S3B
        S3B -->|bounded poll + atomic ckpt| SILVER
        SILVER --> S3S
        S3S -->|wait-for-Delta + readStream| GOLD
        GOLD -->|foreachBatch UPSERT| PG
    end

    subgraph Batch ["4. Standalone Batch & 1m Gap Healer"]
        SCHED["APScheduler (UTC)<br/>subprocess.run isolation"]
        YF["Yahoo Finance API<br/>(yfinance)"]
        S3R[("AWS S3: Raw_yh/<br/>best-effort backup")]

        SCHED -->|0 2 * * * UTC<br/>yahoo_batch.py| YF
        SCHED -->|0 */8 * * * UTC<br/>patch_missing_1m.py| YF
        YF -->|ohlcv_daily UPSERT| PG
        YF -->|ohlcv_1m DO NOTHING<br/>tick_count=0, vwap=NULL| PG
        YF -.->|isolated backup| S3R
    end

    subgraph Obs ["5. Independent Observability (observability profile)"]
        TEL["Telegraf 1.32<br/>(Host/VM, non-root)"]
        INF[("InfluxDB 2.7<br/>:8087")]
        GRAF["Grafana 11.2.0<br/>:3002<br/>2 Provisioned Dashboards"]

        TEL -->|stockflow_metrics| INF
        INF -->|InfluxDB-StockFlow| GRAF
        PG -->|postgres-stockflow| GRAF
    end
```

---

## 2. Tech Stack

| Layer | Component | Pinned Version / Image | Role |
| :--- | :--- | :--- | :--- |
| **Runtime** | Python | `python:3.9-slim` (`3.9`) | Split images: `Dockerfile.stream` (lightweight Python) & `Dockerfile.gold` (Java + PySpark) |
| **Real-Time Feeds** | Finnhub WS / Binance WS | `websocket-client==1.7.0` | US equities via Finnhub; 24/7 crypto via Binance public combined stream |
| **Message Broker** | Apache Kafka + UI | `confluentinc/confluent-local:7.5.0` (Kafka 3.5), `provectuslabs/kafka-ui:v0.7.2`, `confluent-kafka==2.3.0` | Partitioned trade event bus with 2-day retention and non-root UI |
| **Bronze Storage** | AWS S3 + Parquet | `boto3==1.34.0`, `s3fs==2023.12.2`, `pyarrow==21.0.0`, `pandas==2.2.0`, `numpy==1.26.4` | Immutable UTC date-partitioned raw tick archive |
| **Silver Lakehouse** | Delta Lake (delta-rs) | `deltalake==1.2.1` | ACID Delta table with insert-only `MERGE` deduplication (`minReaderVersion=1`, `minWriterVersion=2`) |
| **Gold Streaming** | PySpark + Delta Spark | `pyspark==3.5.0`, `delta-spark==3.1.0`, `hadoop-aws:3.3.4` | Stateful 1-minute OHLCV + VWAP + tick count aggregation with 5-minute UTC watermark |
| **Batch & Healer** | APScheduler + Yahoo Finance | `APScheduler==3.10.4`, `yfinance==1.2.0` | Cron-scheduled daily OHLCV sync and 1m UTC gap healer in isolated subprocesses |
| **Gold Serving DB** | PostgreSQL | `postgres:16-alpine`, `psycopg2-binary==2.9.12` | UTC-locked relational mart (`ohlcv_1m`, `ohlcv_daily`) with `TIMESTAMPTZ` |
| **Observability** | TIG Stack | `telegraf:1.32`, `influxdb:2.7`, `grafana/grafana:11.2.0` | Profile-isolated Host/VM metrics & PostgreSQL ingestion pulse dashboards |
| **Testing** | Pytest | `pytest==8.3.4` | 77 offline unit & local Delta Lake tests (`tests/unit/`) |

---

## 3. Key Engineering Decisions & Data Integrity

1. **End-to-End UTC Timezone Discipline**
   - Every container runs with `TZ=UTC`; PostgreSQL starts with `-c timezone=UTC`, `PGTZ=UTC`, and stores all timestamps as `TIMESTAMPTZ` ([infra/db/init.sql](infra/db/init.sql)).
   - PySpark locks `spark.sql.session.timeZone=UTC`.
   - `patch_missing_1m.py` normalizes both US equities (`America/New_York` EST/EDT) and crypto (`UTC`) timestamps from `yfinance` to UTC-floored 1-minute boundaries before comparing against `ohlcv_1m`.

2. **Multi-Source Ingestion with Stable Downstream Schema**
   - `src/ingestion/finnhub_producer.py` routes non-`BINANCE:*` symbols (40 US stocks) to Finnhub WebSocket and `BINANCE:*` pairs (10 crypto pairs) to Binance's public combined WebSocket (`ENABLE_BINANCE_WS=true`, no extra API key needed).
   - Both sources emit the exact same 7-field `TradeMessage` schema (`symbol`, `price`, `volume`, `source_timestamp`, `event_id`, `trade_conditions`, `ingestion_timestamp`) into `finnhub_realtime_trades` (topic name retained for backward compatibility).
   - Binance trades construct deterministic, collision-free IDs (`binance:BINANCE:<SYMBOL>:<trade_id>`) so multiple trades occurring in the same millisecond never collide during deduplication.

3. **Idempotency, Backpressure & Fault Tolerance**
   - **Producer:** `enable.idempotence=True`, `acks="all"`, thread-safe `BufferError` drain retries, exponential reconnect backoff + jitter, and 60-second per-source heartbeats.
   - **Bronze:** Commits Kafka offsets synchronously **only after** S3 Parquet upload succeeds (at-least-once). On S3 failure, uses exponential retry backoff (`5s -> 120s`) and pauses/resumes Kafka partitions at `MAX_BUFFER_SIZE=20,000` to prevent OOM and retry storms.
   - **Silver:** Persists processed S3 keys using atomic temp-file + `fsync` + `os.replace` on named volume `stockflow_silver_state`, caps each micro-batch at `MAX_FILES_PER_BATCH=30`, enforces lowercase `asset_class` (`stock` / `crypto`) and microsecond UTC Arrow timestamps, and executes **insert-only `DeltaTable.merge` (`when_not_matched_insert_all`)** with partition pruning — preventing cross-batch duplicates while keeping 0 `remove` actions in `_delta_log` for Spark Structured Streaming compatibility.
   - **Gold:** `wait_for_silver_table` polls `DeltaTable.isDeltaTable` on empty S3 prefixes instead of crash-looping; `open`/`close` tie-break deterministically on `(source_timestamp, ingestion_timestamp, event_id)` rather than price; `vwap` guards against zero volume and preserves SQL `NULL` (never `0.0` or `NaN`); `foreachBatch` rolls back and re-raises PostgreSQL errors so Spark never advances checkpoints past failed writes.
   - **Batch & Healer:** `APScheduler` executes `yahoo_batch.py` and `patch_missing_1m.py` via `subprocess.run` (releasing `pandas`/`yfinance` RAM after each job). `patch_missing_1m.py` performs true mid-series gap detection over `PATCH_LOOKBACK_HOURS` (default 48h, clamped `<= 160h`) and inserts with `ON CONFLICT (symbol, window_start) DO NOTHING`, marking backfilled rows with `tick_count=0` and `vwap=NULL` so they never overwrite or masquerade as real-time candles (`tick_count >= 1`).

4. **Decoupled, Resource-Bounded Infrastructure**
   - Standalone `docker-compose.yml` (`name: stockflow`) with a single internal bridge network (`stockflow_net`), healthcheck-gated `depends_on`, per-container `mem_limit`/`cpus`, and optional Compose profiles (`streaming`, `observability`).
   - Split Dockerfiles keep non-Spark services free of Java/PySpark (`Dockerfile.stream` ~966 MB vs `Dockerfile.gold` ~1.54 GB).
   - Non-privileged `telegraf:1.32` without `user: root` or `/var/run/docker.sock` mount.

---

## 4. Repository Structure

```text
StockFlow/
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile.gold                 # python:3.9-slim + default-jre-headless + PySpark 3.5.0
├── Dockerfile.stream               # python:3.9-slim lightweight runtime (no Java/Spark)
├── docker-compose.yml              # Standalone Core + streaming & observability profiles
├── pytest.ini
├── requirements.txt                # Pinned stream, ingestion & scheduler dependencies
├── requirements-gold.txt           # Pinned PySpark & Delta Spark dependencies
├── requirements-dev.txt            # Local development & pytest dependencies
├── infra/
│   ├── db/
│   │   └── init.sql                # Canonical UTC PostgreSQL schema (ohlcv_1m, ohlcv_daily)
│   └── observability/
│       ├── grafana/provisioning/
│       │   ├── dashboards/
│       │   │   ├── provider.yml
│       │   │   └── json/
│       │   │       ├── stockflow-data-pulse.json
│       │   │       └── stockflow-pipeline-monitor.json
│       │   └── datasources/
│       │       ├── influxdb.yml
│       │       └── postgres.yml
│       └── telegraf/
│           └── telegraf.conf       # Non-privileged Host/VM system metrics config
├── src/
│   ├── config/
│   │   └── settings.py             # Centralized env config, normalization & role validation
│   ├── ingestion/
│   │   ├── finnhub_producer.py     # Multi-source WS producer (Finnhub equities + Binance crypto)
│   │   ├── patch_missing_1m.py     # True 1m UTC gap healer (Yahoo Finance -> ohlcv_1m)
│   │   ├── scheduler.py            # APScheduler UTC cron runner (subprocess isolation)
│   │   └── yahoo_batch.py          # Incremental daily OHLCV loader (-> ohlcv_daily + S3 Raw_yh/)
│   ├── schemas/
│   │   └── trade_schema.py         # Canonical TradeMessage + Finnhub/Binance validators
│   └── streaming/
│       ├── __init__.py
│       ├── bronze_stream.py        # Kafka -> S3 UTC Parquet (post-flush commit + backpressure)
│       ├── silver_stream.py        # S3 Parquet -> Delta Lake (insert-only MERGE + atomic ckpt)
│       └── gold_stream.py          # Delta Lake -> PostgreSQL 1m OHLCV/VWAP (PySpark UTC)
├── tests/
│   └── unit/                       # 77 offline unit & local Delta Lake tests
└── README.md
```

---

## 5. Quickstart (Step-by-Step)

### Prerequisites
- Docker & Docker Compose v2 (tested on Docker Desktop / WSL2 with >= 4 GiB available RAM)
- Finnhub API key ([finnhub.io](https://finnhub.io/)) for US equities
- AWS S3 bucket and IAM credentials with `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`

### Step 1: Configure `.env`
Copy the template and fill in your credentials (never commit `.env`):
```bash
cp .env.example .env
```
Generate a strong random token for `STOCKFLOW_INFLUXDB_TOKEN`:
```bash
python -c "import secrets; print(secrets.token_urlsafe(48))"
```
Ensure these key settings are populated in `.env`:
- `FINNHUB_API_KEY`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_BUCKET_NAME`, `S3_REGION`
- `AWS_S3_ALLOW_UNSAFE_RENAME=true` *(required for single-writer Delta Lake on S3 without a DynamoDB lock table)*
- `GOLD_CHECKPOINT_DIR=s3a://<YOUR_S3_BUCKET_NAME>/checkpoints/gold_stream_v2`
- `POSTGRES_PASSWORD`, `STOCKFLOW_INFLUXDB_PASSWORD`, `STOCKFLOW_INFLUXDB_TOKEN`, `GF_ADMIN_PASSWORD`

### Step 2: Launch Core Infrastructure & Observability
```bash
docker compose --profile observability up -d
```
Wait until `stockflow-postgres`, `stockflow-kafka`, `stockflow-influxdb`, and `stockflow-grafana` report `healthy` (`docker compose ps`).

### Step 3: Create the Kafka Topic (Required Before Streaming)
Create `finnhub_realtime_trades` via CLI with explicit 2-day retention (`172800000` ms) to avoid `UNKNOWN_TOPIC_OR_PART` errors on first start and avoid accidental millisecond typos in Kafka UI:
```bash
docker exec stockflow-kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic finnhub_realtime_trades \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=172800000 \
  --config min.insync.replicas=1
```

### Step 4: Build & Start the Streaming + Scheduler Pipeline
```bash
docker compose --profile streaming up -d --build
```

### Service Endpoints

| Service | Host Endpoint | Container Port | Notes |
| :--- | :--- | :---: | :--- |
| **Grafana** | `http://localhost:3002` | `3000` | Provisioned `StockFlow Data Pulse` & `StockFlow Host & VM Monitor` |
| **InfluxDB v2** | `http://localhost:8087` | `8086` | Org `stockflow`, bucket `stockflow_metrics` |
| **Kafka UI** | `http://localhost:8085` | `8080` | Cluster `stockflow-cluster` (`kafka:29092`) |
| **Kafka Broker (Host)** | `localhost:9094` | `9094` | External `PLAINTEXT_HOST`; containers use `kafka:29092` |
| **Kafka REST / Local** | `http://localhost:8082` | `8082` | Exposed by `confluent-local:7.5.0` |
| **PostgreSQL 16 (UTC)** | `localhost:5433` | `5432` | Database `stockflow_gold`; containers use `postgres:5432` |

### Step 5: Verify Live Data in PostgreSQL
Inspect real-time streamed candles vs. Yahoo Finance healed candles:
```bash
docker exec -i stockflow-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SHOW timezone;

SELECT
  CASE WHEN tick_count > 0 THEN 'realtime' ELSE 'yahoo_healed' END AS source,
  COUNT(*) AS rows,
  COUNT(DISTINCT symbol) AS symbols,
  MIN(window_start) AS min_utc,
  MAX(window_start) AS max_utc
FROM ohlcv_1m
GROUP BY 1
ORDER BY 1;

SELECT symbol, asset_class, window_start, open, high, low, close, volume, vwap, tick_count
FROM ohlcv_1m
WHERE tick_count > 0
ORDER BY window_start DESC, symbol ASC
LIMIT 10;
SQL
```
> **Note on Grafana `StockFlow Data Pulse`:** This dashboard aggregates `ohlcv_1m` by `created_at` (ingestion time) to monitor pipeline write cadence. Scheduled `patch_missing_1m.py` backfill runs insert thousands of historical 1m rows at once and will produce an expected write-rate spike on `created_at`.

---

## 6. Configuration Reference

All environment variables are templated in [.env.example](.env.example):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `FINNHUB_API_KEY` | `""` *(required for producer)* | Finnhub WebSocket token for US equities |
| `WATCHLIST` | 7 stocks + `BINANCE:BTCUSDT` | Comma-separated equities and `BINANCE:*` crypto pairs |
| `ENABLE_BINANCE_WS` | `true` | Routes `BINANCE:*` pairs to Binance public combined WS |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | Kafka broker address (overridden to `kafka:29092` in Compose) |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `""` *(required for S3)* | AWS IAM credentials for Bronze/Silver/Gold S3 access |
| `S3_BUCKET_NAME` | `<YOUR_S3_BUCKET_NAME>` *(required)* | Target AWS S3 bucket for Lakehouse layers |
| `S3_REGION` | `ap-southeast-2` | AWS region for S3 and Spark S3A endpoint |
| `AWS_S3_ALLOW_UNSAFE_RENAME` | `false` | Set `true` for single-writer `deltalake` on S3 without lock table |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `localhost` / `5433` | PostgreSQL connection (overridden to `postgres:5432` in Compose) |
| `POSTGRES_DB` / `POSTGRES_USER` / `POSTGRES_PASSWORD` | `stockflow_gold` / `stockflow` / *(required)* | Gold Layer database credentials |
| `SILVER_CHECKPOINT_PATH` | `./scratch/silver_checkpoint.json` | Atomic JSON checkpoint path (`/app/state/silver_checkpoint.json` in Compose) |
| `GOLD_CHECKPOINT_DIR` | `s3a://<bucket>/checkpoints/gold_stream` | Persistent Spark Structured Streaming checkpoint URI |
| `GOLD_WAIT_SILVER_SECONDS` | `20` | Poll interval while Gold waits for Silver Delta table initialization |
| `MAX_FILES_PER_BATCH` | `30` | Max Bronze Parquet files processed per Silver micro-batch |
| `SILVER_SCAN_DAYS` / `SILVER_FULL_SCAN` | `3` / `false` | Recent UTC day-partition window scanned by Silver (or full bucket scan) |
| `PATCH_LOOKBACK_HOURS` | `48` | Gap-detection lookback window for `patch_missing_1m.py` (clamped `<= 160`) |
| `RUN_ON_STARTUP` | `false` | When `true`, runs healer & daily batch immediately when `scheduler` starts |
| `YAHOO_BATCH_CRON` / `PATCH_1M_CRON` / `SCHEDULER_TIMEZONE` | `0 2 * * *` / `0 */8 * * *` / `UTC` | APScheduler cron triggers and timezone |
| `STOCKFLOW_INFLUXDB_*` / `GF_ADMIN_*` | See `.env.example` | Credentials for the independent `observability` TIG profile |

---

## 7. Testing & Live Validation

### Offline Unit Tests
All unit tests run 100% offline with zero network, AWS, Kafka, or PostgreSQL dependencies (including a local Delta Lake `MERGE` idempotency and protocol-version test on `tmp_path`):
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate | Linux/macOS: source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest tests/unit/ -v
```
Verified result on Python `3.9.13` / `pytest 8.3.4`: **`77 passed in ~10s`** across 9 test modules covering `settings`, `trade_schema` (Finnhub + Binance), `finnhub_producer` routing, `yahoo_batch`, `patch_missing_1m` (EST/EDT -> UTC & mid-series gaps), `bronze_stream`, `silver_stream` (atomic checkpoint + Delta Lake `MERGE`), `gold_stream` (tie-break, nullable VWAP, `foreachBatch` rollback/re-raise, `wait_for_silver_table`), and `scheduler`.

### Live End-to-End Endurance Validation
Verified across all 11 containers running continuously under live Binance 10-pair crypto traffic (50-symbol watchlist: 40 US equities + 10 crypto pairs):
- **Stability & Memory:** `11/11` containers running with `RestartCount=0` and `OOMKilled=false`; total steady-state footprint **~2.44 GiB RAM**.
- **Streaming Throughput:** `89,714+` live trades published to Kafka (`retention.ms=172800000`), `stockflow-bronze-consumer` tracking closely (~857 lag inside a single 30s flush window).
- **Lakehouse & Gold:** `36` UTC-partitioned Bronze Parquet batches -> `36` Silver Delta Lake commits (`minReaderVersion=1`, `minWriterVersion=2`, checkpoint `36/36` files) -> `32` Spark Structured Streaming commits (`checkpoints/gold_stream_v2`) -> **`180` real-time 1m candles** across all 10 crypto pairs with `0` `NaN`/`NULL` VWAP rows.
- **Self-Healing Batch:** Scheduled `16:00 UTC` cron run of `patch_missing_1m.py` backfilled **`55,831` 1m candles** across all 50 symbols (`tick_count=0`, `vwap=NULL`, lowercase `asset_class` `'stock'` / `'crypto'`, `TIMESTAMPTZ` UTC) without colliding with real-time candles.
- **Observability:** `InfluxDB` healthy (`stockflow_metrics` actively receiving Host/VM series) and `Grafana` healthy with both `InfluxDB-StockFlow` and `PostgreSQL-StockFlow` datasources returning `HTTP 200 OK`.

---

## 8. Trade-offs, Resource Notes & Current Limitations

- **Python 3.9 & Java Runtime in `Dockerfile.gold`:** The project remains on `python:3.9-slim` (Python 3.9 reached EOL) to maintain tested compatibility with `pyspark==3.5.0` and `delta-spark==3.1.0`. On Debian 13 (`python:3.9-slim`), `default-jre-headless` installs OpenJDK 21; while `SparkSession` and S3A verified cleanly here, if another environment encounters Java 21 `Subject.getSubject` errors with `hadoop-aws:3.3.4`, pin `python:3.9-slim-bookworm` (OpenJDK 17) or pass `-Djava.security.manager=allow` to Spark JVM options.
- **Single-Writer S3 Delta Lake:** `AWS_S3_ALLOW_UNSAFE_RENAME=true` enables `deltalake` writes on S3 without an external lock provider and is **only safe for a single `silver-stream` replica**. Horizontal scaling of Silver requires a DynamoDB lock table or Unity Catalog / managed Delta log store.
- **Single-Broker Kafka & Topic Naming:** Local Compose runs a single `confluent-local:7.5.0` broker (`replication-factor=1`, `min.insync.replicas=1`) without TLS/SASL — appropriate for local development/portfolio demos, not multi-AZ production. The topic name `finnhub_realtime_trades` is kept unchanged even though `BINANCE:*` crypto ticks are ingested via Binance WebSocket.
- **Market Data Provider Constraints:** Finnhub's free tier allows 50 subscribed symbols and 1 concurrent WebSocket connection per API key; US equities emit zero ticks outside US market hours / holidays, and Finnhub's upstream `BINANCE:*` relay can be silent on free keys. Binance's public WebSocket may be geo-restricted on some networks (disable via `ENABLE_BINANCE_WS=false`).
- **5-Minute Watermark:** `gold-stream` drops ticks arriving more than 5 minutes behind the event-time watermark to bound Spark state memory; gaps beyond that window are recovered by `patch_missing_1m.py`.
- **Container Memory Observations:** Under live load, `stockflow-gold` settled around `1.19 GiB / 1.5 GiB` (79%), `stockflow-silver` around `311 MiB / 384 MiB` (81% — raise to `512m` if processing larger backlogs), and `stockflow-kafka-ui` peaked around `357 MiB` during Spring Boot startup before settling near `271 MiB / 384 MiB` (raise to `512m` if adding many topics).
- **Schema & Telemetry Nuances:** `ohlcv_daily` does not include an `asset_class` column; `ohlcv_1m` uses `tick_count=0` and `vwap=NULL` to distinguish Yahoo-healed candles from streamed candles (`tick_count >= 1`). `Telegraf` collects Host/VM metrics only (no `/var/run/docker.sock` mount for security); harmless `inputs.diskio` device warnings appear on WSL2.
- **Credential Rotation Note:** If upgrading from commits prior to this refactor, rotate PostgreSQL credentials and any previously exposed InfluxDB tokens rather than reusing legacy values.

---

## 9. Clean Shutdown & Reset

- **Stop containers while keeping volumes and state:**
  ```bash
  docker compose --profile streaming --profile observability stop
  ```
- **Stop and remove containers/network (preserves named volumes: Postgres, Kafka, Silver checkpoint, InfluxDB, Grafana):**
  ```bash
  docker compose --profile streaming --profile observability down
  ```
- **Full local wipe (removes named volumes — requires re-creating the Kafka topic and re-initializing PostgreSQL/InfluxDB/Grafana):**
  ```bash
  docker compose --profile streaming --profile observability down -v
  ```
