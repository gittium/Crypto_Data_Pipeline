# Crypto Data Pipeline

[![CI](https://github.com/gittium/Crypto_Data_Pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/gittium/Crypto_Data_Pipeline/actions/workflows/ci.yml)

An end-to-end data pipeline for crypto market data that runs entirely on your machine with Docker Compose: no cloud account or API key needed.

Every 5 minutes, **Apache Airflow** fetches prices from the CoinGecko API, checks their quality, and sends them down two paths:

- **Speed layer:** Kafka → a stream consumer → **MongoDB**, for the latest prices within seconds.
- **Batch layer:** a data lake on **MinIO** (S3 API) with bronze, silver and gold layers. **DuckDB** builds the hourly summaries.

Prometheus and Grafana show whether it's all healthy.

## Architecture

```mermaid
flowchart LR
    API["CoinGecko API<br/>/coins/markets"]
    FETCH["Airflow<br/>fetch"]
    DQ{"data quality<br/>checks"}
    KAFKA[["Kafka topic<br/>crypto-raw-data"]]
    CONSUMER["stream_consumer"]
    MONGO[("MongoDB")]
    DUCK["DuckDB"]

    subgraph LAKE["MinIO bucket: crypto-data-lake"]
        BRONZE[("bronze<br/>raw JSON")]
        QUAR[("quarantine<br/>+ reasons")]
        SILVER[("silver<br/>Parquet")]
        GOLD[("gold<br/>hourly OHLC")]
    end

    API -->|"one call every 5 min"| FETCH
    FETCH --> BRONZE
    FETCH --> DQ
    DQ -->|rejected| QUAR
    DQ -->|valid| KAFKA
    DQ -->|valid| SILVER
    KAFKA --> CONSUMER -->|"idempotent upsert"| MONGO
    SILVER --> DUCK --> GOLD
```

Monitoring runs alongside: **Prometheus** collects metrics from Airflow (through a StatsD exporter), the stream consumer and a MongoDB exporter, and **Grafana** charts them.

## Design decisions

| Decision | Why |
|---|---|
| **Idempotent runs.** File names and keys come from the run's data interval, not the clock; MongoDB writes are upserts on `(symbol, snapshot_ts)`. | Retries and re-runs overwrite their own output instead of creating duplicates. You can replay the whole Kafka topic and the document count doesn't change (see [Try it](#try-it-replay-kafka-without-duplicates)). |
| **Bronze / silver / gold layers.** | Bronze keeps the API response exactly as received, so later layers can be rebuilt. Silver holds validated, typed Parquet. Gold holds per-coin hourly open/high/low/close, rebuilt for the whole hour on each run. |
| **Data quality gate with quarantine.** | Bad records are neither loaded nor silently dropped: they're stored with the reason they failed. If more than half a batch fails, the run fails straight away, without retries. |
| **At-least-once delivery into MongoDB.** | The consumer commits its Kafka offset only after the write succeeds. Together with the upserts, a crash can't lose data or create duplicates. |
| **Hive-style partitions** (`year=/month=/day=/hour=`). | DuckDB and Athena read only the folders a query needs. |
| **Local first, S3 compatible.** | MinIO speaks the S3 API, so the same code runs against AWS S3 by changing settings ([see below](#running-against-aws)). |
| **One bulk API call per run.** | One request for all coins instead of one per coin, which stays far inside CoinGecko's free rate limit. |

## Tech stack

| Part | Tool |
|---|---|
| Orchestration | Apache Airflow 2.8 (LocalExecutor, TaskFlow API) |
| Streaming | Apache Kafka 3.4 (Confluent Platform 7.4 images), Python consumer service |
| Operational store | MongoDB 7 |
| Data lake | MinIO (S3 API), Parquet |
| Transform and query | DuckDB |
| Monitoring | Prometheus, StatsD exporter, MongoDB exporter, Grafana |
| Quality and CI | pytest, ruff, GitHub Actions |

## Quick start

You need Docker with Compose 2.24 or newer, and about 8 GB of free RAM.

```bash
git clone https://github.com/gittium/Crypto_Data_Pipeline.git
cd Crypto_Data_Pipeline
docker compose up -d
```

The first start takes a few minutes: it downloads images and installs Python packages. The DAG starts unpaused and runs every 5 minutes. To change settings (which coins, a CoinGecko API key, retention), copy `.env.example` to `.env` and edit it.

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| MinIO console | http://localhost:9001 | minioadmin / minioadmin |
| Kafka UI | http://localhost:8081 | none |
| Prometheus | http://localhost:9090 | none |
| MongoDB | mongodb://localhost:27017 | root / rootpassword |

To stop: `docker compose down` keeps the data; `docker compose down -v` deletes it.

## Query the lake with DuckDB

With the [DuckDB CLI](https://duckdb.org/docs/installation/) installed, run this from the repository folder:

```bash
duckdb -init sql/duckdb_minio.sql
```

That connects to MinIO and creates two views: `prices` (silver) and `hourly_prices` (gold).

```sql
SELECT symbol, hour_start, readings, open_price_usd, high_price_usd, low_price_usd,
       close_price_usd, round(price_change_pct, 3) AS change_pct
FROM hourly_prices
ORDER BY hour_start DESC, symbol;
```

Part of the output from a real run:

| symbol | hour_start | readings | open | high | low | close | change_pct |
|---|---|---|---|---|---|---|---|
| BTC | 2026-12-07 16:00 | 9 | 47524.0 | 47524.0 | 47325.0 | 47456.0 | -0.143 |
| ETH | 2026-12-07 16:00 | 9 | 1457.5 | 1457.5 | 1447.36 | 1447.63 | -0.677 |

## Data model

```
crypto-data-lake/
├── bronze/coingecko_markets/year=2026/month=12/day=7/hour=16/markets_20261207_163500.json
├── silver/crypto_prices/year=2026/month=12/day=7/hour=16/prices_20261207_163500.parquet
├── gold/hourly_prices/year=2026/month=12/day=7/hour=16/hourly_prices.parquet
└── quarantine/crypto_prices/year=.../rejected_<snapshot>.json   (only when records fail checks)
```

- **Silver:** one row per coin per run, including price, market cap, volume, supply, 24h high/low, 1h/24h/7d/30d change and a 7-day sparkline. `snapshot_ts` identifies the run.
- **Gold:** one row per coin per hour, with `readings`, `open/high/low/close/avg_price_usd`, `avg_volume_usd`, `market_cap_usd` and `price_change_pct`.
- **MongoDB:** `crypto_db.crypto_prices` holds one document per coin per run, with a unique index on `(symbol, snapshot_ts)`.

## Data quality

`validate_crypto_data` checks every record (rules in [`dags/utils/data_quality.py`](dags/utils/data_quality.py)):

- the required fields are present
- the price is above 0
- market cap, volume and supply are not negative
- the 24h high is not below the 24h low
- `last_updated` is less than an hour older than the snapshot
- no symbol appears twice in one batch

Coins the API didn't return are logged as warnings.

- Rejected records are written to `quarantine/` with their reasons and counted in Grafana.
- If more than `DQ_MAX_REJECT_RATIO` (default 50%) of a batch is rejected, the run fails without retries, because retrying would check the same data again.

## Monitoring

The Grafana home dashboard (http://localhost:3000) reads everything from Prometheus:

- **Pipeline health:** data freshness, successful runs, failed tasks, rejected records.
- **Data flow:** valid, rejected and written records per run; consumer lag.
- **Airflow:** run duration, and average duration per task.
- **Storage:** MongoDB documents and operations per second.

The metrics come from three places:

- **Airflow:** sends StatsD metrics, which `monitoring/statsd/statsd_mapping.yml` maps to labeled Prometheus metrics.
- **The DAG:** counts its records as `crypto_pipeline_*_total`.
- **The stream consumer:** serves its own metrics (messages, writes, lag, freshness).

## Try it: replay Kafka without duplicates

Rewind the consumer to the start of the topic. It re-reads every message, and MongoDB ends up with the same number of documents:

```bash
docker stop stream-consumer
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group crypto-mongo-writer --topic crypto-raw-data --reset-offsets --to-earliest --execute
docker start stream-consumer
docker logs stream-consumer --tail 3
```

The log shows `Upserted N records`, and in Prometheus `crypto_consumer_mongo_writes_total` counts the replayed records as `updated`, not `inserted`.

## Running the tests

The tests run inside the same Airflow image as the stack. That covers the unit tests, plus a DAG integrity test that checks the DAG imports cleanly and how its tasks connect:

```bash
docker run --rm -v "${PWD}:/repo:ro" -w /repo -e PYTHONDONTWRITEBYTECODE=1 apache/airflow:2.8.1-python3.10 bash -c "pip install --user -q -r requirements-dev.txt && python -m pytest -q -p no:cacheprovider tests"
```

The command works in bash (Linux, macOS, WSL) and in PowerShell.

The unit tests cover:

- API parsing, against a saved real CoinGecko response
- the data quality rules
- the gold SQL, on local Parquet files with DuckDB
- the consumer's upserts

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs on pull requests and on pushes to `main`. It runs these tests and `ruff`, validates the Compose, Prometheus and Grafana configuration, and builds the consumer image.

## Running against AWS

Set these in `.env`:

- `AWS_S3_ENDPOINT_URL=` (empty)
- your AWS keys, `AWS_S3_BUCKET_NAME` and the `ATHENA_*` settings

Then create the bucket, the Athena database and the table once:

```bash
docker exec airflow-webserver python /opt/airflow/scripts/setup_aws.py
```

After that, the `update_athena_tables` task registers the partition each run writes. Neither CI nor the local stack tests this AWS path.

## Optional components

- **NiFi:** run `docker compose --profile nifi up -d`, then set `NIFI_PG_ID_CRYPTO` to have the DAG start a NiFi process group. The NiFi tasks are skipped otherwise.
- **Extras:** `docker compose --profile extras up -d` adds node-exporter, cAdvisor and sample Postgres and MySQL source databases.

## Project structure

```
dags/
  crypto_pipeline_dag.py   the DAG: fetch -> validate -> Kafka / bronze / silver -> gold
  utils/
    crypto_api.py          CoinGecko client and record normalization
    data_quality.py        validation rules
    lake.py                bucket layout and the DuckDB hourly summary
    s3_utils.py            S3 / MinIO access
    mongodb_utils.py       MongoDB access (metrics, cleanup)
stream_consumer/           Kafka -> MongoDB service (own Docker image)
sql/duckdb_minio.sql       DuckDB CLI setup for querying the lake
monitoring/                Prometheus, StatsD mapping, Grafana provisioning and dashboard
scripts/                   MongoDB init, bucket creation, AWS setup
requirements.txt           packages the Airflow containers add to the official image
requirements-dev.txt       plus the test tools
tests/                     unit tests and the DAG integrity test
```

## Limitations

- **Snapshots, not history.** Prices are snapshots every 5 minutes from a free API. Re-running an old interval fetches *current* prices: storage stays idempotent, but it's not a historical backfill.
- **Single node.** Everything runs on one node: one Kafka broker, and Airflow on the LocalExecutor.
- **Packages install at container start.** The Airflow containers install their extra Python packages (`requirements.txt`) each time they start. That's fine locally; production would bake them into a custom image.
- **Old Airflow and Python.** Airflow 2.8 and Python 3.10 are both past end of life. Moving to Airflow 3 is the natural next step.
- **Third-party MinIO image.** MinIO stopped publishing community Docker images, so the stack uses Chainguard's build (`cgr.dev/chainguard/minio`). Any S3-compatible store would work, because the code only uses the S3 API.

## License

MIT. See [LICENSE](LICENSE).
