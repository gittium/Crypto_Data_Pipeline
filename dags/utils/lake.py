"""
Data lake layout and DuckDB transforms.

The bucket is split into layers (the "medallion" pattern):

  bronze/coingecko_markets/<partition>/markets_<ts>.json   raw API response, exactly as received
  silver/crypto_prices/<partition>/prices_<ts>.parquet     validated, typed records; one file per pipeline run
  gold/hourly_prices/<partition>/hourly_prices.parquet     per-coin hourly summary, rebuilt by DuckDB on every run
  quarantine/crypto_prices/<partition>/rejected_<ts>.json  records that failed data quality checks, with reasons

<partition> is year=YYYY/month=M/day=D/hour=H (Hive style), so query engines such as
DuckDB and Athena read only the folders a query needs. File names come from the run's
data interval, not the wall clock, so re-running a pipeline run overwrites its own files
instead of adding duplicates (idempotency).
"""

import os
from datetime import datetime, timezone
from urllib.parse import urlparse

BRONZE_MARKETS_PREFIX = 'bronze/coingecko_markets'
SILVER_PRICES_PREFIX = 'silver/crypto_prices'
GOLD_HOURLY_PREFIX = 'gold/hourly_prices'
QUARANTINE_PREFIX = 'quarantine/crypto_prices'


def to_utc_naive(ts: datetime) -> datetime:
    """Airflow passes timezone-aware UTC datetimes; the lake stores naive UTC, like fetch_timestamp."""
    if ts.tzinfo is None:
        return ts
    return datetime.fromtimestamp(ts.timestamp(), tz=timezone.utc).replace(tzinfo=None)


def partition_path(ts: datetime) -> str:
    """Hive-style partition folders. Unpadded numbers match the Athena partition projection ('M', 'd', 'H')."""
    return f"year={ts.year}/month={ts.month}/day={ts.day}/hour={ts.hour}"


def bronze_markets_key(snapshot_ts: datetime) -> str:
    return f"{BRONZE_MARKETS_PREFIX}/{partition_path(snapshot_ts)}/markets_{snapshot_ts:%Y%m%d_%H%M%S}.json"


def quarantine_key(snapshot_ts: datetime) -> str:
    return f"{QUARANTINE_PREFIX}/{partition_path(snapshot_ts)}/rejected_{snapshot_ts:%Y%m%d_%H%M%S}.json"


def silver_prices_key(snapshot_ts: datetime) -> str:
    return f"{SILVER_PRICES_PREFIX}/{partition_path(snapshot_ts)}/prices_{snapshot_ts:%Y%m%d_%H%M%S}.parquet"


def gold_hourly_key(snapshot_ts: datetime) -> str:
    return f"{GOLD_HOURLY_PREFIX}/{partition_path(snapshot_ts)}/hourly_prices.parquet"


def sql_literal(value) -> str:
    """Quote a value as a DuckDB string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def duckdb_connection():
    """
    In-memory DuckDB connection that reads and writes the bucket over the S3 API, with the
    same settings boto3 uses: local MinIO when AWS_S3_ENDPOINT_URL is set, otherwise AWS S3.
    """
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")

    options = {'TYPE': 's3', 'REGION': sql_literal(os.getenv('AWS_DEFAULT_REGION', 'us-east-1'))}
    key_id, secret = os.getenv('AWS_ACCESS_KEY_ID'), os.getenv('AWS_SECRET_ACCESS_KEY')
    if key_id and secret:
        options['KEY_ID'] = sql_literal(key_id)
        options['SECRET'] = sql_literal(secret)
    else:
        options['PROVIDER'] = 'credential_chain'  # IAM role or AWS config files

    endpoint = os.getenv('AWS_S3_ENDPOINT_URL')
    if endpoint:
        url = urlparse(endpoint)
        options['ENDPOINT'] = sql_literal(url.netloc)
        options['URL_STYLE'] = sql_literal('path')
        options['USE_SSL'] = 'true' if url.scheme == 'https' else 'false'

    con.execute("CREATE SECRET lake (" + ", ".join(f"{k} {v}" for k, v in options.items()) + ")")
    return con


# One row per coin for the silver files of one hour. A run's file can be written more than
# once (retries), so keep one row per coin per snapshot before aggregating.
HOURLY_SUMMARY_SQL = """
WITH snapshots AS (
    SELECT *
    FROM read_parquet({source}, union_by_name = true)
    QUALIFY row_number() OVER (PARTITION BY symbol, snapshot_ts ORDER BY fetch_timestamp DESC) = 1
),
hourly AS (
    SELECT
        symbol,
        arg_max(name, snapshot_ts)              AS name,
        date_trunc('hour', min(snapshot_ts))    AS hour_start,
        count(*)                                AS readings,
        arg_min(current_price_usd, snapshot_ts) AS open_price_usd,
        max(current_price_usd)                  AS high_price_usd,
        min(current_price_usd)                  AS low_price_usd,
        arg_max(current_price_usd, snapshot_ts) AS close_price_usd,
        avg(current_price_usd)                  AS avg_price_usd,
        avg(total_volume_usd)                   AS avg_volume_usd,
        arg_max(market_cap_usd, snapshot_ts)    AS market_cap_usd,
        max(snapshot_ts)                        AS last_snapshot_ts
    FROM snapshots
    GROUP BY symbol
)
SELECT
    *,
    (close_price_usd - open_price_usd) / nullif(open_price_usd, 0) * 100 AS price_change_pct
FROM hourly
ORDER BY symbol
"""


def write_hourly_summary(con, source_glob: str, target_path: str) -> int:
    """Summarise the silver files matching source_glob into one Parquet file at target_path; returns the row count."""
    con.execute(
        "CREATE OR REPLACE TEMP TABLE hourly_summary AS "
        + HOURLY_SUMMARY_SQL.format(source=sql_literal(source_glob))
    )
    con.execute(f"COPY hourly_summary TO {sql_literal(target_path)} (FORMAT parquet)")
    return con.execute("SELECT count(*) FROM hourly_summary").fetchone()[0]
