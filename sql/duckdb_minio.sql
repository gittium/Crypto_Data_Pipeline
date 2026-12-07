-- Query the data lake in MinIO from your own machine with the DuckDB CLI:
--
--   duckdb -init sql/duckdb_minio.sql
--
-- (run from the repository folder while the stack is up: docker compose up -d)
--
-- Example queries once it starts:
--   SELECT symbol, current_price_usd, snapshot_ts FROM prices ORDER BY snapshot_ts DESC LIMIT 10;
--   SELECT * FROM hourly_prices ORDER BY hour_start DESC, symbol;
--   SELECT symbol, round(avg(close_price_usd), 2) AS avg_close FROM hourly_prices GROUP BY symbol;

INSTALL httpfs;
LOAD httpfs;

CREATE OR REPLACE SECRET minio (
    TYPE s3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT 'localhost:9000',
    URL_STYLE 'path',
    USE_SSL false
);

-- Silver: one row per coin per pipeline run
CREATE OR REPLACE VIEW prices AS
SELECT * FROM read_parquet('s3://crypto-data-lake/silver/crypto_prices/**/*.parquet', union_by_name = true);

-- Gold: one row per coin per hour (open, high, low, close, average)
CREATE OR REPLACE VIEW hourly_prices AS
SELECT * FROM read_parquet('s3://crypto-data-lake/gold/hourly_prices/**/*.parquet', union_by_name = true);
