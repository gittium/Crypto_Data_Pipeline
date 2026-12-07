from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
import pytest

from utils import lake


def test_partition_path_is_unpadded_hive_style():
    assert lake.partition_path(datetime(2026, 3, 7, 5, 0)) == 'year=2026/month=3/day=7/hour=5'


def test_keys_come_from_the_snapshot_time():
    ts = datetime(2026, 12, 7, 16, 35)
    assert lake.silver_prices_key(ts) == (
        'silver/crypto_prices/year=2026/month=12/day=7/hour=16/prices_20261207_163500.parquet'
    )
    assert lake.gold_hourly_key(ts) == 'gold/hourly_prices/year=2026/month=12/day=7/hour=16/hourly_prices.parquet'
    assert lake.bronze_markets_key(ts) == (
        'bronze/coingecko_markets/year=2026/month=12/day=7/hour=16/markets_20261207_163500.json'
    )
    assert lake.quarantine_key(ts) == (
        'quarantine/crypto_prices/year=2026/month=12/day=7/hour=16/rejected_20261207_163500.json'
    )


def test_to_utc_naive_converts_aware_times():
    aware = datetime(2026, 12, 7, 18, 35, tzinfo=timezone(timedelta(hours=2)))
    assert lake.to_utc_naive(aware) == datetime(2026, 12, 7, 16, 35)
    assert lake.to_utc_naive(datetime(2026, 12, 7, 16, 35)) == datetime(2026, 12, 7, 16, 35)


def test_sql_literal_escapes_quotes():
    assert lake.sql_literal("it's") == "'it''s'"


def write_silver_file(folder, snapshot, prices, fetched_at=None):
    rows = [
        {
            'symbol': symbol,
            'name': symbol.title(),
            'current_price_usd': price,
            'total_volume_usd': 1000.0,
            'market_cap_usd': price * 10,
            'snapshot_ts': pd.Timestamp(snapshot),
            'fetch_timestamp': pd.Timestamp(fetched_at or snapshot),
        }
        for symbol, price in prices.items()
    ]
    path = folder / f"prices_{snapshot:%Y%m%d_%H%M%S}_{(fetched_at or snapshot):%S}.parquet"
    pd.DataFrame(rows).to_parquet(path)


def test_hourly_summary_aggregates_one_hour(tmp_path):
    hour = datetime(2026, 12, 7, 16, 0)
    write_silver_file(tmp_path, hour + timedelta(minutes=5), {'BTC': 100.0, 'ETH': 10.0})
    write_silver_file(tmp_path, hour + timedelta(minutes=10), {'BTC': 120.0, 'ETH': 9.0})
    write_silver_file(tmp_path, hour + timedelta(minutes=15), {'BTC': 90.0, 'ETH': 11.0})
    # A retry wrote the 16:15 snapshot a second time: it must not be counted twice
    write_silver_file(
        tmp_path, hour + timedelta(minutes=15), {'BTC': 90.0, 'ETH': 11.0},
        fetched_at=hour + timedelta(minutes=15, seconds=30),
    )

    target = tmp_path / 'hourly_prices.parquet'
    con = duckdb.connect()
    rows = lake.write_hourly_summary(con, str(tmp_path / 'prices_*.parquet'), str(target))

    assert rows == 2
    summary = pd.read_parquet(target).set_index('symbol')
    btc = summary.loc['BTC']
    assert btc['readings'] == 3
    assert btc['open_price_usd'] == 100.0
    assert btc['close_price_usd'] == 90.0
    assert btc['high_price_usd'] == 120.0
    assert btc['low_price_usd'] == 90.0
    assert btc['avg_price_usd'] == pytest.approx(103.333, abs=1e-3)
    assert btc['price_change_pct'] == pytest.approx(-10.0)
    assert pd.Timestamp(btc['hour_start']) == pd.Timestamp(hour)
    assert summary.loc['ETH', 'close_price_usd'] == 11.0


def test_hourly_summary_overwrites_its_output(tmp_path):
    hour = datetime(2026, 12, 7, 16, 0)
    write_silver_file(tmp_path, hour + timedelta(minutes=5), {'BTC': 100.0})
    target = tmp_path / 'hourly_prices.parquet'
    con = duckdb.connect()
    lake.write_hourly_summary(con, str(tmp_path / 'prices_*.parquet'), str(target))

    write_silver_file(tmp_path, hour + timedelta(minutes=10), {'BTC': 110.0})
    lake.write_hourly_summary(con, str(tmp_path / 'prices_*.parquet'), str(target))

    summary = pd.read_parquet(target)
    assert len(summary) == 1
    assert summary.loc[0, 'readings'] == 2
