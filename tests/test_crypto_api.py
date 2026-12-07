from datetime import datetime

from utils.crypto_api import FLOAT_FIELDS, coerce_numeric_types, normalize_market_coin
from utils.data_quality import split_valid

FETCHED_AT = '2026-12-07T16:35:01.000000'


def test_normalize_maps_the_markets_response(markets_response):
    records = [normalize_market_coin(coin, FETCHED_AT) for coin in markets_response]
    btc = next(r for r in records if r['id'] == 'bitcoin')

    assert btc['symbol'] == 'BTC'
    assert btc['name'] == 'Bitcoin'
    assert btc['data_source'] == 'coingecko_markets'
    assert btc['fetch_timestamp'] == FETCHED_AT
    assert btc['current_price_usd'] > 0
    assert btc['last_updated'].endswith('Z')
    assert len(btc['sparkline_7d']) == 168


def test_numeric_fields_are_always_floats(markets_response):
    # The API sends whole numbers as JSON integers (e.g. a BTC price of 47524);
    # MongoDB's validator and the Parquet schema both expect doubles
    assert isinstance(markets_response[0]['current_price'], int)

    for coin in markets_response:
        record = normalize_market_coin(coin, FETCHED_AT)
        for field in FLOAT_FIELDS:
            assert record.get(field) is None or isinstance(record[field], float), field
        assert all(isinstance(p, float) for p in record['sparkline_7d'])
        assert isinstance(record['market_cap_rank'], int)


def test_coerce_keeps_none():
    assert coerce_numeric_types({'max_supply': None, 'ath': 5})['max_supply'] is None


def test_real_response_passes_data_quality(markets_response):
    snapshot = datetime(2026, 12, 7, 16, 35)
    records = []
    for coin in markets_response:
        record = normalize_market_coin(coin, FETCHED_AT)
        record['snapshot_ts'] = snapshot.isoformat()
        records.append(record)

    valid, rejected = split_valid(records, snapshot)
    assert rejected == []
    assert {r['symbol'] for r in valid} == {'BTC', 'ETH', 'ADA'}
