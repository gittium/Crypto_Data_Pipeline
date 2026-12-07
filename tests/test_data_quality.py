from datetime import datetime

from utils.data_quality import check_record, parse_utc, split_valid

SNAPSHOT = datetime(2026, 12, 7, 16, 35)


def good_record(**overrides):
    record = {
        'id': 'bitcoin',
        'symbol': 'BTC',
        'name': 'Bitcoin',
        'current_price_usd': 47524.0,
        'market_cap_usd': 956189357057.0,
        'total_volume_usd': 47960127562.0,
        'circulating_supply': 19900000.0,
        'high_24h': 48702.0,
        'low_24h': 45612.0,
        'last_updated': '2026-12-07T16:34:45.000Z',
        'snapshot_ts': SNAPSHOT.isoformat(),
    }
    record.update(overrides)
    return record


def test_good_record_passes():
    assert check_record(good_record(), SNAPSHOT) == []


def test_missing_and_empty_required_fields_are_reported():
    problems = check_record(good_record(current_price_usd=None, symbol=''), SNAPSHOT)
    assert 'missing current_price_usd' in problems
    assert 'missing symbol' in problems


def test_price_must_be_positive():
    assert any('current_price_usd must be > 0' in p for p in check_record(good_record(current_price_usd=0.0), SNAPSHOT))


def test_negative_volume_is_rejected():
    assert any('total_volume_usd must be >= 0' in p for p in check_record(good_record(total_volume_usd=-1.0), SNAPSHOT))


def test_high_below_low_is_rejected():
    problems = check_record(good_record(high_24h=100.0, low_24h=200.0), SNAPSHOT)
    assert any('high_24h' in p for p in problems)


def test_stale_data_is_rejected():
    problems = check_record(good_record(last_updated='2026-12-07T14:00:00.000Z'), SNAPSHOT)
    assert any(p.startswith('stale') for p in problems)


def test_unparseable_timestamp_is_rejected():
    problems = check_record(good_record(last_updated='yesterday'), SNAPSHOT)
    assert any('not a timestamp' in p for p in problems)


def test_split_valid_separates_and_flags_duplicates():
    records = [
        good_record(),
        good_record(id='ethereum', symbol='ETH', name='Ethereum', current_price_usd=-5.0),
        good_record(),  # same symbol twice in one batch
    ]
    valid, rejected = split_valid(records, SNAPSHOT)

    assert [r['symbol'] for r in valid] == ['BTC']
    assert len(rejected) == 2
    assert any('must be > 0' in p for p in rejected[0]['problems'])
    assert any('duplicate symbol BTC' in p for p in rejected[1]['problems'])


def test_parse_utc_handles_zones():
    assert parse_utc('2026-12-07T16:34:45.000Z') == datetime(2026, 12, 7, 16, 34, 45)
    assert parse_utc('2026-12-07T18:34:45+02:00') == datetime(2026, 12, 7, 16, 34, 45)
    assert parse_utc('2026-12-07T16:34:45') == datetime(2026, 12, 7, 16, 34, 45)
    assert parse_utc(None) is None
