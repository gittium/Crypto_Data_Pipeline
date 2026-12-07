import json
from datetime import datetime

from pymongo import UpdateOne

from mongo_writer import parse_message, to_upsert

NOW = datetime(2026, 12, 7, 16, 35, 5)


def record(**overrides):
    value = {
        'symbol': 'BTC',
        'snapshot_ts': '2026-12-07T16:35:00',
        'fetch_timestamp': '2026-12-07T16:35:01.123456',
        'current_price_usd': 47524.0,
    }
    value.update(overrides)
    return value


def test_parse_message_accepts_only_json_objects():
    assert parse_message(json.dumps(record()).encode()) == record()
    assert parse_message(b'not json') is None
    assert parse_message(b'[1, 2]') is None
    assert parse_message(None) is None


def test_upsert_is_keyed_on_symbol_and_snapshot():
    expected = UpdateOne(
        {'symbol': 'BTC', 'snapshot_ts': '2026-12-07T16:35:00'},
        {
            '$set': {
                **record(),
                'processed_timestamp': NOW,
                'data_type': 'realtime',
                'pipeline_stage': 'mongodb_storage',
            },
            '$setOnInsert': {'inserted_at': NOW},
        },
        upsert=True,
    )
    assert to_upsert(record(), NOW) == expected


def test_records_that_cannot_be_stored_idempotently_are_skipped():
    assert to_upsert(record(snapshot_ts=None), NOW) is None
    assert to_upsert(record(symbol=''), NOW) is None
    assert to_upsert({k: v for k, v in record().items() if k != 'fetch_timestamp'}, NOW) is None
    assert to_upsert(None, NOW) is None


def test_mongo_id_from_the_message_is_never_written():
    with_id = to_upsert(record(_id='abc'), NOW)
    assert with_id == to_upsert(record(), NOW)
