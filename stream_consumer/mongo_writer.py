"""
Speed layer: Kafka -> MongoDB.

Reads validated price records from the crypto-raw-data topic and upserts them into
MongoDB's crypto_prices collection, so dashboards see new prices within seconds.

- At-least-once delivery: Kafka offsets are committed only after a batch is in MongoDB.
  If the process dies mid-batch, the batch is read again after the restart.
- Idempotent writes: each record is upserted on (symbol, snapshot_ts), so a message
  that is delivered twice updates the same document instead of creating a duplicate.
- Prometheus metrics on :8000/metrics (messages, writes, consumer lag, freshness).
"""

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from typing import Any, Optional

from kafka import KafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pymongo import ASCENDING, MongoClient, UpdateOne
from pymongo.errors import BulkWriteError

log = logging.getLogger('mongo_writer')

TOPIC = os.getenv('KAFKA_TOPIC_CRYPTO_RAW', 'crypto-raw-data')
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092').split(',')
GROUP_ID = os.getenv('KAFKA_CONSUMER_GROUP', 'crypto-mongo-writer')
MONGODB_URI = os.getenv(
    'MONGODB_URI', 'mongodb://crypto_user:crypto_password@mongodb:27017/crypto_db?authSource=crypto_db'
)
MONGODB_DATABASE = os.getenv('MONGODB_DATABASE', 'crypto_db')
MONGODB_COLLECTION = os.getenv('MONGODB_COLLECTION_PRICES', 'crypto_prices')
METRICS_PORT = int(os.getenv('METRICS_PORT', '8000'))
LAG_CHECK_SECONDS = 10

MESSAGES = Counter('crypto_consumer_messages_total', 'Kafka messages read, by result', ['result'])
MONGO_WRITES = Counter('crypto_consumer_mongo_writes_total', 'MongoDB upserts, by outcome', ['outcome'])
LAG = Gauge('crypto_consumer_lag_messages', 'Messages in the topic that this consumer group has not read yet')
LAST_SNAPSHOT = Gauge(
    'crypto_consumer_last_snapshot_timestamp_seconds', 'snapshot_ts of the newest record written, as Unix time'
)
BATCH_SECONDS = Histogram('crypto_consumer_batch_write_seconds', 'Time to write one batch to MongoDB')

# A record without these can't be stored idempotently (or fails MongoDB's validator)
REQUIRED_FIELDS = ('symbol', 'snapshot_ts', 'fetch_timestamp')


def parse_message(raw: Optional[bytes]) -> Optional[dict]:
    """Decode a Kafka message value; None if it is not a JSON object."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def to_upsert(record: Optional[dict], now: datetime) -> Optional[UpdateOne]:
    """The idempotent MongoDB write for one record, or None if the record is unusable."""
    if not record or any(not record.get(field) for field in REQUIRED_FIELDS):
        return None
    document = {key: value for key, value in record.items() if key != '_id'}
    document.update({'processed_timestamp': now, 'data_type': 'realtime', 'pipeline_stage': 'mongodb_storage'})
    return UpdateOne(
        {'symbol': record['symbol'], 'snapshot_ts': record['snapshot_ts']},
        {'$set': document, '$setOnInsert': {'inserted_at': now}},
        upsert=True,
    )


def write_batch(collection, operations) -> None:
    """Upsert a batch; documents MongoDB rejects are logged and counted instead of blocking the stream."""
    with BATCH_SECONDS.time():
        try:
            result = collection.bulk_write(operations, ordered=False).bulk_api_result
        except BulkWriteError as error:
            result = error.details
            for write_error in result.get('writeErrors', []):
                log.error("MongoDB rejected a record: %s", write_error.get('errmsg'))
            MONGO_WRITES.labels(outcome='rejected').inc(len(result.get('writeErrors', [])))
    MONGO_WRITES.labels(outcome='inserted').inc(result.get('nUpserted', 0))
    MONGO_WRITES.labels(outcome='updated').inc(result.get('nMatched', 0))


def update_lag(consumer: KafkaConsumer) -> None:
    partitions = list(consumer.assignment())
    if partitions:
        end_offsets = consumer.end_offsets(partitions)
        LAG.set(sum(max(end_offsets[tp] - consumer.position(tp), 0) for tp in partitions))


def run() -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    start_http_server(METRICS_PORT)

    collection = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=10000)[MONGODB_DATABASE][MONGODB_COLLECTION]
    # The upsert key; also stops duplicates if two writers ever race
    collection.create_index(
        [('symbol', ASCENDING), ('snapshot_ts', ASCENDING)],
        name='symbol_snapshot_idx', unique=True,
        partialFilterExpression={'snapshot_ts': {'$exists': True}},
    )

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        enable_auto_commit=False,      # commit only after the write succeeded
        auto_offset_reset='earliest',  # a new consumer group starts from the oldest retained message
    )

    stopping = False

    def request_stop(signum, frame):
        nonlocal stopping
        log.info("Received signal %s, finishing the current batch", signum)
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    log.info("Consuming %s as group %s; writing to %s.%s", TOPIC, GROUP_ID, MONGODB_DATABASE, MONGODB_COLLECTION)
    next_lag_check = 0.0
    newest_written = None

    while not stopping:
        batch = consumer.poll(timeout_ms=1000, max_records=500)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        operations, newest_snapshot = [], None

        for messages in batch.values():
            for message in messages:
                record = parse_message(message.value)
                operation = to_upsert(record, now)
                if operation is None:
                    MESSAGES.labels(result='invalid').inc()
                    log.warning("Skipping unusable message at %s[%d] offset %d",
                                message.topic, message.partition, message.offset)
                    continue
                operations.append(operation)
                newest_snapshot = max(newest_snapshot or record['snapshot_ts'], record['snapshot_ts'])

        if operations:
            write_batch(collection, operations)
            MESSAGES.labels(result='written').inc(len(operations))
            # Replayed old messages must not move the freshness gauge backwards
            newest_written = max(newest_written or newest_snapshot, newest_snapshot)
            LAST_SNAPSHOT.set(datetime.fromisoformat(newest_written).replace(tzinfo=timezone.utc).timestamp())
            log.info("Upserted %d records into MongoDB (newest snapshot %s)", len(operations), newest_snapshot)

        if batch:
            consumer.commit()  # the batch is in MongoDB, so it is safe to move on

        if time.monotonic() >= next_lag_check:
            update_lag(consumer)
            next_lag_check = time.monotonic() + LAG_CHECK_SECONDS

    consumer.close()
    log.info("Stopped")


if __name__ == '__main__':
    run()
