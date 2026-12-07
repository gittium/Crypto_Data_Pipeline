"""
Crypto Data Pipeline - Main Orchestration DAG
Handles the complete flow: API → NiFi → Kafka → MongoDB/S3 → Athena
"""

import os
import json
from datetime import datetime, timedelta
from typing import Dict, List, Any

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable

# Import custom utilities
from utils.crypto_api import CryptoAPIClient
from utils.mongodb_utils import MongoDBConnector
from utils.s3_utils import S3Connector

def send_failure_alert(context):
    """
    on_failure_callback: Airflow calls this with the task context when a task fails.
    Integrate with email/Slack/PagerDuty here.
    """
    task_instance = context['task_instance']
    dag_run = context.get('dag_run')

    alert_message = f"""
    Crypto Data Pipeline Failure Alert

    DAG: {task_instance.dag_id}
    Task: {task_instance.task_id}
    Run: {dag_run.run_id if dag_run else 'n/a'}
    Log URL: {task_instance.log_url}
    """

    print(f"ALERT: {alert_message}")


# Default arguments for the DAG
default_args = {
    'owner': 'crypto-pipeline',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,  # no SMTP configured; alerts go through send_failure_alert
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
    'on_failure_callback': send_failure_alert,
}

# DAG configuration
dag = DAG(
    'crypto_data_pipeline',
    default_args=default_args,
    description='Complete crypto data pipeline with real-time and batch processing',
    schedule_interval=timedelta(minutes=5),  # Run every 5 minutes
    catchup=False,
    tags=['crypto', 'pipeline', 'streaming', 'batch'],
    max_active_runs=1,
    render_template_as_native_obj=True,
)

# Environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC_RAW = os.getenv('KAFKA_TOPIC_CRYPTO_RAW', 'crypto-raw-data')
NIFI_BASE_URL = os.getenv('NIFI_BASE_URL', 'https://nifi:8443')
NIFI_USERNAME = os.getenv('NIFI_USERNAME', 'nifi')
NIFI_PASSWORD = os.getenv('NIFI_PASSWORD', 'nifipassword')
NIFI_PG_ID = os.getenv('NIFI_PG_ID_CRYPTO', '')
NIFI_ENABLED = bool(NIFI_PG_ID) and NIFI_PG_ID != 'your_process_group_id_here'
# The batch layer (S3 + Athena) is optional so the pipeline can run without any S3 storage
S3_ENABLED = bool(os.getenv('AWS_S3_BUCKET_NAME'))
# Athena only exists on real AWS; with local S3 (MinIO) the endpoint URL is set and we skip it
ATHENA_ENABLED = S3_ENABLED and not os.getenv('AWS_S3_ENDPOINT_URL')
# Data quality gate: fail the run when more than this share of records is rejected
DQ_MAX_REJECT_RATIO = float(os.getenv('DQ_MAX_REJECT_RATIO', '0.5'))

@task
def health_check():
    """
    Perform health checks on all services
    """
    import requests
    import socket
    from kafka import KafkaProducer
    
    services_status = {}
    
    # Check Kafka
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        producer.close()
        services_status['kafka'] = 'healthy'
    except Exception as e:
        services_status['kafka'] = f'unhealthy: {str(e)}'
    
    # Check NiFi (optional; only when the integration is configured)
    if NIFI_ENABLED:
        try:
            response = requests.get(f"{NIFI_BASE_URL}/nifi-api/system-diagnostics",
                                    verify=False, timeout=10)
            services_status['nifi'] = 'healthy' if response.status_code in [200, 401] else 'unhealthy'
        except Exception as e:
            services_status['nifi'] = f'unhealthy: {str(e)}'
    else:
        services_status['nifi'] = 'disabled'
    
    # Check MongoDB
    try:
        mongo_client = MongoDBConnector()
        mongo_client.test_connection()
        services_status['mongodb'] = 'healthy'
    except Exception as e:
        services_status['mongodb'] = f'unhealthy: {str(e)}'
    
    # Check S3
    try:
        s3_client = S3Connector()
        s3_client.test_connection()
        services_status['s3'] = 'healthy'
    except Exception as e:
        services_status['s3'] = f'unhealthy: {str(e)}'
    
    print("Service Health Check Results:")
    for service, status in services_status.items():
        print(f"  {service}: {status}")
    
    # Fail if critical services are down
    critical_services = ['kafka', 'mongodb']
    for service in critical_services:
        if 'unhealthy' in services_status.get(service, ''):
            raise Exception(f"Critical service {service} is unhealthy")
    
    return services_status

@task
def fetch_crypto_data():
    """
    Fetch all coins with one bulk call to CoinGecko /coins/markets.
    Returns the raw response: it is validated downstream and kept as-is in the bronze layer.
    """
    coin_ids = [c.strip() for c in os.getenv('CRYPTO_SYMBOLS', 'bitcoin,ethereum,cardano').split(',') if c.strip()]

    fetched_at = datetime.utcnow().isoformat()
    coins = CryptoAPIClient().get_markets_raw(coin_ids)
    if not coins:
        raise Exception("CoinGecko /coins/markets returned no data; see the errors above")

    print(f"Fetched {len(coins)} of {len(coin_ids)} requested coins in one API call")
    return {'fetched_at': fetched_at, 'requested_ids': coin_ids, 'coins': coins}

@task(multiple_outputs=True)
def validate_crypto_data(fetched: Dict[str, Any], data_interval_end=None):
    """
    Normalize the raw response and run data quality checks. Valid records continue to
    Kafka and the lake; rejected ones are quarantined with their reasons.
    Fails the run (without retries) when too many records are bad.
    """
    from airflow.exceptions import AirflowFailException
    from utils import lake
    from utils.crypto_api import normalize_market_coin
    from utils.data_quality import split_valid

    # The run's data interval end identifies this snapshot in every sink, so re-runs are idempotent
    snapshot_ts = lake.to_utc_naive(data_interval_end)

    records = []
    for coin in fetched['coins']:
        record = normalize_market_coin(coin, fetched['fetched_at'])
        record['snapshot_ts'] = snapshot_ts.isoformat()
        records.append(record)

    valid, rejected = split_valid(records, snapshot_ts)
    missing_ids = sorted(set(fetched['requested_ids']) - {r['id'] for r in records})

    for item in rejected:
        print(f"REJECTED {item['record'].get('symbol')}: {'; '.join(item['problems'])}")
    if missing_ids:
        print(f"WARNING: the API returned no data for: {', '.join(missing_ids)}")

    if rejected and S3_ENABLED:
        key = lake.quarantine_key(snapshot_ts)
        if not S3Connector().upload_json_data(rejected, key):
            raise Exception(f"Failed to write the quarantine file {key}; see the errors above")
        print(f"Quarantined {len(rejected)} records to {key}")

    report = {
        'records_received': len(records),
        'records_valid': len(valid),
        'records_rejected': len(rejected),
        'missing_ids': missing_ids,
    }
    print(f"Data quality report: {report}")

    reject_ratio = len(rejected) / len(records) if records else 1.0
    if not valid or reject_ratio > DQ_MAX_REJECT_RATIO:
        # Retrying would re-check the same data, so fail straight away
        raise AirflowFailException(
            f"Data quality gate failed: {len(rejected)} of {len(records)} records rejected "
            f"(limit {DQ_MAX_REJECT_RATIO:.0%})"
        )

    return {'records': valid, 'report': report}

@task
def save_raw_response(fetched: Dict[str, Any], data_interval_end=None):
    """
    Bronze layer: keep the API response exactly as received, before any cleaning,
    so silver and gold can be rebuilt from it if the processing logic changes.
    Runs even when validation fails, so a bad response can be inspected.
    """
    from airflow.exceptions import AirflowSkipException
    from utils import lake

    if not S3_ENABLED:
        raise AirflowSkipException("AWS_S3_BUCKET_NAME not set; batch layer (S3) disabled")

    key = lake.bronze_markets_key(lake.to_utc_naive(data_interval_end))
    if not S3Connector().upload_json_data(fetched['coins'], key):
        raise Exception(f"Failed to upload {key} to S3; see the errors above")

    print(f"Saved the raw response ({len(fetched['coins'])} coins) to {key}")
    return key

@task
def send_to_kafka(crypto_data: List[Dict[str, Any]]):
    """
    Send crypto data to Kafka for streaming processing
    """
    from kafka import KafkaProducer
    import time
    
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k else None,
        retries=3,
        retry_backoff_ms=1000,
        acks='all'
    )
    
    sent_count = 0
    
    for data in crypto_data:
        try:
            # Use symbol as key for partitioning
            key = data.get('symbol', 'unknown')
            
            # Add timestamp and pipeline metadata
            enriched_data = {
                **data,
                'pipeline_timestamp': datetime.utcnow().isoformat(),
                'pipeline_source': 'airflow_dag',
                'pipeline_version': '1.0'
            }
            
            # Send to Kafka
            future = producer.send(
                topic=KAFKA_TOPIC_RAW,
                key=key,
                value=enriched_data
            )
            
            # Wait for acknowledgment
            record_metadata = future.get(timeout=10)
            sent_count += 1
            
            print(f"Sent {key} to topic {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")
            
        except Exception as e:
            print(f"Error sending data to Kafka: {str(e)}")
            continue
    
    producer.flush()
    producer.close()
    
    print(f"Successfully sent {sent_count}/{len(crypto_data)} messages to Kafka")
    return sent_count

@task
def get_nifi_access_token():
    """
    Get NiFi access token for API calls
    """
    import requests
    import urllib3
    from airflow.exceptions import AirflowSkipException

    if not NIFI_ENABLED:
        # Skipping here also skips trigger_nifi_flow downstream
        raise AirflowSkipException("NIFI_PG_ID_CRYPTO not set; NiFi integration disabled")

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    try:
        response = requests.post(
            f"{NIFI_BASE_URL}/nifi-api/access/token",
            data=f"username={NIFI_USERNAME}&password={NIFI_PASSWORD}",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            verify=False,
            timeout=30
        )
        
        if response.status_code in [200, 201]:
            token = response.text.strip()
            print(f"Successfully retrieved NiFi token")
            return token
        else:
            raise Exception(f"Failed to get NiFi token: {response.status_code}")
            
    except Exception as e:
        print(f"Error getting NiFi token: {str(e)}")
        raise

@task
def trigger_nifi_flow(token: str):
    """
    Trigger NiFi flow for additional processing
    """
    import requests
    import urllib3
    
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    
    pg_id = NIFI_PG_ID

    try:
        response = requests.put(
            f"{NIFI_BASE_URL}/nifi-api/flow/process-groups/{pg_id}",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json"
            },
            json={"id": pg_id, "state": "RUNNING"},
            verify=False,
            timeout=30
        )
        
        if response.status_code in [200, 201]:
            print("Successfully triggered NiFi flow")
            return {"status": "success", "pg_id": pg_id}
        else:
            raise Exception(f"Failed to trigger NiFi flow: {response.status_code}")
            
    except Exception as e:
        print(f"Error triggering NiFi flow: {str(e)}")
        return {"status": "error", "error": str(e)}

@task
def process_realtime_data(crypto_data: List[Dict[str, Any]]):
    """
    Process and store real-time data in MongoDB
    """
    mongo_client = MongoDBConnector()
    
    processed_count = 0
    
    for data in crypto_data:
        try:
            # Add processing timestamp
            processed_data = {
                **data,
                'processed_timestamp': datetime.utcnow(),
                'data_type': 'realtime',
                'pipeline_stage': 'mongodb_storage'
            }
            
            # Store in MongoDB
            result = mongo_client.insert_crypto_data(processed_data)
            
            if result:
                processed_count += 1
                print(f"Stored {data.get('symbol', 'unknown')} in MongoDB")
                
        except Exception as e:
            print(f"Error processing data for MongoDB: {str(e)}")
            continue
    
    mongo_client.close()
    print(f"Successfully processed {processed_count}/{len(crypto_data)} records to MongoDB")

    # Fail loudly instead of reporting success while records were dropped
    if processed_count < len(crypto_data):
        raise Exception(
            f"Only {processed_count}/{len(crypto_data)} records were written to MongoDB; "
            "see the errors above (e.g. schema validation)"
        )
    return processed_count

@task
def process_batch_data(crypto_data: List[Dict[str, Any]], data_interval_end=None):
    """
    Silver layer: store this run's records in S3 as one Parquet file.
    The file name comes from the run's data interval, so a retry or re-run
    overwrites its own file instead of adding a duplicate.
    """
    from airflow.exceptions import AirflowSkipException
    from utils import lake

    if not S3_ENABLED:
        # Skipping here also skips the gold and Athena tasks downstream
        raise AirflowSkipException("AWS_S3_BUCKET_NAME not set; batch layer (S3/Athena) disabled")

    snapshot_ts = lake.to_utc_naive(data_interval_end)
    s3_key = lake.silver_prices_key(snapshot_ts)

    batch_timestamp = datetime.utcnow().isoformat()
    batch_data = [
        {**data, 'batch_timestamp': batch_timestamp, 'data_type': 'batch', 'pipeline_stage': 's3_storage'}
        for data in crypto_data
    ]

    if not S3Connector().upload_parquet_data(batch_data, s3_key):
        raise Exception(f"Failed to upload {s3_key} to S3; see the errors above")

    print(f"Uploaded {len(batch_data)} records to S3: {s3_key}")
    return {"status": "success", "s3_key": s3_key, "record_count": len(batch_data)}

@task
def build_hourly_summary(data_interval_end=None):
    """
    Gold layer: rebuild this hour's per-coin summary (open, high, low, close, average)
    from all of the hour's silver files with DuckDB, overwriting hourly_prices.parquet.
    Rebuilding the whole hour on every run keeps the result correct after retries.
    """
    from utils import lake

    snapshot_ts = lake.to_utc_naive(data_interval_end)
    bucket = os.getenv('AWS_S3_BUCKET_NAME')
    source = f"s3://{bucket}/{lake.SILVER_PRICES_PREFIX}/{lake.partition_path(snapshot_ts)}/*.parquet"
    target_key = lake.gold_hourly_key(snapshot_ts)

    con = lake.duckdb_connection()
    try:
        rows = lake.write_hourly_summary(con, source, f"s3://{bucket}/{target_key}")
    finally:
        con.close()

    print(f"Wrote {rows} hourly summary rows to s3://{bucket}/{target_key}")
    return {"status": "success", "s3_key": target_key, "row_count": rows}

@task
def update_athena_tables(data_interval_end=None):
    """
    Update Athena table partitions for new data
    """
    import boto3
    from botocore.exceptions import ClientError
    from airflow.exceptions import AirflowSkipException
    from utils import lake

    if not ATHENA_ENABLED:
        raise AirflowSkipException("Athena needs real AWS S3; with local S3 (MinIO), query the Parquet files with DuckDB")

    try:
        athena_client = boto3.client('athena')

        # Register the partition this run wrote to
        snapshot_ts = lake.to_utc_naive(data_interval_end)
        partition_location = f"s3://{os.getenv('AWS_S3_BUCKET_NAME')}/{lake.SILVER_PRICES_PREFIX}/{lake.partition_path(snapshot_ts)}/"

        query = f"""
        ALTER TABLE {os.getenv('ATHENA_DATABASE')}.crypto_data
        ADD IF NOT EXISTS PARTITION (
            year={snapshot_ts.year},
            month={snapshot_ts.month},
            day={snapshot_ts.day},
            hour={snapshot_ts.hour}
        ) LOCATION '{partition_location}'
        """
        
        response = athena_client.start_query_execution(
            QueryString=query,
            ResultConfiguration={
                'OutputLocation': os.getenv('ATHENA_RESULTS_LOCATION')
            },
            WorkGroup=os.getenv('ATHENA_WORKGROUP', 'primary')
        )
        
        print(f"Athena partition update initiated: {response['QueryExecutionId']}")
        return response['QueryExecutionId']
        
    except ClientError as e:
        print(f"Error updating Athena partitions: {str(e)}")
        return None
    except Exception as e:
        print(f"Unexpected error updating Athena: {str(e)}")
        return None

@task(trigger_rule=TriggerRule.NONE_FAILED)  # still runs when the batch layer is skipped
def generate_pipeline_metrics(
    kafka_sent_count: int,
    mongodb_processed_count: int,
    s3_batch_result: Dict[str, Any],
    dq_report: Dict[str, Any],
):
    """
    Generate and log pipeline metrics
    """
    metrics = {
        'pipeline_run_timestamp': datetime.utcnow().isoformat(),
        'records_received': dq_report['records_received'],
        'records_valid': dq_report['records_valid'],
        'records_rejected': dq_report['records_rejected'],
        'kafka_messages_sent': kafka_sent_count,
        'mongodb_records_processed': mongodb_processed_count,
        's3_records_uploaded': s3_batch_result.get('record_count', 0) if s3_batch_result else 0,
        # This task only runs when nothing upstream failed, so no result means the batch layer was skipped
        's3_upload_status': s3_batch_result.get('status', 'failed') if s3_batch_result else 'skipped',
        'pipeline_success_rate': 0.0
    }

    # Calculate success rate over the sinks that are enabled
    total_attempts = kafka_sent_count
    if s3_batch_result:
        successful_operations = min(mongodb_processed_count, metrics['s3_records_uploaded'])
    else:
        successful_operations = mongodb_processed_count
    
    if total_attempts > 0:
        metrics['pipeline_success_rate'] = (successful_operations / total_attempts) * 100
    
    print("Pipeline Metrics:")
    for key, value in metrics.items():
        print(f"  {key}: {value}")
    
    # Store metrics in MongoDB for monitoring
    try:
        mongo_client = MongoDBConnector()
        mongo_client.insert_pipeline_metrics(metrics)
        mongo_client.close()
        print("Metrics stored in MongoDB")
    except Exception as e:
        print(f"Error storing metrics: {str(e)}")
    
    return metrics

@task
def cleanup_old_data():
    """
    Clean up old data based on retention policies
    """
    retention_days = int(os.getenv('DATA_RETENTION_DAYS', '30'))
    cutoff_date = datetime.utcnow() - timedelta(days=retention_days)
    
    cleanup_results = {}
    
    # Clean MongoDB old data
    try:
        mongo_client = MongoDBConnector()
        deleted_count = mongo_client.cleanup_old_data(cutoff_date)
        cleanup_results['mongodb_deleted'] = deleted_count
        mongo_client.close()
        print(f"Deleted {deleted_count} old records from MongoDB")
    except Exception as e:
        print(f"Error cleaning MongoDB data: {str(e)}")
        cleanup_results['mongodb_error'] = str(e)
    
    # Clean S3 old data (optional - can be handled by S3 lifecycle policies)
    try:
        s3_client = S3Connector()
        deleted_objects = s3_client.cleanup_old_data(cutoff_date)
        cleanup_results['s3_deleted'] = len(deleted_objects) if deleted_objects else 0
        print(f"Deleted {cleanup_results['s3_deleted']} old objects from S3")
    except Exception as e:
        print(f"Error cleaning S3 data: {str(e)}")
        cleanup_results['s3_error'] = str(e)
    
    return cleanup_results

# Build the task graph inside the DAG context so every task is attached to `dag`
with dag:
    with TaskGroup("data_ingestion") as data_ingestion_group:
        health_check_task = health_check()
        fetch_data_task = fetch_crypto_data()
        validated = validate_crypto_data(fetch_data_task)

        health_check_task >> fetch_data_task

    with TaskGroup("streaming_processing") as streaming_group:
        kafka_task = send_to_kafka(validated['records'])
        realtime_processing_task = process_realtime_data(validated['records'])

        kafka_task >> realtime_processing_task

    with TaskGroup("batch_processing") as batch_group:
        # Bronze depends only on the fetch, so the raw response is kept even if validation fails
        bronze_task = save_raw_response(fetch_data_task)
        batch_processing_task = process_batch_data(validated['records'])
        hourly_summary_task = build_hourly_summary()
        athena_update_task = update_athena_tables()

        batch_processing_task >> [hourly_summary_task, athena_update_task]

    with TaskGroup("nifi_integration") as nifi_group:
        nifi_token_task = get_nifi_access_token()
        nifi_trigger_task = trigger_nifi_flow(nifi_token_task)

    with TaskGroup("monitoring_cleanup") as monitoring_group:
        metrics_task = generate_pipeline_metrics(
            kafka_task,
            realtime_processing_task,
            batch_processing_task,
            validated['report'],
        )
        cleanup_task = cleanup_old_data()

        metrics_task >> cleanup_task

    # Data dependencies above wire ingestion to the streaming and batch tasks
    validated >> nifi_group
    [streaming_group, batch_group] >> monitoring_group