"""
DAG integrity: the DAG file imports cleanly and is wired the way the design says.
Needs Airflow installed, so it runs inside the Airflow image (see README.md).
"""

from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip('airflow')

from airflow.models import DagBag  # noqa: E402

DAGS_FOLDER = Path(__file__).resolve().parents[1] / 'dags'
DAG_ID = 'crypto_data_pipeline'


@pytest.fixture(scope='module')
def dag():
    dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
    assert dagbag.import_errors == {}
    # dagbag.dags, not get_dag(): get_dag() also consults the metadata database, which tests don't have
    return dagbag.dags.get(DAG_ID)


def upstream(dag, task_id):
    return dag.get_task(task_id).upstream_task_ids


def test_schedule_and_run_settings(dag):
    assert dag is not None
    assert dag.schedule_interval == timedelta(minutes=5)
    assert dag.catchup is False
    assert dag.max_active_runs == 1


def test_validation_gates_both_sinks(dag):
    assert upstream(dag, 'data_ingestion.validate_crypto_data') == {'data_ingestion.fetch_crypto_data'}
    assert upstream(dag, 'streaming_processing.send_to_kafka') == {'data_ingestion.validate_crypto_data'}
    assert upstream(dag, 'batch_processing.process_batch_data') == {'data_ingestion.validate_crypto_data'}


def test_raw_response_is_saved_even_if_validation_fails(dag):
    # Bronze depends on the fetch only, not on validation
    assert upstream(dag, 'batch_processing.save_raw_response') == {'data_ingestion.fetch_crypto_data'}


def test_gold_is_built_from_silver(dag):
    assert upstream(dag, 'batch_processing.build_hourly_summary') == {'batch_processing.process_batch_data'}


def test_dag_no_longer_writes_to_mongodb_directly(dag):
    # MongoDB is fed by stream_consumer from Kafka
    assert 'streaming_processing.process_realtime_data' not in dag.task_ids
