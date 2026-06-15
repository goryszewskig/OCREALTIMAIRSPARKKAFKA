# Importing required modules
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kafka_streaming_service import initiate_stream

DAG_START_DATE = datetime(2024, 1, 1, 0, 0)

DAG_DEFAULT_ARGS = {
    "owner": "airflow",
    "start_date": DAG_START_DATE,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "env": {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka_broker_1:19092,kafka_broker_2:19093,kafka_broker_3:19094",
        "KAFKA_TOPIC": "names_topic",
        "KAFKA_DLQ_TOPIC": "names_topic_dlq"
    }
}

with DAG(
    "name_stream_dag",
    default_args=DAG_DEFAULT_ARGS,
    schedule_interval="0 1 * * *",
    catchup=False,
    description="Stream random names to Kafka topic",
    max_active_runs=1
) as dag:
    kafka_stream_task = PythonOperator(
        task_id="stream_to_kafka_task",
        python_callable=initiate_stream,
        dag=dag
    )

    kafka_stream_task

