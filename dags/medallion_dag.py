from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'dev',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

APP_PATH = os.getenv('APP_PATH', '/opt/app')
KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'transactions_raw')
RAW_DIR = os.getenv('RAW_DIR', f'{APP_PATH}/data/raw')
SILVER_DIR = os.getenv('SILVER_DIR', f'{APP_PATH}/data/silver')
GOLD_DIR = os.getenv('GOLD_DIR', f'{APP_PATH}/data/gold')

with DAG(
    dag_id='medallion_pipeline',
    default_args=default_args,
    schedule_interval='@hourly',
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    ingest_cmd = f'python {APP_PATH}/src/ingest/kafka_consumer.py --bootstrap {KAFKA_BOOTSTRAP} --topic {KAFKA_TOPIC} --raw-dir {RAW_DIR}'
    silver_cmd = f'python {APP_PATH}/src/transform/silver_transform.py --raw-dir {RAW_DIR} --silver-dir {SILVER_DIR}'
    gold_cmd = f'python {APP_PATH}/src/transform/gold_transform.py --silver-dir {SILVER_DIR} --gold-dir {GOLD_DIR}'

    ingest = BashOperator(
        task_id='ingest_from_kafka',
        bash_command=ingest_cmd,
    )

    silver = BashOperator(
        task_id='silver_transform',
        bash_command=silver_cmd,
    )

    gold = BashOperator(
        task_id='gold_transform',
        bash_command=gold_cmd,
    )

    ingest >> silver >> gold
