from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

DATA = Path("/opt/airflow/data")


def select_batch():
    for path in sorted((DATA / "raw").glob("????-??")):
        if all((path / f"{name}.csv").is_file() for name in ("orders", "order_items", "customers", "products")):
            return path.name
    raise ValueError("No complete batch")


def archive(batch):
    target = DATA / "archive" / batch
    target.parent.mkdir(exist_ok=True)
    source = DATA / "raw" / batch
    if source.exists() or not target.exists():
        source.rename(target)


with DAG("olist_lakehouse", start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
         schedule="@continuous", catchup=False, max_active_runs=1,
         default_args={"retries": 1, "retry_delay": timedelta(seconds=20)}) as dag:
    sensor = FileSensor(task_id="attente", fs_conn_id="fs_default", filepath="raw/????-??/orders.csv",
                        poke_interval=5, timeout=86400, soft_fail=True)
    select = PythonOperator(task_id="lot", python_callable=select_batch)
    sensor >> select
    previous = select
    for name, script in [("bronze", "01_bronze_ingestion"), ("silver", "02_silver_cleaning"),
                         ("gold", "03_gold_bi"), ("ml", "04_ml_late_prediction")]:
        task = BashOperator(task_id=name, bash_command=f'python /opt/airflow/jobs/{script}.py "$LOT"',
                            env={"LOT": "{{ ti.xcom_pull(task_ids='lot') }}"}, append_env=True)
        previous >> task
        previous = task
    previous >> PythonOperator(task_id="archive", python_callable=archive,
                               op_kwargs={"batch": "{{ ti.xcom_pull(task_ids='lot') }}"})
