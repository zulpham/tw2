"""Example: the same load, configured so green means rows landed.
Synthetic illustration only."""
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.timetables.interval import CronDataIntervalTimetable

SCHEMA = Variable.get("target_schema")  # no default: missing Variable fails loudly


def load(**context):
    start = context["data_interval_start"]
    end = context["data_interval_end"]
    # Idempotent for the interval: delete the partition, then insert.
    run_sql(f"DELETE FROM {SCHEMA}.orders WHERE created_at >= '{start}' "
            f"AND created_at < '{end}'")
    run_sql(f"INSERT INTO {SCHEMA}.orders SELECT * FROM staging.orders "
            f"WHERE created_at >= '{start}' AND created_at < '{end}' "
            "ON CONFLICT (order_id) DO NOTHING")


def verdict(**context):
    rows = count_rows(SCHEMA, context["data_interval_start"], context["data_interval_end"])
    if rows == 0:
        raise ValueError("window loaded zero rows; refusing a green run")


with DAG("orders_daily", catchup=False,
         timetable=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
         default_args={"retries": 2}) as dag:
    wait = ExternalTaskSensor(task_id="wait_upstream", external_dag_id="ingest")
    load_task = PythonOperator(task_id="load_orders", python_callable=load)
    check = PythonOperator(task_id="verdict", python_callable=verdict,
                           trigger_rule="all_success")
    wait >> load_task >> check
