"""Example: every task can end green while dw.orders stays empty or doubles.
Synthetic illustration only — not a runnable production DAG."""
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

SCHEMA = Variable.get("target_schema", default_var="dev")  # AF-GREEN-005


def load(**context):
    start = context["data_interval_start"]
    end = context["data_interval_end"]
    sql = f"INSERT INTO {SCHEMA}.orders SELECT * FROM staging.orders " \
          f"WHERE created_at >= '{start}' AND created_at < '{end}'"
    try:
        run_sql(sql)
    except Exception:
        pass  # AF-GREEN-006


with DAG("orders_daily", schedule="@daily", catchup=False,  # AF-GREEN-001
         default_args={"retries": 2}) as dag:  # AF-GREEN-004 (plain INSERT)
    wait = ExternalTaskSensor(task_id="wait_upstream", external_dag_id="ingest",
                              soft_fail=True)  # AF-GREEN-002
    load_task = PythonOperator(task_id="load_orders", python_callable=load)
    report = PythonOperator(task_id="report", python_callable=lambda: print(0),
                            trigger_rule="none_failed")  # AF-GREEN-003
    cleanup = PythonOperator(task_id="cleanup", python_callable=lambda: None,
                             trigger_rule="all_done")  # AF-GREEN-003
    wait >> load_task >> report >> cleanup
