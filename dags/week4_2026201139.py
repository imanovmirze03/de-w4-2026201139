import sys
import subprocess
from datetime import timedelta
from pathlib import Path
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.extract import extract

from src.load import load


def run_step(step, day):
    print(f"week4_2026201139 | {step} | ds={day}")
    if step == "transform":
        # Import Arrow in a fresh interpreter, outside the forked Airflow worker.
        subprocess.run([sys.executable, "-m", "src.transform", day],
                       cwd=Path(__file__).resolve().parents[1], check=True, timeout=90)
        return
    return {"extract": extract, "load": load}[step](day)


with DAG(
    dag_id="week4_2026201139",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 7, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
) as dag:
    def task(step):
        return PythonOperator(task_id=step, python_callable=run_step,
                              op_kwargs={"step":step, "day":"{{ ds }}"})
    task("extract") >> task("transform") >> task("load")
