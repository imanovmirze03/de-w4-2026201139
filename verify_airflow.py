from pathlib import Path
from airflow.models import DagRun, TaskInstance
from airflow.utils.session import create_session
from src.common import DAYS

dag = "week4_2026201139"
lines = []
with create_session() as session:
    for day in DAYS:
        runs = session.query(DagRun).filter_by(dag_id=dag, state="success").all()
        match = [r for r in runs if r.execution_date.date().isoformat() == day]
        if len(match) != 1:
            raise RuntimeError(f"Missing successful run {day}")
        run = match[0]
        tasks = session.query(TaskInstance).filter_by(dag_id=dag, run_id=run.run_id).all()
        if {t.task_id for t in tasks if t.state == "success"} != {"extract","transform","load"}:
            raise RuntimeError(f"Missing task {day}")
        lines.append(f"{dag} {day} {run.run_id} success | extract transform load")
print("\n".join(lines))
Path("logs/airflow_runs.txt").write_text("\n".join(lines)+"\n")
