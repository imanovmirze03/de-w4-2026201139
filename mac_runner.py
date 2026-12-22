"""Use a new interpreter instead of forking the Airflow task worker on macOS."""
import threading
from airflow.task.task_runner.standard_task_runner import StandardTaskRunner


class MacTaskRunner(StandardTaskRunner):
    def start(self):
        self.process = self._start_by_exec()
        if self.process:
            threading.Thread(target=self._read_task_utilization, daemon=True).start()
