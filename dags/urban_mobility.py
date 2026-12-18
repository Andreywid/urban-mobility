import os
import subprocess
from datetime import UTC, datetime

from airflow.sdk import Param, chain, dag, get_current_context, task

# As tarefas chamam a CLI no Python do pipeline, separado do ambiente do Airflow.
STEPS = ("prepare", "download", "transform", "load", "gold", "report")


@task
def run_step(step: str) -> None:
    params = get_current_context()["params"]
    project = os.getenv("PROJECT_DIR", "/app")
    python = os.getenv("PIPELINE_PYTHON", "/opt/app/bin/python")
    command = [
        python,
        "-u",
        "-m",
        "src.pipeline",
        "--step",
        step,
        "--engine",
        params["engine"],
        "--month",
        *params["months"],
    ]
    subprocess.run(command, cwd=project, check=True)


@dag(
    dag_id="urban_mobility",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    params={
        "months": Param(
            ["2025-01", "2025-02"],
            type="array",
            minItems=1,
            items={
                "type": "string",
                "maxLength": 7,
                "pattern": r"^20[0-9]{2}-(0[1-9]|1[0-2])$",
            },
        ),
        "engine": Param("spark", type="string", enum=["pandas", "spark"]),
    },
)
def urban_mobility():
    tasks = [run_step.override(task_id=step)(step) for step in STEPS]
    chain(*tasks)


urban_mobility()
