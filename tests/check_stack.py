"""Executa a CLI e a DAG em um banco temporário com dois meses sintéticos."""

import os
import subprocess
import sys
from datetime import date

import psycopg

from src import config
from src.batch import verified_parts

MONTHS = ("2025-01", "2025-02")


def assert_results(engine, months):
    for month in months:
        _, rows = verified_parts(config.silver_path(month, engine), month, engine)
        assert rows == 5

    dates = [date.fromisoformat(month + "-01") for month in months]
    with psycopg.connect() as conn:
        totals = conn.execute("""
            SELECT source_month, count(*),
                   count(*) FILTER (WHERE is_valid_trip),
                   count(*) FILTER (WHERE is_duration_anomaly)
            FROM silver.yellow_taxi_trips
            GROUP BY source_month ORDER BY source_month
        """).fetchall()
        assert totals == [(day, 5, 4, 1) for day in dates]
        daily = conn.execute(
            (config.ROOT / "sql/04_daily_metrics.sql").read_text()
        ).fetchall()
        assert daily == [(day, 4, 30, 15, 4, 2) for day in dates]
        by_type = conn.execute(
            (config.ROOT / "sql/03_trips_by_payment.sql").read_text()
        ).fetchall()
        n = len(months)
        assert by_type == [
            (0, "Sem referência", n),
            (1, "Credit card", 2 * n),
            (2, "Cash", n),
            (4, "Dispute", n),
        ]


def test_stack(disposable_db, trips_for_month, tmp_path, monkeypatch):
    for month in MONTHS:
        path = config.raw_path(month)
        path.parent.mkdir(parents=True, exist_ok=True)
        trips_for_month(month).to_parquet(path, index=False, coerce_timestamps="us")

    subprocess.run([sys.executable, "-m", "src.pipeline"], check=True, cwd=config.ROOT)
    assert_results("pandas", ("2025-01",))

    # Altere uma tarifa para confirmar que a DAG substitui janeiro.
    with psycopg.connect() as conn:
        conn.execute(
            "UPDATE silver.yellow_taxi_trips SET total_amount = 99 WHERE payment_type = 2"
        )

    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow"))
    monkeypatch.setenv(
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", f"sqlite:///{tmp_path / 'airflow.db'}"
    )
    monkeypatch.setenv("AIRFLOW__CORE__DAGS_FOLDER", str(config.ROOT / "dags"))
    monkeypatch.setenv("PROJECT_DIR", str(config.ROOT))
    monkeypatch.setenv("PIPELINE_PYTHON", sys.executable)
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
    airflow = os.getenv("AIRFLOW_BIN", "/opt/af/bin/airflow")
    subprocess.run([airflow, "db", "migrate"], check=True, cwd=config.ROOT)
    subprocess.run(
        [airflow, "dags", "test", "urban_mobility"], check=True, cwd=config.ROOT
    )
    assert_results("spark", MONTHS)
