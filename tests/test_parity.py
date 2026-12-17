"""Compara os indicadores diários nos Parquets da Silver de pandas e PySpark."""

import os

import pandas as pd
import pytest

from src.batch import verified_parts
from src.config import silver_path


def daily_metrics(month: str, engine: str) -> pd.DataFrame:
    files, rows = verified_parts(silver_path(month, engine), month, engine)
    cols = [
        "pickup_date",
        "payment_type",
        "total_amount",
        "trip_distance",
        "is_valid_trip",
        "is_duration_anomaly",
    ]
    frame = pd.read_parquet(files, columns=cols)
    assert len(frame) == rows
    # A agregação abaixo ignoraria flags nulas e esconderia diferenças entre os motores.
    assert frame["is_valid_trip"].notna().all()
    assert frame["is_duration_anomaly"].notna().all()
    valid = frame["is_valid_trip"]
    paid = valid & frame["payment_type"].isin([1, 2])
    frame["paid_cents"] = (
        (frame["total_amount"].where(paid) * 100).round().astype("Int64")
    )
    frame["valid_distance"] = frame["trip_distance"].where(valid)
    return frame.groupby("pickup_date", dropna=False).agg(
        rows=("is_valid_trip", "size"),
        valid=("is_valid_trip", "sum"),
        alerts=("is_duration_anomaly", "sum"),
        paid=("paid_cents", "count"),
        cents=("paid_cents", "sum"),
        avg_distance=("valid_distance", "mean"),
    )


@pytest.mark.skipif(
    not os.getenv("COMPARE_MONTH"),
    reason="Defina COMPARE_MONTH para comparar os dois Parquets da Silver",
)
def test_parity():
    month = os.environ["COMPARE_MONTH"]
    pandas = daily_metrics(month, "pandas")
    spark = daily_metrics(month, "spark")
    exact = ["rows", "valid", "alerts", "paid", "cents"]
    pd.testing.assert_frame_equal(pandas[exact], spark[exact], check_exact=True)
    # A ordem das somas em ponto flutuante pode alterar as últimas casas da média.
    pd.testing.assert_series_equal(
        pandas["avg_distance"], spark["avg_distance"], rtol=0, atol=1e-6
    )
