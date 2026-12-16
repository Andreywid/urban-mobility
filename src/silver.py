"""Regras de validade e duração das corridas em pandas e PySpark."""

from datetime import date

import pandas as pd

PICKUP = "tpep_pickup_datetime"
DROPOFF = "tpep_dropoff_datetime"
ALERT_SECONDS = 6 * 60 * 60
INTEGER_FIELDS = (
    "passenger_count",
    "payment_type",
    "ratecodeid",
    "vendorid",
    "pulocationid",
    "dolocationid",
)


def _trip_flags(seconds, distance, amount):
    """As comparações valem para Series do pandas e colunas do Spark."""
    valid = (seconds > 0) & (distance > 0) & (amount >= 0)
    # O alerta de duração é independente da validade da corrida.
    return valid, seconds > ALERT_SECONDS


def clean_pandas(raw: pd.DataFrame, month: str) -> pd.DataFrame:
    # A fonte não tem ID de viagem. Usamos a linha inteira para identificar duplicatas.
    frame = raw.drop_duplicates(ignore_index=True).copy()
    frame.columns = frame.columns.str.lower()
    for col in INTEGER_FIELDS:
        if col in frame:
            frame[col] = frame[col].astype("Int64")
    for col in (PICKUP, DROPOFF):
        frame[col] = pd.to_datetime(frame[col])

    seconds = (frame[DROPOFF] - frame[PICKUP]).dt.total_seconds()
    valid, anomaly = _trip_flags(seconds, frame["trip_distance"], frame["total_amount"])
    frame["source_month"] = date.fromisoformat(month + "-01")
    frame["pickup_date"] = frame[PICKUP].dt.date
    frame["trip_duration_minutes"] = seconds / 60
    frame["is_valid_trip"] = valid.fillna(False)
    frame["is_duration_anomaly"] = anomaly.fillna(False)
    return frame


def clean_spark(raw, month: str):
    from pyspark.sql import functions as F

    frame = raw.toDF(*(name.lower() for name in raw.columns))
    # Normalize NaN antes de deduplicar para reproduzir o comportamento do pandas.
    frame = frame.withColumns(
        {
            name: F.nanvl(name, F.lit(None))
            for name, dtype in frame.dtypes
            if dtype in {"float", "double"}
        }
    ).dropDuplicates()

    seconds = F.timestamp_diff("MICROSECOND", F.col(PICKUP), F.col(DROPOFF)) / 1_000_000
    valid, anomaly = _trip_flags(seconds, F.col("trip_distance"), F.col("total_amount"))
    return frame.withColumns(
        {
            "source_month": F.lit(date.fromisoformat(month + "-01")),
            "pickup_date": F.to_date(PICKUP),
            "trip_duration_minutes": seconds / 60,
            "is_valid_trip": F.coalesce(valid, F.lit(False)),
            "is_duration_anomaly": F.coalesce(anomaly, F.lit(False)),
        }
    )
