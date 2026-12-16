"""Caminhos e campos de entrada comuns às etapas do pipeline."""

import os
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.getenv("DATA_DIR", ROOT / "data")).resolve()
REQUIRED = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "total_amount",
    "payment_type",
}


def month_key(value: str) -> str:
    if not re.fullmatch(r"20[0-9]{2}-(0[1-9]|1[0-2])", value):
        raise ValueError(f"Mês inválido {value!r}. Use AAAA-MM.")
    return value


def raw_path(month: str) -> Path:
    return DATA / "bronze" / f"yellow_tripdata_{month_key(month)}.parquet"


def silver_path(month: str, engine: str) -> Path:
    if engine not in {"pandas", "spark"}:
        raise ValueError(f"Motor inválido {engine!r}. Use pandas ou spark.")
    return DATA / "silver" / engine / month_key(month)
