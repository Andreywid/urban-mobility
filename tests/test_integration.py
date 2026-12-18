import os
from collections import Counter
from decimal import Decimal

import pandas as pd
import psycopg
import pytest

from src import config
from src.batch import seal
from src.database import load, prepare
from src.pipeline import build_gold
from src.report import report
from src.transform import transform

MONTH = "2025-01"
pytestmark = pytest.mark.skipif(
    os.getenv("TEST_DATABASE") != "1",
    reason="Use TEST_DATABASE=1 para criar uma base temporária de testes",
)


def silver_rows():
    # A ordem física pode mudar na recarga. A multiplicidade importa.
    with psycopg.connect() as conn:
        return Counter(conn.execute("SELECT * FROM silver.yellow_taxi_trips"))


def write_batch(frame):
    raw = config.raw_path(MONTH)
    raw.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(raw, index=False)
    transform(MONTH, "pandas")


@pytest.fixture
def loaded_month(disposable_db, trips_for_month):
    prepare()
    trips = trips_for_month(MONTH)
    # No segundo dia, nenhuma corrida é elegível para receita.
    extra = trips.loc[trips.payment_type == 4].copy()
    extra[["tpep_pickup_datetime", "tpep_dropoff_datetime"]] += pd.Timedelta(days=1)
    frame = pd.concat([trips, extra], ignore_index=True)
    write_batch(frame)
    load(MONTH, "pandas")
    original = silver_rows()
    assert original.total() == 6
    return frame, original


def test_payment_reference(disposable_db):
    prepare()
    with psycopg.connect() as conn:
        payments = conn.execute("""
            SELECT payment_type, payment_description, is_valid_payment
            FROM silver.ref_payment_type ORDER BY payment_type
        """).fetchall()
    assert payments == [
        (1, "Credit card", True),
        (2, "Cash", True),
        (3, "No charge", False),
        (4, "Dispute", False),
        (5, "Unknown", False),
        (6, "Voided trip", False),
    ]


def test_reload_and_gold(loaded_month, capsys):
    frame, original = loaded_month
    load(MONTH, "pandas")
    assert silver_rows() == original

    # No terceiro dia, uma corrida elegível com valor zero entra no divisor.
    free = frame.loc[frame.payment_type == 2].copy()
    free[["tpep_pickup_datetime", "tpep_dropoff_datetime"]] += pd.Timedelta(days=2)
    free["total_amount"] = 0.0
    frame.loc[frame.trip_distance == 0, "total_amount"] = -1.0
    write_batch(pd.concat([frame, free], ignore_index=True))
    load(MONTH, "pandas")
    build_gold()
    with psycopg.connect() as conn:
        metrics = conn.execute("""
            SELECT total_trips, total_revenue, avg_ticket,
                   avg_distance_miles, paid_trips
            FROM gold.vw_daily_taxi_metrics ORDER BY pickup_date
        """).fetchall()
        assert metrics == [
            (4, Decimal("30.00"), Decimal("15.00"), 4.0, 2),
            (1, 0, None, 3.0, 0),
            (1, 0, 0, 4.0, 1),
        ]
    report(inspect=True)
    lines = capsys.readouterr().out.splitlines()
    assert "2025-01-01 | distância não positiva + valor negativo | 1" in lines
    # No período, o ticket é 30 / 3, e a média dos tickets diários seria 7,50.
    assert "3 | 2025-01-01 | 2025-01-03 | 6 | 3 | 30.00 | 10.00" in lines


@pytest.mark.parametrize(
    "field",
    ["is_valid_trip", "is_duration_anomaly", "pickup_date", "trip_duration_minutes"],
)
def test_inconsistent_fields_preserve_previous_load(loaded_month, field):
    _, original = loaded_month
    folder = config.silver_path(MONTH, "pandas")
    path = folder / "trips.parquet"
    trips = pd.read_parquet(path)
    if field == "is_valid_trip":
        # A troca mantém a quantidade de válidas, mas altera a receita.
        mask = trips.total_amount.isin([18, 50])
        trips.loc[mask, field] = ~trips.loc[mask, field]
    elif field == "is_duration_anomaly":
        trips.loc[0, field] = True
    else:
        trips.loc[0, field] = None
    trips.to_parquet(path, index=False)
    seal(folder, MONTH, "pandas", raw_rows=len(trips))

    with pytest.raises(ValueError, match="campos derivados"):
        load(MONTH, "pandas")
    assert silver_rows() == original


def test_missing_column_preserves_previous_load(loaded_month):
    frame, original = loaded_month
    # A transformação gera um manifesto válido mesmo sem essa coluna da Bronze.
    write_batch(frame.drop(columns="Airport_fee"))
    with pytest.raises(ValueError, match="Colunas ausentes.*airport_fee"):
        load(MONTH, "pandas")
    assert silver_rows() == original


def test_load_and_rollback(loaded_month):
    frame, original = loaded_month
    with psycopg.connect() as conn:
        # A falha ocorre depois do DELETE e da inserção do novo lote.
        conn.execute("""
            CREATE FUNCTION reject_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'simulated_failure';
            END $$
        """)
        conn.execute("""
            CREATE TRIGGER reject_batch AFTER INSERT ON silver.yellow_taxi_trips
            FOR EACH STATEMENT EXECUTE FUNCTION reject_insert()
        """)

    write_batch(frame.assign(total_amount=frame.total_amount + 1))
    with pytest.raises(psycopg.errors.RaiseException, match="simulated_failure"):
        load(MONTH, "pandas")
    assert silver_rows() == original
