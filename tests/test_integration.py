import os
from collections import Counter
from decimal import Decimal

import pandas as pd
import psycopg
import pytest

from src import config
from src.database import load, prepare
from src.pipeline import build_gold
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


def test_reload_and_gold(loaded_month):
    _, original = loaded_month
    load(MONTH, "pandas")
    assert silver_rows() == original
    build_gold()
    with psycopg.connect() as conn:
        metrics = conn.execute("""
            SELECT total_trips, total_revenue, avg_ticket, avg_distance_miles
            FROM gold.vw_daily_taxi_metrics ORDER BY pickup_date
        """).fetchall()
        assert metrics == [
            (4, Decimal("30.00"), Decimal("15.00"), 4.0),
            (1, 0, None, 3.0),
        ]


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
