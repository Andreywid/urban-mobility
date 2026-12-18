"""Recalcula os indicadores a partir da Bronze, sem usar as funções da Silver."""

import os
from decimal import ROUND_HALF_UP, Decimal

import pandas as pd
import psycopg
import pytest

from src.config import REQUIRED, month_key, raw_path


def to_cents(amounts: pd.Series) -> pd.Series:
    # O numeric(16,2) arredonda meio centavo para longe de zero.
    cents = {
        value: int(
            (Decimal(str(value)) * 100).to_integral_value(rounding=ROUND_HALF_UP)
        )
        for value in amounts.unique()
    }
    return amounts.map(cents).astype("int64")


def original_totals(month):
    frame = pd.read_parquet(raw_path(month))
    frame.columns = frame.columns.str.lower()
    # Deduplicar depois da seleção faria viagens diferentes parecerem iguais.
    frame = frame.loc[~frame.duplicated(), sorted(REQUIRED)]
    start = frame["tpep_pickup_datetime"]
    elapsed = frame["tpep_dropoff_datetime"] - start
    valid = (
        (elapsed > pd.Timedelta(0))
        & (frame.trip_distance > 0)
        & (frame.total_amount >= 0)
    )
    payments = frame.groupby("payment_type", dropna=False).size()
    counts = (
        len(frame),
        int(valid.sum()),
        int((elapsed > pd.Timedelta(hours=6)).sum()),
    )
    frame = frame.loc[valid]
    eligible = frame.payment_type.isin([1, 2])
    daily = (
        pd.DataFrame(
            {
                "day": frame.tpep_pickup_datetime.dt.normalize(),
                "trips": 1,
                "paid": eligible.astype(int),
                "cents": to_cents(frame.total_amount.where(eligible, 0)),
                "miles": frame.trip_distance,
            }
        )
        .groupby("day")
        .sum()
    )
    return counts, payments, daily


def assert_daily_metrics(batches, gold):
    # Um dia de embarque pode receber corridas de dois arquivos.
    totals = pd.concat(batches).groupby(level=0).sum()
    assert list(totals.index.date) == [row[0] for row in gold]
    for raw, (day, trips, revenue, ticket, distance, paid) in zip(
        totals.itertuples(), gold, strict=True
    ):
        amount = Decimal(int(raw.cents)) / 100
        average = (
            (amount / int(raw.paid)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if raw.paid
            else None
        )
        assert (trips, paid) == (int(raw.trips), int(raw.paid)), day
        assert (revenue, ticket) == (amount, average), day
        assert distance == pytest.approx(raw.miles / raw.trips, abs=1e-6, rel=0), day


def test_bronze_to_gold():
    with psycopg.connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        files = db.execute("""
            SELECT source_month, count(*), count(*) FILTER (WHERE is_valid_trip),
                   count(*) FILTER (WHERE is_duration_anomaly)
            FROM silver.yellow_taxi_trips GROUP BY 1 ORDER BY 1
        """).fetchall()
        assert files, "Carregue ao menos um mês antes da conferência."
        # A comparação diária, sozinha, só enxerga os lotes presentes no banco.
        if requested := os.getenv("EXPECTED_MONTHS"):
            expected_months = {
                month_key(value.strip()) for value in requested.split(",")
            }
            loaded_months = {origin.strftime("%Y-%m") for origin, *_ in files}
            assert loaded_months == expected_months, (
                "Meses da Silver diferentes dos esperados"
            )

        payments = db.execute("""
            SELECT source_month, payment_type, count(*) FROM silver.yellow_taxi_trips
            GROUP BY 1, 2 ORDER BY 1, 2
        """).fetchall()
        gold = db.execute("""
            SELECT pickup_date, total_trips, total_revenue, avg_ticket,
                   avg_distance_miles, paid_trips
            FROM gold.vw_daily_taxi_metrics ORDER BY pickup_date
        """).fetchall()

    batches = []
    for origin, rows, valid, alerts in files:
        counts, types, daily = original_totals(origin.strftime("%Y-%m"))
        assert counts == (rows, valid, alerts), origin
        expected = {None if pd.isna(k) else int(k): int(v) for k, v in types.items()}
        assert expected == {k: n for source, k, n in payments if source == origin}, (
            origin
        )
        batches.append(daily)

    assert_daily_metrics(batches, gold)
