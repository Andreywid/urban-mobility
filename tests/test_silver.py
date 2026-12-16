import pandas as pd
import pytest

from src.silver import DROPOFF, PICKUP, clean_pandas


@pytest.mark.parametrize(
    "seconds,miles,value,valid,alert",
    [
        (0, 1, 20, False, False),
        (-1, 1, 20, False, False),
        (0.000001, 1, 20, True, False),
        (60, 0, 1, False, False),
        (60, -1, 1, False, False),
        (60, 1, -1, False, False),
        (60, 1, 0, True, False),
        (21600, 1, 1, True, False),
        (21600.000001, 1, 1, True, True),
        (21601, 1, 1, True, True),
        (21601, 0, 1, False, True),
        (60, None, 22, False, False),
        (60, 1, None, False, False),
        (60, float("nan"), 1, False, False),
    ],
)
def test_limits(seconds, miles, value, valid, alert):
    start = pd.Timestamp("2025-01-31 23:55")
    df = pd.DataFrame(
        {
            PICKUP: [start],
            DROPOFF: [start + pd.Timedelta(seconds=seconds)],
            "trip_distance": [miles],
            "total_amount": pd.Series([value], dtype="Float64"),
        }
    )
    row = clean_pandas(df, "2025-01").iloc[0]
    assert bool(row.is_valid_trip) == valid
    assert bool(row.is_duration_anomaly) == alert
    assert row.trip_duration_minutes == pytest.approx(seconds / 60, abs=1e-10)


@pytest.mark.parametrize("missing", [PICKUP, DROPOFF])
def test_missing_timestamp(missing):
    df = pd.DataFrame(
        {
            PICKUP: [pd.Timestamp("2025-01-01 10:00")],
            DROPOFF: [pd.Timestamp("2025-01-01 10:15")],
            "trip_distance": [1.0],
            "total_amount": [20.0],
        }
    )
    df[missing] = None
    row = clean_pandas(df, "2025-01").iloc[0]
    assert not row.is_valid_trip
    assert not row.is_duration_anomaly
    assert pd.isna(row.trip_duration_minutes)
    assert pd.isna(row.pickup_date) == (missing == PICKUP)


def test_duplicate_and_midnight():
    df = pd.DataFrame(
        {
            PICKUP: pd.Timestamp("2025-01-31 23:55"),
            DROPOFF: pd.Timestamp("2025-02-01 00:10"),
            "trip_distance": 1.0,
            "total_amount": 20,
            "VendorID": 2,
            "payment_type": [1, 1, 4, None, None, 1],
            "tip_amount": [0, 0, 0, 0, 0, 2],
        }
    )
    out = clean_pandas(df, "2025-02")
    assert out.payment_type.dtype == "Int64"
    assert out.payment_type.tolist() == [1, 4, pd.NA, 1]
    assert out.tip_amount.tolist() == [0, 0, 0, 2]
    assert out.vendorid.eq(2).all()
    assert out.is_valid_trip.all()
    assert out.trip_duration_minutes.eq(15).all()
    assert out.pickup_date.astype(str).eq("2025-01-31").all()
    assert out.source_month.astype(str).eq("2025-02-01").all()
