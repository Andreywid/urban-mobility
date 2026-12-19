from uuid import uuid4

import pandas as pd
import psycopg
import pytest
from psycopg import sql

from src import config


@pytest.fixture
def disposable_db(monkeypatch, tmp_path):
    name = "test_taxi_" + uuid4().hex
    database = sql.Identifier(name)
    with psycopg.connect(autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(database))
        try:
            monkeypatch.setenv("PGDATABASE", name)
            # Confirme a conexão temporária antes de preparar as tabelas.
            with psycopg.connect() as conn:
                assert conn.execute("SELECT current_database()").fetchone() == (name,)

            monkeypatch.setattr(config, "DATA", tmp_path)
            monkeypatch.setenv("DATA_DIR", str(tmp_path))
            monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
            monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "logs"))
            yield
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(database))


@pytest.fixture
def trips_for_month():
    def build(month):
        start = pd.Timestamp(month + "-01 10:00")
        return pd.DataFrame(
            {
                "payment_type": [1, 2, 4, 0, 1, 1],
                "total_amount": [18.0, 12.0, 9.0, 30.0, 50.0, 18.0],
                "trip_distance": [2.0, 4.0, 3.0, 7.0, 0.0, 2.0],
                "tpep_pickup_datetime": [start] * 6,
                "tpep_dropoff_datetime": [
                    start + pd.Timedelta(minutes=i) for i in (20, 30, 361, 25, 15, 20)
                ],
                "VendorID": 1,
                "passenger_count": 1,
                "RatecodeID": 1,
                "store_and_fwd_flag": "N",
                "PULocationID": 10,
                "DOLocationID": 20,
                "fare_amount": 5.0,
                "extra": 0.0,
                "mta_tax": 0.0,
                "tip_amount": 0.0,
                "tolls_amount": 0.0,
                "improvement_surcharge": 0.0,
                "congestion_surcharge": 0.0,
                "Airport_fee": 0.0,
                "cbd_congestion_fee": 0.0,
            }
        )

    return build
