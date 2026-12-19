"""Compara os campos originais por linha, independentemente da ordem de gravação."""

import tempfile

import numpy as np
import pandas as pd
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql
from pyarrow import csv

from src.config import raw_path

ORIGINAL_FIELDS = {
    "vendorid",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "ratecodeid",
    "store_and_fwd_flag",
    "pulocationid",
    "dolocationid",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
}


def row_hashes(batches):
    signatures = []
    for batch in batches:
        frame = batch.to_pandas()
        frame.columns = frame.columns.str.lower()
        for name in frame:
            if name.startswith("tpep_"):
                frame[name] = frame[name].astype("datetime64[us]")
            elif name == "store_and_fwd_flag":
                frame[name] = frame[name].astype("string")
            else:
                # O sinal de zero muda o hash, embora -0.0 e 0.0 sejam iguais.
                frame[name] = (
                    frame[name].astype("float64").fillna(np.nan).replace(-0.0, 0.0)
                )
        signatures.append(pd.util.hash_pandas_object(frame, index=False).to_numpy())
    return np.concatenate(signatures) if signatures else np.empty(0, dtype=np.uint64)


def database_hashes(cursor, month, fields):
    columns = sql.SQL(", ").join(map(sql.Identifier, fields))
    query = sql.SQL("""
        COPY (SELECT {} FROM silver.yellow_taxi_trips WHERE source_month = %s)
        TO STDOUT WITH (FORMAT CSV, HEADER)
    """).format(columns)
    types = dict.fromkeys(fields, pa.float64())
    types.update(
        tpep_pickup_datetime=pa.timestamp("us"),
        tpep_dropoff_datetime=pa.timestamp("us"),
        store_and_fwd_flag=pa.string(),
    )
    with tempfile.TemporaryFile() as temp:
        with cursor.copy(query, (month,)) as copy:
            for block in copy:
                temp.write(block)
        temp.seek(0)
        batches = csv.open_csv(
            temp,
            read_options=csv.ReadOptions(block_size=16 * 1024**2),
            convert_options=csv.ConvertOptions(
                # No COPY, só o campo vazio sem aspas representa NULL.
                column_types=types,
                null_values=[""],
                strings_can_be_null=True,
                quoted_strings_can_be_null=False,
            ),
        )
        return row_hashes(batches)


def test_original_fields():
    with psycopg.connect() as db, db.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        months = cursor.execute(
            "SELECT DISTINCT source_month FROM silver.yellow_taxi_trips ORDER BY 1"
        ).fetchall()
        assert months, "Carregue os dados antes de comparar os campos."
        for (month,) in months:
            with pq.ParquetFile(raw_path(month.strftime("%Y-%m"))) as parquet:
                fields = [name.lower() for name in parquet.schema_arrow.names]
                assert (
                    len(fields) == len(ORIGINAL_FIELDS)
                    and set(fields) == ORIGINAL_FIELDS
                ), month
                # Duplicatas podem atravessar blocos. Só a Bronze é deduplicada.
                expected = np.unique(
                    row_hashes(parquet.iter_batches(batch_size=150_000))
                )
            actual = database_hashes(cursor, month, fields)
            actual.sort()
            np.testing.assert_array_equal(actual, expected, err_msg=str(month))
            print(
                f"{month:%Y-%m} | {len(fields)} campos | {len(actual)} viagens conferidas"
            )
