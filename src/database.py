import json
from datetime import date
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql
from pyarrow import csv

from .batch import verified_parts
from .config import ROOT, silver_path


def prepare() -> None:
    with psycopg.connect() as conn:
        for filename in ["01_schema.sql", "02_payments.sql"]:
            conn.execute((ROOT / "sql" / filename).read_text(encoding="utf-8"))
        payments = conn.execute("SELECT count(*) FROM silver.ref_payment_type")
        if payments.fetchone()[0] != 6:
            raise ValueError("Referência de pagamentos divergente")


def _copy_part(stream: psycopg.Copy, path: Path, fields: list[str]) -> int:
    options = csv.WriteOptions(include_header=False)
    copied = 0
    with pq.ParquetFile(path) as parquet:
        # O PyArrow omite silenciosamente colunas que faltam no Parquet.
        missing = sorted(set(fields) - set(parquet.schema_arrow.names))
        if missing:
            raise ValueError(f"Colunas ausentes em {path}: {', '.join(missing)}")
        for batch in parquet.iter_batches(batch_size=50_000, columns=fields):
            out = pa.BufferOutputStream()
            csv.write_csv(batch, out, write_options=options)
            stream.write(out.getvalue().to_pybytes())
            copied += batch.num_rows
    return copied


def _stage_batch(cursor: psycopg.Cursor, files: list[Path]) -> int:
    cursor.execute("""
        CREATE TEMP TABLE incoming
        (LIKE silver.yellow_taxi_trips INCLUDING CONSTRAINTS)
        ON COMMIT DROP
    """)
    # O COPY segue a ordem da tabela, que pode diferir da ordem no Parquet.
    cursor.execute("SELECT * FROM incoming LIMIT 0")
    fields = [column.name for column in cursor.description]
    columns = sql.SQL(",").join(map(sql.Identifier, fields))
    query = sql.SQL("COPY incoming ({}) FROM STDIN WITH (FORMAT CSV)").format(columns)
    with cursor.copy(query) as stream:
        return sum(_copy_part(stream, path, fields) for path in files)


def _validate_batch(
    cursor: psycopg.Cursor, origin: date, copied: int, expected: int
) -> tuple[int, int, int]:
    cursor.execute(
        """
        SELECT count(*),
               count(*) FILTER (WHERE is_valid_trip),
               count(*) FILTER (WHERE is_duration_anomaly),
               bool_and(source_month = %s),
               count(*) FILTER (
                   WHERE pickup_date IS DISTINCT FROM tpep_pickup_datetime::date
                      OR is_valid_trip IS DISTINCT FROM COALESCE(
                          tpep_dropoff_datetime > tpep_pickup_datetime
                          AND trip_distance > 0 AND total_amount >= 0, false
                      )
                      OR is_duration_anomaly IS DISTINCT FROM COALESCE(
                          elapsed > interval '6 hours', false
                      )
                      OR (trip_duration_minutes IS NULL) <> (elapsed IS NULL)
                      OR abs(
                          trip_duration_minutes - date_part('epoch', elapsed) / 60
                      ) > 1e-8
               )
        FROM (
            SELECT *, tpep_dropoff_datetime - tpep_pickup_datetime AS elapsed
            FROM incoming
        ) AS trips
        """,
        (origin,),
    )
    rows, valid, alerts, same_month, inconsistent = cursor.fetchone()
    counts_match = rows == copied == expected
    if rows == 0 or not same_month or not counts_match:
        raise ValueError("Lote incompleto ou mês de origem inconsistente")
    if inconsistent:
        raise ValueError(
            f"Total de corridas com campos derivados inconsistentes: {inconsistent}"
        )
    return rows, valid, alerts


def _replace_month(cursor: psycopg.Cursor, origin: date, rows: int) -> None:
    # A chave AAAAMM serializa as recargas do mesmo lote.
    lock_key = origin.year * 100 + origin.month
    cursor.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key,))
    cursor.execute(
        "DELETE FROM silver.yellow_taxi_trips WHERE source_month=%s", (origin,)
    )
    cursor.execute("INSERT INTO silver.yellow_taxi_trips SELECT * FROM incoming")
    if cursor.rowcount != rows:
        raise ValueError("Quantidade inserida incorreta")


def load(month: str, engine: str) -> None:
    """Substitui o lote de um mês em uma única transação."""
    files, expected = verified_parts(silver_path(month, engine), month, engine)
    origin = date.fromisoformat(month + "-01")
    with psycopg.connect() as conn, conn.cursor() as cursor:
        copied = _stage_batch(cursor, files)
        rows, valid, alerts = _validate_batch(cursor, origin, copied, expected)
        _replace_month(cursor, origin, rows)
    print(
        json.dumps(
            {
                "month": month,
                "engine": engine,
                "loaded": rows,
                "valid": valid,
                "invalid": rows - valid,
                "alerts": alerts,
            }
        )
    )
