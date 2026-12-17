"""Transforma o Parquet da Bronze e publica o lote mensal da Silver."""

import json
import shutil
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from .batch import seal
from .config import raw_path, silver_path
from .silver import clean_pandas, clean_spark


def spark_session():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("urban-mobility")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "16")
        # UTC evita que o fuso da máquina altere a data de embarque.
        .config("spark.sql.session.timeZone", "UTC")
        # O formato de saída preserva a precisão usada no alerta de seis horas.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.driver.memory", "1500m")
        .getOrCreate()
    )


def _write_spark(source: Path, destination: Path, month: str) -> None:
    spark = spark_session()
    try:
        frame = clean_spark(spark.read.parquet(str(source)), month)
        frame.write.mode("overwrite").parquet(str(destination))
    finally:
        spark.stop()


def _write_pandas(source: Path, destination: Path, month: str) -> None:
    destination.mkdir()
    frame = clean_pandas(pd.read_parquet(source), month)
    frame.to_parquet(destination / "trips.parquet", index=False)


def _finish_swap(final: Path, previous: Path) -> None:
    if not previous.exists():
        return
    if final.exists():
        shutil.rmtree(previous)
    else:
        previous.rename(final)


def _publish(stage: Path, final: Path, previous: Path) -> None:
    if final.exists():
        final.rename(previous)
    try:
        stage.rename(final)
    finally:
        _finish_swap(final, previous)


def transform(month: str, engine: str) -> Path:
    source = raw_path(month)
    final = silver_path(month, engine)
    # Recupere a pasta anterior se o processo parou entre as renomeações.
    previous = final.with_name(f".{final.name}.previous")
    _finish_swap(final, previous)

    total = pq.read_metadata(source).num_rows
    write = _write_spark if engine == "spark" else _write_pandas

    final.parent.mkdir(parents=True, exist_ok=True)
    # Crie o temporário ao lado do destino para renomear dentro do mesmo volume.
    with tempfile.TemporaryDirectory(dir=final.parent, prefix=f".{month}-") as temp:
        stage = Path(temp) / "batch"
        write(source, stage, month)
        count = seal(stage, month, engine, total)
        _publish(stage, final, previous)

    summary = {
        "month": month,
        "engine": engine,
        "raw": total,
        "duplicates": total - count,
        "silver": count,
    }
    print(json.dumps(summary))
    return final
