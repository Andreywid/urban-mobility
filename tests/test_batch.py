from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from src import config, database, download
from src.batch import MANIFEST, seal, verified_parts
from src.transform import transform

MONTH = "2025-01"


@pytest.fixture
def batch(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATA", tmp_path)
    folder = config.silver_path(MONTH, "spark")
    folder.mkdir(parents=True)
    for number in (1, 2):
        pd.DataFrame({"trip_distance": [number]}).to_parquet(
            folder / f"part-{number}.parquet", index=False
        )
    assert seal(folder, MONTH, "spark", raw_rows=2) == 2
    return folder


def test_intact_batch(batch):
    files, count = verified_parts(batch, MONTH, "spark")
    assert count == 2
    assert [file.name for file in files] == ["part-1.parquet", "part-2.parquet"]


@pytest.mark.parametrize("rows", [0, 2])
def test_invalid_row_count_leaves_no_manifest(tmp_path, rows):
    pd.DataFrame({"trip_distance": range(rows)}).to_parquet(
        tmp_path / "part.parquet", index=False
    )
    with pytest.raises(ValueError, match="Contagem"):
        seal(tmp_path, MONTH, "pandas", raw_rows=1)
    assert not (tmp_path / MANIFEST).exists()


def assert_load_blocked(error=ValueError):
    with patch.object(database.psycopg, "connect") as connect:
        with pytest.raises(error, match="Silver"):
            database.load(MONTH, "spark")
        connect.assert_not_called()


@pytest.mark.parametrize("month, engine", [("2025-02", "spark"), (MONTH, "pandas")])
def test_wrong_batch_identity(batch, month, engine):
    seal(batch, month, engine, raw_rows=2)
    assert_load_blocked()


def test_missing_manifest(batch):
    (batch / MANIFEST).unlink()
    assert_load_blocked(FileNotFoundError)


def test_invalid_manifest(batch):
    (batch / MANIFEST).write_text("{", encoding="utf-8")
    assert_load_blocked()


def test_missing_part(batch):
    (batch / "part-1.parquet").unlink()
    assert_load_blocked()


def test_extra_part(batch):
    (batch / "extra.parquet").write_bytes((batch / "part-1.parquet").read_bytes())
    assert_load_blocked()


def test_corrupt_part(batch):
    (batch / "part-1.parquet").write_bytes(b"truncated")
    assert_load_blocked()


def test_changed_part_with_same_row_count(batch):
    part = batch / "part-1.parquet"
    pd.DataFrame({"trip_distance": [123]}).to_parquet(part, index=False)
    assert_load_blocked()


@pytest.mark.parametrize("engine", ["pandas", "spark"])
def test_transform_rejects_changed_bronze(
    tmp_path, monkeypatch, trips_for_month, engine
):
    monkeypatch.setattr(config, "DATA", tmp_path)
    path = config.raw_path(MONTH)
    path.parent.mkdir()
    trips = trips_for_month(MONTH)
    trips.to_parquet(path, index=False)
    download.download(MONTH)
    final = config.silver_path(MONTH, engine)
    final.mkdir(parents=True)
    (final / MANIFEST).write_text("lote anterior")

    trips.assign(total_amount=99.0).to_parquet(path, index=False)
    with patch(f"src.transform._write_{engine}") as write:
        with pytest.raises(ValueError, match="SHA-256.*--step download"):
            transform(MONTH, engine)
        write.assert_not_called()
    assert (final / MANIFEST).read_text() == "lote anterior"


@pytest.mark.parametrize("restore_fails", [False, True])
def test_publish_failure_preserves_previous_batch(tmp_path, monkeypatch, restore_fails):
    monkeypatch.setattr(config, "DATA", tmp_path)
    source = config.raw_path(MONTH)
    source.parent.mkdir(parents=True)
    trips = pd.DataFrame(
        {
            "tpep_pickup_datetime": [pd.Timestamp("2025-01-01 10:00")],
            "tpep_dropoff_datetime": [pd.Timestamp("2025-01-01 10:15")],
            "trip_distance": [1.0],
            "total_amount": [10.0],
            "payment_type": [1],
        }
    )
    trips.to_parquet(source, index=False)
    final = transform(MONTH, "pandas")
    previous = final.with_name(f".{final.name}.previous")
    updated = trips.assign(trip_distance=2.0)
    updated.to_parquet(source, index=False)
    rename = Path.rename

    def fail_publish(path, target):
        if target == final and (path != previous or restore_fails):
            raise OSError("falha simulada")
        return rename(path, target)

    with monkeypatch.context() as patch_publish:
        patch_publish.setattr(Path, "rename", fail_publish)
        with pytest.raises(OSError, match="falha simulada"):
            transform(MONTH, "pandas")

    if restore_fails:
        # A próxima tentativa deve restaurar o lote mesmo sem a Bronze.
        assert not final.exists()
        source.unlink()
        with pytest.raises(FileNotFoundError):
            transform(MONTH, "pandas")
        updated.to_parquet(source, index=False)

    files, _ = verified_parts(final, MONTH, "pandas")
    assert pd.read_parquet(files)["trip_distance"].tolist() == [1.0]
    assert not previous.exists()

    transform(MONTH, "pandas")
    files, _ = verified_parts(final, MONTH, "pandas")
    assert pd.read_parquet(files)["trip_distance"].tolist() == [2.0]
    assert not previous.exists()
