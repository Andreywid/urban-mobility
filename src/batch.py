"""Manifesto dos arquivos Parquet de cada lote da Silver."""

import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq

MANIFEST = "_manifest.json"


def _part_info(path: Path) -> dict:
    with path.open("rb") as stream:
        try:
            rows = pq.read_metadata(stream).num_rows
        except (OSError, ValueError) as error:
            raise ValueError(f"Parquet da Silver ilegível: {path}") from error
        stream.seek(0)
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"file": path.name, "rows": rows, "sha256": digest}


def _snapshot(folder: Path, month: str, engine: str) -> tuple[dict, int]:
    parts = [_part_info(path) for path in sorted(folder.glob("*.parquet"))]
    record = {"month": month, "engine": engine, "parts": parts}
    return record, sum(part["rows"] for part in parts)


def seal(folder: Path, month: str, engine: str, raw_rows: int) -> int:
    record, rows = _snapshot(folder, month, engine)
    if not 0 < rows <= raw_rows:
        raise ValueError(f"Contagem inesperada: {rows} de {raw_rows}")
    (folder / MANIFEST).write_text(json.dumps(record, indent=2), encoding="utf-8")
    return rows


def verified_parts(folder: Path, month: str, engine: str) -> tuple[list[Path], int]:
    manifest = folder / MANIFEST
    if not manifest.is_file():
        raise FileNotFoundError(
            f"Silver sem manifesto para {month} ({engine}). Execute a transformação."
        )
    try:
        expected = json.loads(manifest.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(f"Manifesto Silver inválido: {manifest}") from error

    # Compare a pasta inteira para detectar arquivos extras além dos listados no manifesto.
    actual, rows = _snapshot(folder, month, engine)
    if not rows or actual != expected:
        raise ValueError(
            f"Lote Silver incompleto ou alterado: {month} ({engine}). Refaça a transformação."
        )
    return [folder / part["file"] for part in actual["parts"]], rows
