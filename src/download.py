"""Baixa os arquivos mensais da TLC sem alterar o Parquet original."""

import hashlib
import json
import shutil
import sys
import tempfile
import time
from datetime import UTC, datetime
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pyarrow.parquet as pq

from .config import REQUIRED, raw_path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
MAX_ATTEMPTS = 3


def _read_receipt(path: Path) -> dict:
    try:
        record = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    # Renomear o conjunto inteiro preserva o hash, mas troca o mês de origem.
    if (
        not isinstance(record, dict)
        or record.get("file") != path.name
        or not isinstance(record.get("month"), str)
        or raw_path(record["month"]).name != path.name
    ):
        raise ValueError(f"Registro de origem incompatível com {path.name}")
    return record


def inspect(path: Path) -> dict:
    """Verifica a Bronze local sem iniciar um download."""
    with pq.ParquetFile(path) as parquet:
        rows = parquet.metadata.num_rows
        missing = REQUIRED.difference(parquet.schema_arrow.names)
    if not rows:
        raise ValueError("Parquet vazio")
    if missing:
        raise ValueError(f"Campos ausentes no Parquet: {sorted(missing)}")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    checksum = path.with_suffix(".sha256")
    expected = []
    if checksum.exists():
        expected.append(checksum.read_text(encoding="ascii").strip())
    receipt = _read_receipt(path)
    if receipt:
        expected.append(receipt.get("sha256"))
    if any(value != digest for value in expected):
        raise ValueError(f"SHA-256 divergente em {path.name}. Execute --step download.")
    return {"rows": rows, "bytes": path.stat().st_size, "sha256": digest}


def _cached_metadata(path: Path) -> dict | None:
    if not path.is_file():
        return None
    try:
        return inspect(path)
    except (OSError, ValueError) as error:
        print(f"Cache inválido: {error}", file=sys.stderr)
        return None


def _fetch(target: Path) -> dict:
    request = Request(
        f"{BASE_URL}/{target.name}", headers={"User-Agent": "urban-mobility/1.0"}
    )
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            with urlopen(request, timeout=120) as response, target.open("wb") as out:
                shutil.copyfileobj(response, out, length=1024 * 1024)
                size = response.headers.get("Content-Length")
                if size is not None and out.tell() != int(size):
                    raise OSError("Download incompleto")
            return {
                **inspect(target),
                "source_url": request.full_url,
                "downloaded_at": datetime.now(UTC).isoformat(),
            }
        except (OSError, HTTPException, ValueError) as error:
            if attempt == MAX_ATTEMPTS:
                raise
            # 408 e 429 podem se resolver em uma nova tentativa.
            if (
                isinstance(error, HTTPError)
                and 400 <= error.code < 500
                and error.code not in (408, 429)
            ):
                raise
            time.sleep(2 ** (attempt - 1))


def download(month: str) -> Path:
    """Reutiliza o Parquet local se ele passar nas verificações de integridade."""
    path = raw_path(month)
    path.parent.mkdir(parents=True, exist_ok=True)
    checksum = path.with_suffix(".sha256")
    receipt = path.with_suffix(".json")
    meta = _cached_metadata(path)
    record = {"month": month, "file": path.name}
    previous = {}
    if meta is not None:
        # Uma cópia local antiga pode não ter registro da aquisição.
        previous = _read_receipt(path)
        record.update(meta)
        record["source_url"] = previous.get("source_url")
        record["downloaded_at"] = previous.get("downloaded_at")

    if meta is None or record != previous or not checksum.exists():
        with tempfile.TemporaryDirectory(dir=path.parent) as folder:
            partial = Path(folder) / path.name
            if meta is None:
                record.update(_fetch(partial))
            staged_checksum = partial.with_suffix(".sha256")
            staged_receipt = partial.with_suffix(".json")
            staged_checksum.write_text(record["sha256"] + "\n", encoding="ascii")
            staged_receipt.write_text(
                json.dumps(record, indent=2) + "\n", encoding="utf-8"
            )
            if meta is None:
                partial.replace(path)
            staged_checksum.replace(checksum)
            staged_receipt.replace(receipt)

    print(json.dumps({"cache": "hit" if meta is not None else "miss", **record}))
    return path
