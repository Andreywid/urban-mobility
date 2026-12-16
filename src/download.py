"""Baixa os arquivos mensais da TLC sem alterar o Parquet original."""

import hashlib
import json
import shutil
import sys
import tempfile
import time
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pyarrow.parquet as pq

from .config import REQUIRED, raw_path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
MAX_ATTEMPTS = 3


def inspect(path: Path) -> dict:
    with pq.ParquetFile(path) as parquet:
        rows = parquet.metadata.num_rows
        missing = REQUIRED.difference(parquet.schema_arrow.names)
    if not rows:
        raise ValueError("Parquet vazio")
    if missing:
        raise ValueError(f"Campos ausentes no Parquet: {sorted(missing)}")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"rows": rows, "bytes": path.stat().st_size, "sha256": digest}


def _cached_metadata(path: Path, checksum: Path) -> dict | None:
    if not path.is_file():
        return None
    try:
        meta = inspect(path)
        if checksum.exists():
            expected = checksum.read_text(encoding="ascii").strip()
            if expected != meta["sha256"]:
                raise ValueError(f"SHA-256 divergente em {path.name}")
        return meta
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
            return inspect(target)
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
    meta = _cached_metadata(path, checksum)
    hit = meta is not None

    # Uma cópia válida pode ter chegado à Bronze antes de o hash existir.
    if not hit or not checksum.exists():
        with tempfile.TemporaryDirectory(dir=path.parent) as folder:
            partial = Path(folder) / path.name
            staged_checksum = Path(folder) / checksum.name
            if not hit:
                meta = _fetch(partial)
            staged_checksum.write_text(meta["sha256"] + "\n", encoding="ascii")
            # O temporário fica no mesmo volume para permitir a troca atômica do Parquet.
            if not hit:
                partial.replace(path)
            staged_checksum.replace(checksum)

    print(json.dumps({"month": month, "cache": "hit" if hit else "miss", **meta}))
    return path
