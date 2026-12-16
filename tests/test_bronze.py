import hashlib
import json
from http.client import IncompleteRead
from io import BytesIO
from unittest.mock import Mock
from urllib.error import HTTPError

import pandas as pd
import pytest

from src import config
from src import download as bronze


@pytest.mark.parametrize("value", ["2025-00", "2025-13", "2025-1", "../2025-01"])
def test_month(value):
    with pytest.raises(ValueError):
        config.month_key(value)


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA", tmp_path)
    monkeypatch.setattr(bronze.time, "sleep", lambda seconds: None)
    request = Mock()
    monkeypatch.setattr(bronze, "urlopen", request)
    return request


def parquet(value=1):
    return pd.DataFrame({col: [value] for col in config.REQUIRED}).to_parquet(
        index=False
    )


def response(data, size=None):
    stream = BytesIO(data)
    stream.headers = {"Content-Length": str(len(data) if size is None else size)}
    return stream


def test_download_cache_and_repair(client, capsys):
    raw = parquet()
    client.side_effect = [response(raw), response(raw)]
    path = bronze.download("2025-01")
    assert path.name == "yellow_tripdata_2025-01.parquet"
    assert client.call_args.args[0].full_url == f"{bronze.BASE_URL}/{path.name}"
    assert path.read_bytes() == raw
    assert bronze.download("2025-01") == path
    assert client.call_count == 1
    path.write_bytes(b"interrupted")
    assert bronze.download("2025-01").read_bytes() == raw
    assert client.call_count == 2
    assert set(path.parent.iterdir()) == {path, path.with_suffix(".sha256")}
    captured = capsys.readouterr()
    assert "Cache inválido" in captured.err
    logs = [json.loads(line) for line in captured.out.splitlines()]
    assert [log["cache"] for log in logs] == ["miss", "hit", "miss"]


def test_cache_per_month(client):
    january, february = parquet(value=1), parquet(value=2)
    client.side_effect = [response(january), response(february)]
    jan_path = bronze.download("2025-01")
    feb_path = bronze.download("2025-02")
    assert bronze.download("2025-01") == jan_path
    assert jan_path.read_bytes() == january
    assert feb_path.read_bytes() == february
    assert client.call_count == 2


def test_existing_parquet_without_checksum(client):
    raw = parquet()
    path = config.raw_path("2025-02")
    path.parent.mkdir()
    path.write_bytes(raw)
    assert bronze.download("2025-02") == path
    assert (
        path.with_suffix(".sha256").read_text().strip()
        == hashlib.sha256(raw).hexdigest()
    )
    client.assert_not_called()


def test_changed_parquet_with_valid_schema(client):
    original = parquet()
    client.side_effect = [response(original), response(original)]
    path = bronze.download("2025-01")
    path.write_bytes(parquet(value=2))
    assert bronze.download("2025-01").read_bytes() == original
    assert client.call_count == 2


def test_retry_interrupted_and_short_responses(client):
    raw = parquet()
    client.side_effect = [
        IncompleteRead(b""),
        response(raw, len(raw) + 1),
        response(raw),
    ]
    assert bronze.download("2025-01").read_bytes() == raw
    assert client.call_count == 3


@pytest.mark.parametrize(
    ("frame", "message"),
    [
        (pd.DataFrame(columns=sorted(config.REQUIRED)), "vazio"),
        (pd.DataFrame({"payment_type": [1]}), "trip_distance"),
    ],
)
def test_invalid_download_keeps_previous_files(client, frame, message):
    path = config.raw_path("2025-01")
    path.parent.mkdir()
    previous = parquet()
    path.write_bytes(previous)
    checksum = path.with_suffix(".sha256")
    checksum.write_text("hash antigo")
    client.side_effect = lambda *args, **kwargs: response(frame.to_parquet(index=False))
    with pytest.raises(ValueError, match=message):
        bronze.download("2025-01")
    assert path.read_bytes() == previous
    assert checksum.read_text() == "hash antigo"
    assert set(path.parent.iterdir()) == {path, checksum}


def test_no_partial_on_failure(client, tmp_path):
    client.side_effect = OSError("rede")
    with pytest.raises(OSError, match="rede"):
        bronze.download("2025-01")
    assert client.call_count == 3
    assert not list((tmp_path / "bronze").iterdir())


def test_no_retry_for_missing_month(client):
    client.side_effect = HTTPError(bronze.BASE_URL, 404, "Not found", {}, None)
    with pytest.raises(HTTPError):
        bronze.download("2025-01")
    client.assert_called_once()
