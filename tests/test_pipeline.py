import sys
from unittest.mock import Mock, call

import pytest

from src import pipeline


@pytest.mark.parametrize(
    "args, expected",
    [
        ([], ["2025-01"]),
        (["--month", "2025-02", "2025-03"], ["2025-02", "2025-03"]),
        (
            ["--month", "2025-03", "2025-02", "--month", "2025-01", "2025-02"],
            ["2025-03", "2025-02", "2025-01"],
        ),
    ],
)
def test_download_months(monkeypatch, args, expected):
    download = Mock()
    monkeypatch.setattr(pipeline, "download", download)
    monkeypatch.setattr(sys, "argv", ["pipeline", "--step", "download", *args])
    pipeline.main()
    assert download.call_args_list == [call(month) for month in expected]
