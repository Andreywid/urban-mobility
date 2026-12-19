"""Compara tempo e memória de pandas e PySpark na geração da Silver."""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from contextlib import suppress

import psutil

from .config import month_key, raw_path

SAMPLE_INTERVAL_SECONDS = 0.25


def _tree_rss(process: psutil.Process) -> int:
    total = 0
    with suppress(psutil.NoSuchProcess):
        total = process.memory_info().rss
        for child in process.children(recursive=True):
            # Um filho pode terminar entre a listagem e a leitura do RSS.
            with suppress(psutil.NoSuchProcess):
                total += child.memory_info().rss
    return total


def measure(month: str, engine: str) -> dict[str, str | float]:
    command = [
        sys.executable,
        "-m",
        "src.pipeline",
        "--step",
        "transform",
        "--engine",
        engine,
        "--month",
        month,
    ]
    start = time.monotonic()
    peak = 0
    # A transformação também imprime JSON. Reservamos stdout para as medições.
    with psutil.Popen(command, stdout=sys.stderr, start_new_session=True) as process:
        try:
            while process.poll() is None:
                next_sample = time.monotonic() + SAMPLE_INTERVAL_SECONDS
                peak = max(peak, _tree_rss(process))
                with suppress(psutil.TimeoutExpired):
                    process.wait(timeout=max(0, next_sample - time.monotonic()))
            elapsed = time.monotonic() - start
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, command)
        except BaseException:
            # Em caso de erro ou interrupção, encerra também a JVM do Spark.
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            raise
    if not peak:
        raise RuntimeError(f"A transformação com {engine} terminou sem amostra de RSS.")
    return {
        "engine": engine,
        "month": month,
        "seconds": round(elapsed, 2),
        "rss_mib": round(peak / 1024**2, 1),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", type=month_key, default="2025-01")
    month = parser.parse_args().month
    if not raw_path(month).is_file():
        parser.error("Execute o download do mês antes da medição.")
    for engine in ("pandas", "spark"):
        print(json.dumps(measure(month, engine)), flush=True)
