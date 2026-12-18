"""Processa um ou mais arquivos mensais de corridas do NYC Yellow Taxi."""

import argparse
import json
import os
import subprocess
import time

from .config import ROOT, month_key
from .database import load, prepare
from .download import download
from .report import report
from .transform import transform

STEPS = ("prepare", "download", "transform", "load", "gold", "report")
DEFAULT_MONTH = "2025-01"


def build_gold() -> None:
    project = str(ROOT / "dbt")
    subprocess.run(
        [
            os.getenv("DBT_BIN", "dbt"),
            "build",
            "--project-dir",
            project,
            "--profiles-dir",
            project,
        ],
        cwd=ROOT,
        check=True,
    )


def run_step(step: str, months: list[str], engine: str) -> None:
    match step:
        case "prepare":
            prepare()
        case "download":
            for month in months:
                download(month)
        case "transform":
            for month in months:
                transform(month, engine)
        case "load":
            for month in months:
                load(month, engine)
        case "gold":
            build_gold()
        case "report":
            report()
        case _:
            raise ValueError(f"Etapa desconhecida {step!r}")


def _month_arg(value: str) -> str:
    try:
        return month_key(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m src.pipeline", description=__doc__)
    parser.add_argument(
        "--month",
        nargs="+",
        action="extend",
        type=_month_arg,
        metavar="AAAA-MM",
        help=(
            f"Meses para download, transform e load. O padrão é {DEFAULT_MONTH}. "
            "Gold e relatório abrangem todos os meses carregados."
        ),
    )
    parser.add_argument(
        "--engine",
        choices=("pandas", "spark"),
        default="pandas",
        help="Motor da Silver. O padrão é %(default)s.",
    )
    parser.add_argument(
        "--step",
        choices=("all", *STEPS),
        default="all",
        help="Executa uma etapa ou, por padrão, todas na ordem indicada.",
    )
    args = parser.parse_args()
    # Com extend, uma lista padrão seria somada aos meses informados.
    args.month = args.month or [DEFAULT_MONTH]
    return args


def main() -> None:
    args = _parse_args()
    steps = STEPS if args.step == "all" else (args.step,)
    months = list(dict.fromkeys(args.month))
    for step in steps:
        start = time.monotonic()
        run_step(step, months, args.engine)
        elapsed = round(time.monotonic() - start, 3)
        print(json.dumps({"step": step, "elapsed_s": elapsed}), flush=True)


if __name__ == "__main__":
    main()
