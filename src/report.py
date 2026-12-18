"""Exibe os relatórios do pipeline ou as consultas de inspeção."""

import psycopg

from .config import ROOT

REPORT_FILES = ("03_trips_by_payment.sql", "04_daily_metrics.sql")
INSPECTION_FILES = ("05_inspect.sql",)


def _format_value(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, float):
        return f"{value:.4f}"
    return str(value)


def _print_result(cursor: psycopg.Cursor) -> None:
    print(" | ".join(column.name for column in cursor.description))
    for row in cursor:
        print(" | ".join(_format_value(value) for value in row))
    print()


def report(*, inspect: bool = False) -> None:
    files = INSPECTION_FILES if inspect else REPORT_FILES
    # A mesma transação evita misturar versões dos dados durante uma recarga.
    with psycopg.connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for filename in files:
            query = (ROOT / "sql" / filename).read_text(encoding="utf-8")
            cursor = db.execute(query)
            while True:
                _print_result(cursor)
                if not cursor.nextset():
                    break


if __name__ == "__main__":
    report(inspect=True)
