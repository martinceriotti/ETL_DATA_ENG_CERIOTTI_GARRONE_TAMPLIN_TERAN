"""Consulta las tablas gold desde fuera de Databricks (service principal o token personal).

Uso (desde la raíz del repo, con `pip install -e ".[client]"` y un .env completo):

    python scripts/query_gold.py                 # las 3 consultas de la consigna
    python scripts/query_gold.py --query 2       # sólo la consulta 2
    python scripts/query_gold.py --sql "SELECT * FROM grupo_3_flights.gold.dim_airline"
    python scripts/query_gold.py --csv-dir out   # además guarda cada resultado en CSV
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

from vuelos.common.config import load_settings
from vuelos.external.sql_client import config_from_env, connect, fetch
from vuelos.gold.queries import QUERIES


def _load_dotenv() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def _print_table(columns: list[str], rows: list[tuple], limit: int) -> None:
    shown = [tuple("" if v is None else str(v) for v in r) for r in rows[:limit]]
    widths = [max([len(c)] + [len(r[i]) for r in shown]) for i, c in enumerate(columns)]
    line = lambda vals: "  ".join(v.ljust(w) for v, w in zip(vals, widths))  # noqa: E731
    print(line(columns))
    print(line(["-" * w for w in widths]))
    for r in shown:
        print(line(r))
    if len(rows) > limit:
        print(f"... ({len(rows) - limit} filas mas; usar --limit o --csv-dir)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Consultas sobre gold desde fuera de Databricks.")
    parser.add_argument("--query", choices=["1", "2", "3", "all"], default="all", help="Consulta de la consigna")
    parser.add_argument("--sql", help="SQL propio en lugar de las consultas de la consigna")
    parser.add_argument("--csv-dir", type=Path, help="Carpeta donde guardar los resultados en CSV")
    parser.add_argument("--limit", type=int, default=30, help="Filas a mostrar por consulta (default 30)")
    args = parser.parse_args(argv)

    # la consola de Windows usa cp1252 por defecto: forzar UTF-8 para tildes y nombres de aerolíneas
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    _load_dotenv()
    cfg = config_from_env(default_catalog=load_settings("dev").catalog)
    gold = f"{cfg.catalog}.gold"

    if args.sql:
        jobs = [("sql", "consulta", args.sql)]
    else:
        numbered = [(str(n), title, build(gold)) for n, (title, build) in enumerate(QUERIES.items(), start=1)]
        jobs = [j for j in numbered if args.query in ("all", j[0])]

    print(f"Conectando a {cfg.server_hostname} ({cfg.auth}, scope {cfg.scopes})...", file=sys.stderr)
    with connect(cfg) as conn:
        for key, title, query in jobs:
            columns, rows = fetch(conn, query)
            print(f"\n=== {title} ({len(rows)} filas)")
            _print_table(columns, rows, args.limit)
            if args.csv_dir:
                args.csv_dir.mkdir(parents=True, exist_ok=True)
                path = args.csv_dir / f"query_{key}.csv"
                with open(path, "w", newline="", encoding="utf-8") as fh:
                    writer = csv.writer(fh)
                    writer.writerow(columns)
                    writer.writerows(rows)
                print(f"-> {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
