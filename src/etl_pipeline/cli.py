
"""
cli.py
------
Tiny CLI so a reviewer can run individual steps or the full flow.
"""
from __future__ import annotations
import argparse
from rich import print as rprint

from . import generate_data
from .validation import validate_raw
from .transform import run_transform
from .load import load_to_duckdb
from .flow import etl_flow


def main():
    parser = argparse.ArgumentParser(description="ETL Portfolio Pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("generate", help="Generate synthetic raw data")
    sub.add_parser("validate", help="Run Pandera validations on raw data")
    sub.add_parser("transform", help="Transform raw → curated Parquet")
    sub.add_parser("load", help="Load curated data into DuckDB")
    sub.add_parser("run", help="Validate + transform + load")
    sub.add_parser("flow", help="Run full Prefect flow (generate → validate → transform → load)")

    args = parser.parse_args()

    if args.cmd == "generate":
        rprint("[bold green]Generating synthetic data…[/]")
        # import runs the writer in generate_data module
        from . import generate_data  # noqa: F401
        rprint("Done.")
    elif args.cmd == "validate":
        rprint("[bold green]Validating raw data…[/]")
        validate_raw()
        rprint("Done.")
    elif args.cmd == "transform":
        rprint("[bold green]Transforming to curated Parquet…[/]")
        run_transform()
        rprint("Done.")
    elif args.cmd == "load":
        rprint("[bold green]Loading into DuckDB…[/]")
        load_to_duckdb()
        rprint("Done.")
    elif args.cmd == "run":
        rprint("[bold green]Validate → Transform → Load…[/]")
        validate_raw()
        run_transform()
        load_to_duckdb()
        rprint("Done.")
    elif args.cmd == "flow":
        rprint("[bold green]Running Prefect flow…[/]")
        etl_flow()
        rprint("Done.")

if __name__ == "__main__":
    main()
