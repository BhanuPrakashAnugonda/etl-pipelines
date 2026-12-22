"""
cli.py
------
Tiny CLI so a reviewer can run individual steps or the full flow.
"""
from __future__ import annotations

import argparse


def main():
    parser = argparse.ArgumentParser(description="ETL Portfolio Pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("profile", help="Profile raw CSV tables with Polars")

    for name, help_text in [
        ("validate", "Run Pandera validations on raw data"),
        ("transform", "Transform raw → curated Parquet (incremental by default)"),
        ("load", "Load curated data into DuckDB (incremental MERGE by default)"),
        ("run", "Validate + transform + load (incremental by default)"),
    ]:
        p = sub.add_parser(name, help=help_text)
        p.add_argument(
            "--full-refresh",
            action="store_true",
            help="Ignore watermarks and reprocess all rows from scratch",
        )

    sub.add_parser("report", help="Generate Pharma analytics reports from DuckDB")
    sub.add_parser("flow", help="Run full Prefect flow (validate → transform → load)")

    args = parser.parse_args()
    full_refresh = getattr(args, "full_refresh", False)

    if args.cmd == "profile":
        from .pipeline.profile import profile_tables

        print("Profiling raw tables…")
        profile_tables()
        print("Done.")
    elif args.cmd == "validate":
        from .pipeline.validation import validate_raw

        print("Validating raw data…")
        validate_raw(full_refresh=full_refresh)
        print("Done.")
    elif args.cmd == "transform":
        from .pipeline.transform import run_transform

        print("Transforming to curated Parquet…")
        run_transform(full_refresh=full_refresh)
        print("Done.")
    elif args.cmd == "load":
        from .pipeline.load import load_to_duckdb

        print("Loading into DuckDB…")
        load_to_duckdb(full_refresh=full_refresh)
        print("Done.")
    elif args.cmd == "run":
        from .ops.audit import new_run_id
        from .pipeline.load import load_to_duckdb
        from .pipeline.transform import run_transform
        from .pipeline.validation import validate_raw

        run_id = new_run_id()
        print(f"Validate → Transform → Load (run_id={run_id})…")
        validate_raw(full_refresh=full_refresh)
        run_transform(full_refresh=full_refresh, run_id=run_id)
        load_to_duckdb(full_refresh=full_refresh, run_id=run_id)
        print("Done.")
    elif args.cmd == "report":
        from .analytics.reports import generate_reports

        print("Generating Pharma analytics reports…")
        generate_reports()
        print("Done.")
    elif args.cmd == "flow":
        from .ops.flow import etl_flow

        print("Running Prefect flow…")
        etl_flow()
        print("Done.")


if __name__ == "__main__":
    main()
