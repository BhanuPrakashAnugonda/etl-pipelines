"""
reports.py
----------
Generate curated Pharma social-listening analytics reports from DuckDB
(`share_of_voice`, `monthly_trends`, `top_kols`, and `top_keywords`) into
`data/processed/reports/`.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import polars as pl

from ..config import settings
from ..sql import load_sql

REPORT_QUERIES = {
    "share_of_voice": "analytics/share_of_voice.sql",
    "monthly_trends": "analytics/monthly_trends.sql",
    "top_kols": "analytics/top_kols.sql",
    "top_keywords": "analytics/top_keywords.sql",
}


def generate_reports(
    out_dir: Path | None = None,
    duckdb_path: Path | None = None,
) -> dict[str, pl.DataFrame]:
    """Run Pharma analytics queries against DuckDB and save CSV reports."""
    reports_dir = out_dir or (settings.data_processed / "reports")
    reports_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(duckdb_path or settings.duckdb_path), read_only=True)
    try:
        results: dict[str, pl.DataFrame] = {}
        for name, sql_path in REPORT_QUERIES.items():
            df = pl.from_arrow(con.sql(load_sql(sql_path)).to_arrow_table())
            df.write_csv(reports_dir / f"{name}.csv")
            results[name] = df
            print(f"Saved {name}.csv ({df.height} rows)")

        return results
    finally:
        con.close()
