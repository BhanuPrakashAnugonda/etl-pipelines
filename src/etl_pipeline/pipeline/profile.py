"""
profile.py
----------
Profile raw CSV tables using **Polars** lazy scans to inspect row counts,
unique IDs, duplicate counts, date ranges, and null counts before validation/transform.
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

from ..config import settings
from ..ops.audit import get_logger, log_event, new_run_id
from ..types import Col


def _optional_stat(
    schema: pl.Schema,
    col_name: str,
    expr: pl.Expr,
    alias: str,
) -> pl.Expr:
    """Apply `expr` when `col_name` exists in `schema`, otherwise emit null."""
    if col_name in schema:
        return expr.alias(alias)
    return pl.lit(None).alias(alias)


def _fmt_int(value: object) -> str:
    """Format an integer with thousands separators, or 'N/A' when None."""
    return f"{value:,}" if isinstance(value, int) else "N/A"


def _profile_single_table(path: Path) -> dict[str, object]:
    """Compute summary statistics for a single CSV file lazily."""
    size_mb = round(path.stat().st_size / (1024 * 1024), 2)
    lf = pl.scan_csv(
        path,
        infer_schema_length=1000,
        ignore_errors=True,
        try_parse_dates=False,
    )
    schema = lf.collect_schema()
    stat_specs: list[tuple[str, pl.Expr, str]] = [
        (Col.TWEET_ID, pl.col(Col.TWEET_ID).n_unique(), "unique_tweet_ids"),
        (Col.AUTHOR_ID, pl.col(Col.AUTHOR_ID).n_unique(), "unique_authors"),
        (Col.DATE, pl.col(Col.DATE).min(), "min_date"),
        (Col.DATE, pl.col(Col.DATE).max(), "max_date"),
        (Col.TWEET_TEXT, pl.col(Col.TWEET_TEXT).null_count(), "null_tweet_text"),
    ]
    exprs = [pl.len().alias("rows")] + [
        _optional_stat(schema, col_name, expr, alias)
        for col_name, expr, alias in stat_specs
    ]
    row = lf.select(exprs).collect().to_dicts()[0]

    rows = int(row["rows"])
    unique_tweets = row["unique_tweet_ids"]
    duplicate_rows = (
        rows - int(unique_tweets) if isinstance(unique_tweets, int) else None
    )

    return {
        "table": path.name,
        "size_mb": size_mb,
        "columns": len(schema),
        "rows": rows,
        "unique_tweet_ids": unique_tweets,
        "duplicate_rows": duplicate_rows,
        "unique_authors": row["unique_authors"],
        "min_date": row["min_date"],
        "max_date": row["max_date"],
        "null_tweet_text": row["null_tweet_text"],
    }


def profile_tables(
    tables: list[str] | None = None,
    save_report: bool = True,
    raw_dir: Path | None = None,
    proc_dir: Path | None = None,
    log_path: Path | None = None,
) -> pl.DataFrame:
    """Profile configured CSV tables under `raw_dir` (defaults to `settings.data_raw`)."""
    src_dir = raw_dir or settings.data_raw
    out_dir = proc_dir or settings.data_processed
    target_tables = tables if tables is not None else settings.pharma_tables
    run_id = new_run_id()
    logger = get_logger(log_path)
    records: list[dict[str, object]] = []

    for name in target_tables:
        path = src_dir / name
        if not path.exists():
            print(f"[MISSING] {path}")
            log_event(logger, run_id, "profile", "missing_file", table=name, path=str(path))
            continue

        record = _profile_single_table(path)
        records.append(record)
        log_event(logger, run_id, "profile", "table_profiled", **record)
        print(
            f"{name} ({record['size_mb']:.1f} MB) | cols={record['columns']} | "
            f"rows={_fmt_int(record['rows'])} | "
            f"unique_tweets={_fmt_int(record['unique_tweet_ids'])} | "
            f"dups={_fmt_int(record['duplicate_rows'])} | "
            f"unique_authors={_fmt_int(record['unique_authors'])} | "
            f"date=[{record['min_date']} .. {record['max_date']}] | "
            f"null_text={record['null_tweet_text']}"
        )

    report_df = pl.DataFrame(records)
    if save_report and report_df.height > 0:
        out_dir.mkdir(parents=True, exist_ok=True)
        report_df.write_csv(out_dir / "profile_report.csv")

    return report_df
