"""
profile.py
----------
Profile raw CSV tables using **Polars** lazy scans to inspect row counts,
unique IDs, date ranges, null counts, and schema drift before validation/transform.
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

from .config import settings


def profile_tables(tables: list[str] | None = None, save_report: bool = True) -> pl.DataFrame:
    """Profile configured CSV tables under `settings.data_raw`."""
    raw_dir: Path = settings.data_raw
    target_tables = tables if tables is not None else settings.pharma_tables
    records: list[dict[str, object]] = []

    for name in target_tables:
        path = raw_dir / name
        if not path.exists():
            print(f"[MISSING] {path}")
            continue

        size_mb = round(path.stat().st_size / (1024 * 1024), 2)
        lf = pl.scan_csv(
            path,
            infer_schema_length=1000,
            ignore_errors=True,
            try_parse_dates=False,
        )
        schema = lf.collect_schema()
        stats = lf.select(
            pl.len().alias("rows"),
            pl.col("tweet_id").n_unique().alias("unique_tweet_ids")
            if "tweet_id" in schema
            else pl.lit(None).alias("unique_tweet_ids"),
            pl.col("author_id").n_unique().alias("unique_authors")
            if "author_id" in schema
            else pl.lit(None).alias("unique_authors"),
            pl.col("date").min().alias("min_date")
            if "date" in schema
            else pl.lit(None).alias("min_date"),
            pl.col("date").max().alias("max_date")
            if "date" in schema
            else pl.lit(None).alias("max_date"),
            pl.col("tweet_text").null_count().alias("null_tweet_text")
            if "tweet_text" in schema
            else pl.lit(None).alias("null_tweet_text"),
        ).collect()

        row = stats.to_dicts()[0]
        record = {
            "table": name,
            "size_mb": size_mb,
            "columns": len(schema),
            "rows": row["rows"],
            "unique_tweet_ids": row["unique_tweet_ids"],
            "unique_authors": row["unique_authors"],
            "min_date": row["min_date"],
            "max_date": row["max_date"],
            "null_tweet_text": row["null_tweet_text"],
        }
        records.append(record)
        print(
            f"{name} ({size_mb:.1f} MB) | cols={len(schema)} | "
            f"rows={row['rows']:,} | unique_tweets={row['unique_tweet_ids']:,} | "
            f"unique_authors={row['unique_authors']:,} | "
            f"date=[{row['min_date']} .. {row['max_date']}] | "
            f"null_text={row['null_tweet_text']}"
        )

    report_df = pl.DataFrame(records)
    if save_report and report_df.height > 0:
        settings.data_processed.mkdir(parents=True, exist_ok=True)
        report_df.write_csv(settings.data_processed / "profile_report.csv")

    return report_df
