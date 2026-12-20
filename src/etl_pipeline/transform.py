"""
transform.py
------------
Transform raw Pharma social-listening CSVs with **Polars** into curated,
partitioned Parquet tables with incremental watermarking and DLQ/quarantine.
"""
from __future__ import annotations

import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from .audit import get_logger, log_event, new_run_id
from .config import settings
from .watermark import is_unchanged, load_watermarks

OPTIONAL_STR_COLS = [
    "name",
    "username",
    "bio",
    "location",
    "hashtag",
    "mentions",
    "clean_tweet",
    "image_text",
    "tweet_type",
    "tweet_pull_query_keyword",
]

METRIC_COLS = [
    "likes_count",
    "retweet_count",
    "reply_count",
    "quote_count",
    "views_count",
    "followers_count",
    "following_count",
]

FACT_COLS = [
    "tweet_id",
    "author_id",
    "author_key",
    "created_at",
    "tweet_date",
    "year",
    "month",
    "tweet_type",
    "tweet_pull_query_keyword",
    "tweet_text",
    "clean_tweet",
    "hashtag",
    "mentions",
    "image_text",
    "likes_count",
    "retweet_count",
    "reply_count",
    "quote_count",
    "views_count",
    "total_engagement",
]

AUTHOR_COLS = [
    "author_key",
    "author_id",
    "canonical_username",
    "username",
    "name",
    "bio",
    "verified",
    "location",
    "followers_count",
    "following_count",
]

QUARANTINE_COLS = [
    "dataset",
    "tweet_id",
    "author_id",
    "raw_date",
    "tweet_text",
    "quarantine_reason",
    "quarantined_at",
]


def _split_valid_and_quarantine(
    path: Path, min_created_at: datetime | None = None
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Read a raw CSV lazily, route invalid rows to quarantine, and normalize valid rows."""
    dataset = path.stem
    lf = pl.scan_csv(
        path,
        infer_schema_length=1000,
        ignore_errors=True,
        try_parse_dates=False,
    )
    schema = lf.collect_schema()

    missing_exprs = [
        pl.lit(None).cast(pl.Utf8).alias(col)
        for col in OPTIONAL_STR_COLS
        if col not in schema
    ]
    if missing_exprs:
        lf = lf.with_columns(missing_exprs)

    raw_metric_exprs = [
        (
            pl.col(col).cast(pl.Int64, strict=False).alias(f"_raw_{col}")
            if col in schema
            else pl.lit(0).cast(pl.Int64).alias(f"_raw_{col}")
        )
        for col in METRIC_COLS
    ]

    metric_exprs = [
        pl.col(f"_raw_{col}").fill_null(0).alias(col)
        for col in METRIC_COLS
    ]

    verified_expr = (
        pl.col("verified")
        .cast(pl.Utf8)
        .str.to_lowercase()
        .is_in(["true", "1", "yes"])
        .fill_null(False)
        .alias("verified")
        if "verified" in schema
        else pl.lit(False).alias("verified")
    )

    staged = lf.with_columns(
        [
            pl.lit(dataset).alias("dataset"),
            pl.col("tweet_id").cast(pl.Utf8),
            pl.col("author_id").cast(pl.Utf8),
            pl.col("date").cast(pl.Utf8).alias("raw_date"),
            pl.col("date")
            .cast(pl.Utf8)
            .str.slice(0, 19)
            .str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%S", strict=False)
            .alias("created_at"),
            verified_expr,
            *raw_metric_exprs,
        ]
    )

    if min_created_at is not None:
        staged = staged.filter(
            pl.col("created_at").is_null() | (pl.col("created_at") > pl.lit(min_created_at))
        )

    neg_checks = [
        (pl.col(f"_raw_{c}") < 0).fill_null(False)
        for c in ["likes_count", "retweet_count", "reply_count", "quote_count", "views_count", "followers_count"]
    ]
    any_negative = neg_checks[0]
    for cond in neg_checks[1:]:
        any_negative = any_negative | cond

    staged = staged.with_columns(
        pl.when(pl.col("tweet_id").is_null() | (pl.col("tweet_id").str.strip_chars() == ""))
        .then(pl.lit("missing_tweet_id"))
        .when(pl.col("author_id").is_null() | (pl.col("author_id").str.strip_chars() == ""))
        .then(pl.lit("missing_author_id"))
        .when(pl.col("tweet_text").is_null() | (pl.col("tweet_text").str.strip_chars() == ""))
        .then(pl.lit("missing_tweet_text"))
        .when(pl.col("created_at").is_null())
        .then(pl.lit("invalid_date"))
        .when(any_negative)
        .then(pl.lit("negative_metric"))
        .otherwise(pl.lit(None).cast(pl.Utf8))
        .alias("quarantine_reason")
    ).collect()

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    quarantine_df = (
        staged.filter(pl.col("quarantine_reason").is_not_null())
        .with_columns(pl.lit(now_utc).alias("quarantined_at"))
        .select(QUARANTINE_COLS)
    )

    valid_df = (
        staged.filter(pl.col("quarantine_reason").is_null())
        .with_columns(metric_exprs)
        .with_columns(
            [
                pl.when(
                    pl.col("username").is_not_null()
                    & (pl.col("username").str.strip_chars() != "")
                )
                .then(pl.col("username").str.strip_chars().str.to_lowercase())
                .otherwise(pl.col("author_id").str.strip_chars())
                .alias("canonical_username"),
                pl.col("created_at").dt.date().alias("tweet_date"),
                pl.col("created_at").dt.year().alias("year"),
                pl.col("created_at").dt.month().alias("month"),
                (
                    pl.col("likes_count")
                    + pl.col("retweet_count")
                    + pl.col("reply_count")
                    + pl.col("quote_count")
                ).alias("total_engagement"),
            ]
        )
        .with_columns(
            pl.col("canonical_username").hash(seed=42).cast(pl.Utf8).alias("author_key")
        )
        .unique(subset=["dataset", "tweet_id"], keep="first")
        .select(["dataset", *FACT_COLS, *[c for c in AUTHOR_COLS if c not in ("author_id", "author_key")]])
    )

    return valid_df, quarantine_df


def _write_quarantine_batch(
    q_df: pl.DataFrame,
    dataset: str,
    staging_dir: Path,
    quarantine_dir: Path,
    full_refresh: bool,
) -> None:
    """Persist quarantined rows to staging and dataset-level DLQ Parquet."""
    q_df.write_parquet(staging_dir / f"{dataset}_quarantine.parquet")
    q_out = quarantine_dir / f"{dataset}_quarantine.parquet"
    if not full_refresh and q_out.exists():
        existing_q = pl.read_parquet(q_out)
        pl.concat([existing_q, q_df], how="vertical_relaxed").write_parquet(q_out)
    else:
        q_df.write_parquet(q_out)


def _collect_full_refresh_rollups(
    dataset: str,
    fact_df: pl.DataFrame,
    df: pl.DataFrame,
    dataset_rows: list[dict[str, object]],
    author_frames: list[pl.DataFrame],
    agg_frames: list[pl.DataFrame],
) -> None:
    summary = fact_df.select(
        pl.len().alias("row_count"),
        pl.col("author_key").n_unique().alias("unique_authors"),
        pl.col("tweet_date").min().alias("min_date"),
        pl.col("tweet_date").max().alias("max_date"),
    ).to_dicts()[0]
    dataset_rows.append({"dataset": dataset, **summary})
    author_frames.append(df.select(AUTHOR_COLS).unique(subset=["author_key"], keep="last"))
    agg_frames.append(
        fact_df.with_columns(pl.lit(dataset).alias("dataset"))
        .group_by(["dataset", "tweet_date"])
        .agg(
            [
                pl.len().alias("tweet_count"),
                pl.col("author_key").n_unique().alias("unique_authors"),
                pl.col("likes_count").sum().alias("total_likes"),
                pl.col("retweet_count").sum().alias("total_retweets"),
                pl.col("reply_count").sum().alias("total_replies"),
                pl.col("quote_count").sum().alias("total_quotes"),
                pl.col("views_count").sum().alias("total_views"),
                pl.col("total_engagement").mean().round(2).alias("avg_engagement"),
            ]
        )
    )


def _write_fact_partition(
    df: pl.DataFrame, dataset: str, out_root: Path, full_refresh: bool
) -> pl.DataFrame:
    """Write or merge dataset partition under `fact_tweets/dataset=<name>/part.parquet`."""
    part_dir = out_root / f"fact_tweets/dataset={dataset}"
    part_dir.mkdir(parents=True, exist_ok=True)
    part_file = part_dir / "part.parquet"
    fact_df = df.select(FACT_COLS)
    if not full_refresh and part_file.exists():
        existing = pl.read_parquet(part_file)
        fact_df = pl.concat([existing, fact_df], how="vertical_relaxed").unique(
            subset=["tweet_id"], keep="last"
        )
    fact_df.write_parquet(part_file)
    return fact_df


def _finalize_outputs(
    staging_dir: Path,
    out_root: Path,
    manifest_rows: list[dict[str, object]],
    audit_rows: list[dict[str, object]],
    dataset_rows: list[dict[str, object]],
    author_frames: list[pl.DataFrame],
    agg_frames: list[pl.DataFrame],
    full_refresh: bool,
) -> None:
    if manifest_rows:
        pl.DataFrame(manifest_rows).write_parquet(staging_dir / "manifest.parquet")
    if audit_rows:
        pl.DataFrame(audit_rows).write_parquet(staging_dir / "audit.parquet")
    if full_refresh and dataset_rows:
        pl.DataFrame(dataset_rows).write_parquet(out_root / "dim_dataset.parquet")
        pl.concat(author_frames, how="vertical_relaxed").unique(
            subset=["author_key"], keep="last"
        ).write_parquet(out_root / "dim_author.parquet")
        pl.concat(agg_frames, how="vertical_relaxed").sort(
            ["dataset", "tweet_date"]
        ).write_parquet(out_root / "agg_daily_kpis.parquet")


def run_transform(
    tables: list[str] | None = None,
    raw_dir: Path | None = None,
    proc_dir: Path | None = None,
    duckdb_path: Path | None = None,
    full_refresh: bool = False,
    run_id: str | None = None,
    log_path: Path | None = None,
) -> list[str]:
    """Transform configured CSVs incrementally (or full-refresh) into Parquet, deltas, and quarantine."""
    active_run_id = run_id or new_run_id()
    logger = get_logger(log_path)
    src_dir = raw_dir or settings.data_raw
    out_root = proc_dir or settings.data_processed
    out_root.mkdir(parents=True, exist_ok=True)

    staging_dir = out_root / "staging"
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)

    quarantine_dir = out_root / "quarantine"
    quarantine_dir.mkdir(parents=True, exist_ok=True)

    target_tables = tables if tables is not None else settings.pharma_tables
    watermarks = {} if full_refresh else load_watermarks(src_dir, target_tables, duckdb_path)

    manifest_rows: list[dict[str, object]] = []
    audit_rows: list[dict[str, object]] = []
    dataset_rows: list[dict[str, object]] = []
    author_frames: list[pl.DataFrame] = []
    agg_frames: list[pl.DataFrame] = []
    updated_datasets: list[str] = []

    for name in target_tables:
        path = src_dir / name
        if not path.exists():
            raise FileNotFoundError(f"Missing raw CSV: {path}")

        dataset = path.stem
        wm = watermarks.get(dataset)
        t0 = time.perf_counter()
        started_at = datetime.now(timezone.utc).replace(tzinfo=None)

        if not full_refresh and is_unchanged(path, wm):
            finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
            duration_ms = int((time.perf_counter() - t0) * 1000)
            print(f"[SKIP transform] {name} (unchanged)")
            log_event(logger, active_run_id, "transform", "skipped_unchanged", dataset=dataset, source_file=str(path))
            audit_rows.append(
                {
                    "run_id": active_run_id,
                    "stage": "transform",
                    "dataset": dataset,
                    "source_file": str(path),
                    "status": "SKIPPED",
                    "rows_read": 0,
                    "rows_valid": 0,
                    "rows_quarantined": 0,
                    "started_at": started_at,
                    "finished_at": finished_at,
                    "duration_ms": duration_ms,
                    "error_message": None,
                }
            )
            continue

        min_ts = None if (full_refresh or wm is None) else wm.last_created_at
        df, q_df = _split_valid_and_quarantine(path, min_created_at=min_ts)
        finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
        duration_ms = int((time.perf_counter() - t0) * 1000)
        st = path.stat()
        max_ts = df["created_at"].max() if df.height > 0 else (wm.last_created_at if wm else None)

        if q_df.height > 0:
            print(f"[QUARANTINE] {name}: {q_df.height:,} bad rows routed to DLQ")
            log_event(
                logger,
                active_run_id,
                "transform",
                "quarantined_rows",
                dataset=dataset,
                quarantined=q_df.height,
            )
            _write_quarantine_batch(q_df, dataset, staging_dir, quarantine_dir, full_refresh)

        manifest_rows.append(
            {
                "run_id": active_run_id,
                "dataset": dataset,
                "file_name": name,
                "source_file": str(path),
                "file_size_bytes": st.st_size,
                "file_mtime_ns": st.st_mtime_ns,
                "delta_rows": df.height,
                "quarantine_rows": q_df.height,
                "max_created_at": max_ts,
            }
        )
        audit_rows.append(
            {
                "run_id": active_run_id,
                "stage": "transform",
                "dataset": dataset,
                "source_file": str(path),
                "status": "SUCCESS",
                "rows_read": df.height + q_df.height,
                "rows_valid": df.height,
                "rows_quarantined": q_df.height,
                "started_at": started_at,
                "finished_at": finished_at,
                "duration_ms": duration_ms,
                "error_message": None,
            }
        )
        log_event(
            logger,
            active_run_id,
            "transform",
            "dataset_processed",
            dataset=dataset,
            source_file=str(path),
            rows_valid=df.height,
            rows_quarantined=q_df.height,
            duration_ms=duration_ms,
        )

        if df.height == 0:
            print(f"[NO NEW ROWS] {name}")
            continue

        updated_datasets.append(dataset)
        print(f"[DELTA] {name}: {df.height:,} new/updated rows")

        df.write_parquet(staging_dir / f"{dataset}_delta.parquet")

        fact_df = _write_fact_partition(df, dataset, out_root, full_refresh)

        if full_refresh:
            _collect_full_refresh_rollups(
                dataset, fact_df, df, dataset_rows, author_frames, agg_frames
            )

    _finalize_outputs(
        staging_dir,
        out_root,
        manifest_rows,
        audit_rows,
        dataset_rows,
        author_frames,
        agg_frames,
        full_refresh,
    )

    return updated_datasets
