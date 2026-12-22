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

from ..config import settings
from ..ops.audit import get_logger, log_event, new_run_id
from ..ops.watermark import is_unchanged, load_watermarks
from ..types import Col, Table

OPTIONAL_STR_COLS = [
    Col.NAME,
    Col.USERNAME,
    Col.BIO,
    Col.LOCATION,
    Col.HASHTAG,
    Col.MENTIONS,
    Col.CLEAN_TWEET,
    Col.IMAGE_TEXT,
    Col.TWEET_TYPE,
    Col.TWEET_PULL_QUERY_KEYWORD,
]

METRIC_COLS = [
    Col.LIKES_COUNT,
    Col.RETWEET_COUNT,
    Col.REPLY_COUNT,
    Col.QUOTE_COUNT,
    Col.VIEWS_COUNT,
    Col.FOLLOWERS_COUNT,
    Col.FOLLOWING_COUNT,
]

FACT_COLS = [
    Col.TWEET_ID,
    Col.AUTHOR_ID,
    Col.AUTHOR_KEY,
    Col.CREATED_AT,
    Col.TWEET_DATE,
    Col.YEAR,
    Col.MONTH,
    Col.TWEET_TYPE,
    Col.TWEET_PULL_QUERY_KEYWORD,
    Col.TWEET_TEXT,
    Col.CLEAN_TWEET,
    Col.HASHTAG,
    Col.MENTIONS,
    Col.IMAGE_TEXT,
    Col.LIKES_COUNT,
    Col.RETWEET_COUNT,
    Col.REPLY_COUNT,
    Col.QUOTE_COUNT,
    Col.VIEWS_COUNT,
    Col.TOTAL_ENGAGEMENT,
]

AUTHOR_COLS = [
    Col.AUTHOR_KEY,
    Col.AUTHOR_ID,
    Col.CANONICAL_USERNAME,
    Col.USERNAME,
    Col.NAME,
    Col.BIO,
    Col.VERIFIED,
    Col.LOCATION,
    Col.FOLLOWERS_COUNT,
    Col.FOLLOWING_COUNT,
]

QUARANTINE_COLS = [
    Col.DATASET,
    Col.TWEET_ID,
    Col.AUTHOR_ID,
    Col.RAW_DATE,
    Col.TWEET_TEXT,
    Col.QUARANTINE_REASON,
    Col.QUARANTINED_AT,
]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _build_audit_row(
    run_id: str,
    dataset: str,
    source_file: Path,
    status: str,
    rows_valid: int,
    rows_quarantined: int,
    started_at: datetime,
    finished_at: datetime,
    duration_ms: int,
) -> dict[str, object]:
    return {
        "run_id": run_id,
        "stage": "transform",
        "dataset": dataset,
        "source_file": str(source_file),
        "status": status,
        "rows_read": rows_valid + rows_quarantined,
        "rows_valid": rows_valid,
        "rows_quarantined": rows_quarantined,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_ms": duration_ms,
        "error_message": None,
    }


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
        pl.col(Col.VERIFIED)
        .cast(pl.Utf8)
        .str.to_lowercase()
        .is_in(["true", "1", "yes"])
        .fill_null(False)
        .alias(Col.VERIFIED)
        if Col.VERIFIED in schema
        else pl.lit(False).alias(Col.VERIFIED)
    )

    staged = lf.with_columns(
        [
            pl.lit(dataset).alias(Col.DATASET),
            pl.col(Col.TWEET_ID).cast(pl.Utf8),
            pl.col(Col.AUTHOR_ID).cast(pl.Utf8),
            pl.col(Col.DATE).cast(pl.Utf8).alias(Col.RAW_DATE),
            pl.col(Col.DATE)
            .cast(pl.Utf8)
            .str.slice(0, 19)
            .str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%S", strict=False)
            .alias(Col.CREATED_AT),
            verified_expr,
            *raw_metric_exprs,
        ]
    )

    if min_created_at is not None:
        staged = staged.filter(
            pl.col(Col.CREATED_AT).is_null() | (pl.col(Col.CREATED_AT) > pl.lit(min_created_at))
        )

    neg_checks = [
        (pl.col(f"_raw_{c}") < 0).fill_null(False)
        for c in [
            Col.LIKES_COUNT,
            Col.RETWEET_COUNT,
            Col.REPLY_COUNT,
            Col.QUOTE_COUNT,
            Col.VIEWS_COUNT,
            Col.FOLLOWERS_COUNT,
        ]
    ]
    any_negative = neg_checks[0]
    for cond in neg_checks[1:]:
        any_negative = any_negative | cond

    staged = staged.with_columns(
        pl.when(pl.col(Col.TWEET_ID).is_null() | (pl.col(Col.TWEET_ID).str.strip_chars() == ""))
        .then(pl.lit("missing_tweet_id"))
        .when(pl.col(Col.AUTHOR_ID).is_null() | (pl.col(Col.AUTHOR_ID).str.strip_chars() == ""))
        .then(pl.lit("missing_author_id"))
        .when(pl.col(Col.TWEET_TEXT).is_null() | (pl.col(Col.TWEET_TEXT).str.strip_chars() == ""))
        .then(pl.lit("missing_tweet_text"))
        .when(pl.col(Col.CREATED_AT).is_null())
        .then(pl.lit("invalid_date"))
        .when(any_negative)
        .then(pl.lit("negative_metric"))
        .otherwise(pl.lit(None).cast(pl.Utf8))
        .alias(Col.QUARANTINE_REASON)
    ).collect()

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    quarantine_df = (
        staged.filter(pl.col(Col.QUARANTINE_REASON).is_not_null())
        .with_columns(pl.lit(now_utc).alias(Col.QUARANTINED_AT))
        .select(QUARANTINE_COLS)
    )

    valid_df = (
        staged.filter(pl.col(Col.QUARANTINE_REASON).is_null())
        .with_columns(metric_exprs)
        .with_columns(
            [
                pl.when(
                    pl.col(Col.USERNAME).is_not_null()
                    & (pl.col(Col.USERNAME).str.strip_chars() != "")
                )
                .then(pl.col(Col.USERNAME).str.strip_chars().str.to_lowercase())
                .otherwise(pl.col(Col.AUTHOR_ID).str.strip_chars())
                .alias(Col.CANONICAL_USERNAME),
                pl.col(Col.CREATED_AT).dt.date().alias(Col.TWEET_DATE),
                pl.col(Col.CREATED_AT).dt.year().alias(Col.YEAR),
                pl.col(Col.CREATED_AT).dt.month().alias(Col.MONTH),
                (
                    pl.col(Col.LIKES_COUNT)
                    + pl.col(Col.RETWEET_COUNT)
                    + pl.col(Col.REPLY_COUNT)
                    + pl.col(Col.QUOTE_COUNT)
                ).alias(Col.TOTAL_ENGAGEMENT),
            ]
        )
        .with_columns(
            pl.col(Col.CANONICAL_USERNAME).hash(seed=42).cast(pl.Utf8).alias(Col.AUTHOR_KEY)
        )
        .unique(subset=[Col.DATASET, Col.TWEET_ID], keep="first")
        .select(
            [Col.DATASET, *FACT_COLS, *[c for c in AUTHOR_COLS if c not in (Col.AUTHOR_ID, Col.AUTHOR_KEY)]]
        )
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
    part_dir = out_root / f"{Table.FACT_TWEETS}/{Col.DATASET}={dataset}"
    part_dir.mkdir(parents=True, exist_ok=True)
    part_file = part_dir / "part.parquet"
    fact_df = df.select(FACT_COLS)
    if not full_refresh and part_file.exists():
        existing = pl.read_parquet(part_file)
        fact_df = pl.concat([existing, fact_df], how="vertical_relaxed").unique(
            subset=[Col.TWEET_ID], keep="last"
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
        pl.DataFrame(dataset_rows).write_parquet(out_root / f"{Table.DIM_DATASET}.parquet")
        pl.concat(author_frames, how="vertical_relaxed").unique(
            subset=[Col.AUTHOR_KEY], keep="last"
        ).write_parquet(out_root / f"{Table.DIM_AUTHOR}.parquet")
        pl.concat(agg_frames, how="vertical_relaxed").sort(
            [Col.DATASET, Col.TWEET_DATE]
        ).write_parquet(out_root / f"{Table.AGG_DAILY_KPIS}.parquet")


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
        started_at = _utc_now()

        if not full_refresh and is_unchanged(path, wm):
            finished_at = _utc_now()
            duration_ms = int((time.perf_counter() - t0) * 1000)
            print(f"[SKIP transform] {name} (unchanged)")
            log_event(logger, active_run_id, "transform", "skipped_unchanged", dataset=dataset, source_file=str(path))
            audit_rows.append(
                _build_audit_row(
                    active_run_id, dataset, path, "SKIPPED", 0, 0, started_at, finished_at, duration_ms
                )
            )
            continue

        min_ts = None if (full_refresh or wm is None) else wm.last_created_at
        df, q_df = _split_valid_and_quarantine(path, min_created_at=min_ts)
        finished_at = _utc_now()
        duration_ms = int((time.perf_counter() - t0) * 1000)
        st = path.stat()
        max_ts = df[Col.CREATED_AT].max() if df.height > 0 else (wm.last_created_at if wm else None)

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
            _build_audit_row(
                active_run_id, dataset, path, "SUCCESS", df.height, q_df.height, started_at, finished_at, duration_ms
            )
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
