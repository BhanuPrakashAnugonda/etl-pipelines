"""
load.py
-------
Materialise curated Pharma social-listening tables in **DuckDB** using
incremental `MERGE` upserts (or `--full-refresh`) and watermark tracking.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from ..config import settings
from ..ops.audit import get_logger, log_event, new_run_id, record_audit_rows
from ..ops.watermark import connect_duckdb, ensure_watermark_table
from ..sql import load_sql
from ..types import Col, Table
from .transform import AUTHOR_COLS, FACT_COLS

FACT_SELECT = ", ".join([Col.DATASET, *FACT_COLS])
WAREHOUSE_TABLES = (
    Table.DIM_DATASET,
    Table.DIM_AUTHOR,
    Table.DIM_AUTHOR_SCD2,
    Table.FACT_TWEETS,
    Table.AGG_DAILY_KPIS,
)


def _upsert_watermark(con, row: dict[str, object]) -> None:
    total_rows = con.execute(
        load_sql("load/count_dataset_rows.sql"),
        [row[Col.DATASET]],
    ).fetchone()[0]
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    con.execute(
        load_sql("load/upsert_watermark.sql"),
        [
            row[Col.DATASET],
            row["file_name"],
            row["file_size_bytes"],
            row["file_mtime_ns"],
            row["max_created_at"],
            total_rows,
            now_utc,
        ],
    )


def _refresh_dataset_rollups(con, dataset: str) -> None:
    con.execute(load_sql("load/delete_by_dataset.sql", table_name=Table.DIM_DATASET), [dataset])
    con.execute(load_sql("load/refresh_dim_dataset.sql"), [dataset])

    con.execute(load_sql("load/delete_by_dataset.sql", table_name=Table.AGG_DAILY_KPIS), [dataset])
    con.execute(load_sql("load/refresh_agg_daily_kpis.sql"), [dataset])


def _apply_author_scd2(con, source_table: str, effective_ts: datetime) -> None:
    """Resolve canonical authors and maintain SCD Type 2 history + current `dim_author`."""
    con.execute(load_sql("ddl/dim_author_scd2.sql"))
    author_cols_sql = ", ".join(AUTHOR_COLS)
    con.execute(load_sql("load/drop_table.sql", table_name="_incoming_authors"))
    con.execute(
        load_sql(
            "load/build_incoming_authors.sql",
            author_cols_sql=author_cols_sql,
            source_table=source_table,
        )
    )
    con.execute(load_sql("load/expire_author_scd2.sql"), [effective_ts])
    con.execute(load_sql("load/insert_author_scd2.sql"), [effective_ts])
    con.execute(load_sql("load/refresh_dim_author.sql", author_cols_sql=author_cols_sql))


def _load_quarantine_deltas(con, staging_dir: Path, full_refresh: bool) -> None:
    con.execute(load_sql("ddl/quarantine_tweets.sql"))
    if full_refresh:
        con.execute(load_sql("load/truncate_table.sql", table_name=Table.QUARANTINE_TWEETS))
    q_files = sorted(staging_dir.glob("*_quarantine.parquet"))
    if q_files:
        q_glob = str(staging_dir / "*_quarantine.parquet")
        con.execute(load_sql("load/insert_quarantine.sql"), [q_glob])


def _full_load(
    con,
    proc: Path,
    staging_dir: Path,
    manifest_rows: list[dict[str, object]],
    started_at: datetime,
    active_run_id: str,
    t0: float,
    logger,
) -> None:
    for tbl in WAREHOUSE_TABLES:
        con.execute(load_sql("load/drop_table.sql", table_name=tbl))

    fact_glob = str(proc / f"{Table.FACT_TWEETS}/**/part.parquet")
    con.execute(load_sql("load/full_fact_tweets.sql", fact_select=FACT_SELECT), [fact_glob])
    con.execute(load_sql("load/full_dim_dataset.sql"))

    con.execute(load_sql("load/drop_table.sql", table_name="_full_authors"))
    dim_author_parquet = proc / f"{Table.DIM_AUTHOR}.parquet"
    if dim_author_parquet.exists():
        con.execute(
            load_sql("load/create_temp_parquet.sql", table_name="_full_authors"),
            [str(dim_author_parquet)],
        )
    else:
        con.execute(
            load_sql("load/create_temp_parquet_union.sql", table_name="_full_authors"),
            [str(staging_dir / "*_delta.parquet")],
        )
    _apply_author_scd2(con, "_full_authors", started_at)

    con.execute(load_sql("load/full_agg_daily_kpis.sql"))
    _load_quarantine_deltas(con, staging_dir, full_refresh=True)
    for row in manifest_rows:
        _upsert_watermark(con, row)

    total_loaded = sum(int(r.get("delta_rows", 0)) for r in manifest_rows)
    total_q = sum(int(r.get("quarantine_rows", 0)) for r in manifest_rows)
    finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
    duration_ms = int((time.perf_counter() - t0) * 1000)
    record_audit_rows(
        con,
        [
            {
                "run_id": active_run_id,
                "stage": "load",
                "dataset": "ALL",
                "source_file": str(proc),
                "status": "SUCCESS",
                "rows_read": total_loaded + total_q,
                "rows_valid": total_loaded,
                "rows_quarantined": total_q,
                "started_at": started_at,
                "finished_at": finished_at,
                "duration_ms": duration_ms,
                "error_message": None,
            }
        ],
    )
    log_event(
        logger,
        active_run_id,
        "load",
        "full_load_complete",
        rows_valid=total_loaded,
        rows_quarantined=total_q,
        duration_ms=duration_ms,
    )


def load_to_duckdb(
    proc_dir: Path | None = None,
    duckdb_path: Path | None = None,
    full_refresh: bool = False,
    run_id: str | None = None,
    log_path: Path | None = None,
) -> None:
    """Load curated Parquet tables into DuckDB incrementally or via full refresh."""
    active_run_id = run_id or new_run_id()
    logger = get_logger(log_path)
    t0 = time.perf_counter()
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)

    proc = proc_dir or settings.data_processed
    db_path = duckdb_path or settings.duckdb_path
    db_path.parent.mkdir(parents=True, exist_ok=True)

    staging_dir = proc / "staging"
    manifest_path = staging_dir / "manifest.parquet"
    audit_path = staging_dir / "audit.parquet"
    manifest_rows = pl.read_parquet(manifest_path).to_dicts() if manifest_path.exists() else []
    transform_audit_rows = pl.read_parquet(audit_path).to_dicts() if audit_path.exists() else []

    con = connect_duckdb(db_path)
    try:
        ensure_watermark_table(con)
        if transform_audit_rows:
            record_audit_rows(con, transform_audit_rows)

        has_fact = (
            con.execute(load_sql("ops/table_exists.sql"), [Table.FACT_TWEETS]).fetchone()[0] > 0
        )

        if full_refresh or not has_fact:
            _full_load(
                con, proc, staging_dir, manifest_rows, started_at, active_run_id, t0, logger
            )
            return

        if not manifest_rows:
            print("No new deltas to load.")
            finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
            record_audit_rows(
                con,
                [
                    {
                        "run_id": active_run_id,
                        "stage": "load",
                        "dataset": "ALL",
                        "source_file": str(proc),
                        "status": "SKIPPED",
                        "rows_read": 0,
                        "rows_valid": 0,
                        "rows_quarantined": 0,
                        "started_at": started_at,
                        "finished_at": finished_at,
                        "duration_ms": int((time.perf_counter() - t0) * 1000),
                        "error_message": None,
                    }
                ],
            )
            log_event(logger, active_run_id, "load", "skipped_no_deltas")
            return

        merge_sql = load_sql(
            "load/merge_fact_tweets.sql",
            fact_update_sets=", ".join(
                f"{col} = s.{col}" for col in FACT_COLS if col != Col.TWEET_ID
            ),
            fact_insert_cols=FACT_SELECT,
            fact_insert_vals=", ".join(f"s.{col}" for col in [Col.DATASET, *FACT_COLS]),
        )

        for row in manifest_rows:
            dataset = str(row[Col.DATASET])
            ds_t0 = time.perf_counter()
            ds_started = datetime.now(timezone.utc).replace(tzinfo=None)
            if int(row["delta_rows"]) > 0:
                delta_file = staging_dir / f"{dataset}_delta.parquet"
                con.execute(load_sql("load/drop_table.sql", table_name="_delta"))
                con.execute(
                    load_sql("load/create_temp_parquet.sql", table_name="_delta"),
                    [str(delta_file)],
                )
                con.execute(merge_sql)
                _apply_author_scd2(con, "_delta", ds_started)
                _refresh_dataset_rollups(con, dataset)
                print(f"[MERGED] {dataset}: {row['delta_rows']:,} rows")

            _upsert_watermark(con, row)
            ds_finished = datetime.now(timezone.utc).replace(tzinfo=None)
            ds_duration = int((time.perf_counter() - ds_t0) * 1000)
            record_audit_rows(
                con,
                [
                    {
                        "run_id": active_run_id,
                        "stage": "load",
                        "dataset": dataset,
                        "source_file": str(row.get("source_file", "")),
                        "status": "SUCCESS" if int(row["delta_rows"]) > 0 else "NO_NEW_ROWS",
                        "rows_read": int(row["delta_rows"]) + int(row.get("quarantine_rows", 0)),
                        "rows_valid": int(row["delta_rows"]),
                        "rows_quarantined": int(row.get("quarantine_rows", 0)),
                        "started_at": ds_started,
                        "finished_at": ds_finished,
                        "duration_ms": ds_duration,
                        "error_message": None,
                    }
                ],
            )
            log_event(
                logger,
                active_run_id,
                "load",
                "dataset_loaded",
                dataset=dataset,
                rows_valid=int(row["delta_rows"]),
                rows_quarantined=int(row.get("quarantine_rows", 0)),
                duration_ms=ds_duration,
            )

        _load_quarantine_deltas(con, staging_dir, full_refresh=False)
    finally:
        con.close()
