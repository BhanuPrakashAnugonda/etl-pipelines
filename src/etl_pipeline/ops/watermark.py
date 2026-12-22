"""
watermark.py
------------
Persistent watermark store (`etl_watermarks` in DuckDB) for incremental
processing. Tracks per-dataset file metadata and high-watermark timestamps.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb

from ..config import settings
from ..sql import load_sql
from ..types import Table


@dataclass
class Watermark:
    dataset: str
    file_name: str
    file_size_bytes: int
    file_mtime_ns: int
    last_created_at: datetime | None
    rows_processed: int


def connect_duckdb(duckdb_path: Path | None = None, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open DuckDB using v1.2.0 storage compatibility for IDE/tool interop."""
    path = duckdb_path or settings.duckdb_path
    path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(
        str(path),
        read_only=read_only,
        config={"storage_compatibility_version": "v1.2.0"},
    )


def ensure_watermark_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(load_sql("ddl/etl_watermarks.sql"))


def bootstrap_watermarks_if_needed(
    con: duckdb.DuckDBPyConnection,
    raw_dir: Path,
    tables: list[str],
) -> None:
    """Seed `etl_watermarks` from existing `fact_tweets` if upgrading an existing DB."""
    ensure_watermark_table(con)
    wm_count = con.execute(
        load_sql("ops/count_table_rows.sql", table_name=Table.ETL_WATERMARKS)
    ).fetchone()[0]
    if wm_count > 0:
        return

    has_fact = (
        con.execute(load_sql("ops/table_exists.sql"), [Table.FACT_TWEETS]).fetchone()[0] > 0
    )
    if not has_fact:
        return

    stats = con.execute(load_sql("ops/bootstrap_fact_stats.sql")).fetchall()
    by_dataset = {row[0]: (row[1], row[2]) for row in stats}

    bootstrap_sql = load_sql("ops/insert_watermark_bootstrap.sql")
    for name in tables:
        path = raw_dir / name
        dataset = path.stem
        if not path.exists() or dataset not in by_dataset:
            continue
        st = path.stat()
        max_ts, row_cnt = by_dataset[dataset]
        con.execute(
            bootstrap_sql,
            [dataset, name, st.st_size, st.st_mtime_ns, max_ts, row_cnt],
        )


def load_watermarks(
    raw_dir: Path | None = None,
    tables: list[str] | None = None,
    duckdb_path: Path | None = None,
) -> dict[str, Watermark]:
    """Return current watermarks keyed by dataset."""
    db_path = duckdb_path or settings.duckdb_path
    if not db_path.exists():
        return {}

    con = connect_duckdb(db_path)
    try:
        bootstrap_watermarks_if_needed(
            con,
            raw_dir or settings.data_raw,
            tables if tables is not None else settings.pharma_tables,
        )
        rows = con.execute(load_sql("ops/select_watermarks.sql")).fetchall()
        return {
            r[0]: Watermark(
                dataset=r[0],
                file_name=r[1],
                file_size_bytes=r[2],
                file_mtime_ns=r[3],
                last_created_at=r[4],
                rows_processed=r[5],
            )
            for r in rows
        }
    finally:
        con.close()


def is_unchanged(path: Path, wm: Watermark | None) -> bool:
    """Return True if file size and mtime match the recorded watermark."""
    if wm is None or not path.exists():
        return False
    st = path.stat()
    return st.st_size == wm.file_size_bytes and st.st_mtime_ns == wm.file_mtime_ns
