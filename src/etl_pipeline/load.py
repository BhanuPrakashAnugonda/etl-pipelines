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

from .audit import get_logger, log_event, new_run_id, record_audit_rows
from .config import settings
from .transform import AUTHOR_COLS, FACT_COLS
from .watermark import connect_duckdb, ensure_watermark_table

FACT_SELECT = ", ".join(["dataset", *FACT_COLS])


def _upsert_watermark(con, row: dict[str, object]) -> None:
    total_rows = con.execute(
        "SELECT COUNT(*) FROM fact_tweets WHERE dataset = ?;",
        [row["dataset"]],
    ).fetchone()[0]
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    con.execute(
        """
        INSERT INTO etl_watermarks (
            dataset, file_name, file_size_bytes, file_mtime_ns,
            last_created_at, rows_processed, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (dataset) DO UPDATE SET
            file_name = EXCLUDED.file_name,
            file_size_bytes = EXCLUDED.file_size_bytes,
            file_mtime_ns = EXCLUDED.file_mtime_ns,
            last_created_at = COALESCE(EXCLUDED.last_created_at, etl_watermarks.last_created_at),
            rows_processed = EXCLUDED.rows_processed,
            updated_at = EXCLUDED.updated_at;
        """,
        [
            row["dataset"],
            row["file_name"],
            row["file_size_bytes"],
            row["file_mtime_ns"],
            row["max_created_at"],
            total_rows,
            now_utc,
        ],
    )


def _refresh_dataset_rollups(con, dataset: str) -> None:
    con.execute("DELETE FROM dim_dataset WHERE dataset = ?;", [dataset])
    con.execute(
        """
        INSERT INTO dim_dataset
        SELECT
            dataset,
            COUNT(*) AS row_count,
            COUNT(DISTINCT author_key) AS unique_authors,
            MIN(tweet_date) AS min_date,
            MAX(tweet_date) AS max_date
        FROM fact_tweets
        WHERE dataset = ?
        GROUP BY dataset;
        """,
        [dataset],
    )

    con.execute("DELETE FROM agg_daily_kpis WHERE dataset = ?;", [dataset])
    con.execute(
        """
        INSERT INTO agg_daily_kpis
        SELECT
            dataset,
            tweet_date,
            COUNT(*) AS tweet_count,
            COUNT(DISTINCT author_key) AS unique_authors,
            SUM(likes_count) AS total_likes,
            SUM(retweet_count) AS total_retweets,
            SUM(reply_count) AS total_replies,
            SUM(quote_count) AS total_quotes,
            SUM(views_count) AS total_views,
            ROUND(AVG(total_engagement), 2) AS avg_engagement
        FROM fact_tweets
        WHERE dataset = ?
        GROUP BY dataset, tweet_date
        ORDER BY tweet_date;
        """,
        [dataset],
    )


def _ensure_author_scd2_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS dim_author_scd2 (
            author_key VARCHAR,
            author_id VARCHAR,
            canonical_username VARCHAR,
            username VARCHAR,
            name VARCHAR,
            bio VARCHAR,
            verified BOOLEAN,
            location VARCHAR,
            followers_count BIGINT,
            following_count BIGINT,
            attr_hash VARCHAR,
            valid_from TIMESTAMP,
            valid_to TIMESTAMP,
            is_current BOOLEAN
        );
        """
    )


def _apply_author_scd2(con, source_table: str, effective_ts: datetime) -> None:
    """Resolve canonical authors and maintain SCD Type 2 history + current `dim_author`."""
    _ensure_author_scd2_table(con)
    author_cols_sql = ", ".join(AUTHOR_COLS)
    con.execute("DROP TABLE IF EXISTS _incoming_authors;")
    con.execute(
        f"""
        CREATE TEMP TABLE _incoming_authors AS
        WITH ranked AS (
            SELECT DISTINCT ON (author_key)
                {author_cols_sql}
            FROM {source_table}
            ORDER BY author_key, followers_count DESC
        )
        SELECT
            *,
            md5(concat_ws(
                '|',
                coalesce(name, ''),
                coalesce(bio, ''),
                coalesce(cast(verified AS VARCHAR), ''),
                coalesce(location, ''),
                coalesce(cast(followers_count AS VARCHAR), ''),
                coalesce(cast(following_count AS VARCHAR), '')
            )) AS attr_hash
        FROM ranked;
        """
    )

    con.execute(
        """
        UPDATE dim_author_scd2 AS t
        SET valid_to = ?, is_current = FALSE
        FROM _incoming_authors AS s
        WHERE t.author_key = s.author_key
          AND t.is_current = TRUE
          AND t.attr_hash <> s.attr_hash;
        """,
        [effective_ts],
    )

    con.execute(
        """
        INSERT INTO dim_author_scd2
        SELECT s.*, ?, NULL, TRUE
        FROM _incoming_authors AS s
        LEFT JOIN dim_author_scd2 AS t
          ON s.author_key = t.author_key AND t.is_current = TRUE
        WHERE t.author_key IS NULL;
        """,
        [effective_ts],
    )

    con.execute(
        f"""
        CREATE OR REPLACE TABLE dim_author AS
        SELECT {author_cols_sql}
        FROM dim_author_scd2
        WHERE is_current = TRUE;
        """
    )


def _ensure_quarantine_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS quarantine_tweets (
            dataset VARCHAR,
            tweet_id VARCHAR,
            author_id VARCHAR,
            raw_date VARCHAR,
            tweet_text VARCHAR,
            quarantine_reason VARCHAR,
            quarantined_at TIMESTAMP
        );
        """
    )


def _load_quarantine_deltas(con, staging_dir: Path, full_refresh: bool) -> None:
    _ensure_quarantine_table(con)
    if full_refresh:
        con.execute("DELETE FROM quarantine_tweets;")
    q_files = sorted(staging_dir.glob("*_quarantine.parquet"))
    if q_files:
        q_glob = str(staging_dir / "*_quarantine.parquet")
        con.execute(
            "INSERT INTO quarantine_tweets SELECT * FROM read_parquet(?);",
            [q_glob],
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
            con.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'fact_tweets'"
            ).fetchone()[0]
            > 0
        )

        if full_refresh or not has_fact:
            con.execute("DROP TABLE IF EXISTS dim_dataset;")
            con.execute("DROP TABLE IF EXISTS dim_author;")
            con.execute("DROP TABLE IF EXISTS dim_author_scd2;")
            con.execute("DROP TABLE IF EXISTS fact_tweets;")
            con.execute("DROP TABLE IF EXISTS agg_daily_kpis;")

            fact_glob = str(proc / "fact_tweets/**/part.parquet")
            con.execute(
                f"""
                CREATE TABLE fact_tweets AS
                SELECT {FACT_SELECT}
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true);
                """,
                [fact_glob],
            )
            con.execute(
                """
                CREATE TABLE dim_dataset AS
                SELECT
                    dataset,
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT author_key) AS unique_authors,
                    MIN(tweet_date) AS min_date,
                    MAX(tweet_date) AS max_date
                FROM fact_tweets
                GROUP BY dataset;
                """
            )
            if (proc / "dim_author.parquet").exists():
                con.execute("DROP TABLE IF EXISTS _full_authors;")
                con.execute(
                    "CREATE TEMP TABLE _full_authors AS SELECT * FROM read_parquet(?);",
                    [str(proc / "dim_author.parquet")],
                )
                _apply_author_scd2(con, "_full_authors", started_at)
            else:
                delta_glob = str(staging_dir / "*_delta.parquet")
                con.execute("DROP TABLE IF EXISTS _full_authors;")
                con.execute(
                    "CREATE TEMP TABLE _full_authors AS SELECT * FROM read_parquet(?, union_by_name=true);",
                    [delta_glob],
                )
                _apply_author_scd2(con, "_full_authors", started_at)

            con.execute(
                """
                CREATE TABLE agg_daily_kpis AS
                SELECT
                    dataset,
                    tweet_date,
                    COUNT(*) AS tweet_count,
                    COUNT(DISTINCT author_key) AS unique_authors,
                    SUM(likes_count) AS total_likes,
                    SUM(retweet_count) AS total_retweets,
                    SUM(reply_count) AS total_replies,
                    SUM(quote_count) AS total_quotes,
                    SUM(views_count) AS total_views,
                    ROUND(AVG(total_engagement), 2) AS avg_engagement
                FROM fact_tweets
                GROUP BY dataset, tweet_date
                ORDER BY dataset, tweet_date;
                """
            )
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

        fact_update_sets = ", ".join(
            f"{col} = s.{col}" for col in FACT_COLS if col != "tweet_id"
        )
        fact_insert_cols = FACT_SELECT
        fact_insert_vals = ", ".join(f"s.{col}" for col in ["dataset", *FACT_COLS])

        for row in manifest_rows:
            dataset = str(row["dataset"])
            ds_t0 = time.perf_counter()
            ds_started = datetime.now(timezone.utc).replace(tzinfo=None)
            if int(row["delta_rows"]) > 0:
                delta_file = staging_dir / f"{dataset}_delta.parquet"
                con.execute("DROP TABLE IF EXISTS _delta;")
                con.execute(
                    "CREATE TEMP TABLE _delta AS SELECT * FROM read_parquet(?);",
                    [str(delta_file)],
                )

                con.execute(
                    f"""
                    MERGE INTO fact_tweets AS t
                    USING _delta AS s
                    ON t.dataset = s.dataset AND t.tweet_id = s.tweet_id
                    WHEN MATCHED THEN UPDATE SET {fact_update_sets}
                    WHEN NOT MATCHED THEN INSERT ({fact_insert_cols}) VALUES ({fact_insert_vals});
                    """
                )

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
