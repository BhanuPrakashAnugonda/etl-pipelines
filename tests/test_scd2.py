import time
from pathlib import Path

import polars as pl

from etl_pipeline.ops.watermark import connect_duckdb
from etl_pipeline.pipeline.load import load_to_duckdb
from etl_pipeline.pipeline.transform import run_transform


def test_canonical_author_resolution_and_scd2(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    db_path = tmp_path / "warehouse.duckdb"
    log_path = tmp_path / "logs" / "etl.log"
    raw_dir.mkdir(parents=True)

    csv_path = raw_dir / "kols.csv"
    day1_rows = [
        {
            "date": "2024-11-14T10:00:00.000Z",
            "tweet_id": "5001",
            "author_id": "5001_x",
            "username": "Roche_Africa",
            "name": "Roche Africa",
            "bio": "Healthcare in Africa",
            "tweet_text": "Day 1 update",
            "likes_count": 10,
            "retweet_count": 2,
            "reply_count": 0,
            "quote_count": 0,
            "views_count": 200,
            "followers_count": 3552,
            "verified": "True",
            "tweet_type": "original",
        },
        {
            "date": "2024-11-14T11:00:00.000Z",
            "tweet_id": "5002",
            "author_id": "5002_x",
            "username": "roche_africa",
            "name": "Roche Africa",
            "bio": "Healthcare in Africa",
            "tweet_text": "Second tweet same handle different author_id",
            "likes_count": 15,
            "retweet_count": 3,
            "reply_count": 0,
            "quote_count": 0,
            "views_count": 300,
            "followers_count": 3552,
            "verified": "True",
            "tweet_type": "original",
        },
    ]
    pl.DataFrame(day1_rows).write_csv(csv_path)

    run_transform(["kols.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path, log_path=log_path)
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path, log_path=log_path)

    # Day 2: same canonical author has updated followers_count & bio -> triggers SCD Type 2
    time.sleep(0.02)
    day2_rows = [
        *day1_rows,
        {
            "date": "2024-11-15T09:00:00.000Z",
            "tweet_id": "5003",
            "author_id": "5003_x",
            "username": "Roche_Africa",
            "name": "Roche Africa",
            "bio": "Healthcare & Oncology in Africa",
            "tweet_text": "Day 2 update",
            "likes_count": 25,
            "retweet_count": 5,
            "reply_count": 1,
            "quote_count": 0,
            "views_count": 500,
            "followers_count": 4200,
            "verified": "True",
            "tweet_type": "original",
        },
    ]
    pl.DataFrame(day2_rows).write_csv(csv_path)

    run_transform(["kols.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path, log_path=log_path)
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path, log_path=log_path)

    con = connect_duckdb(db_path, read_only=True)
    try:
        unique_authors = con.execute("SELECT unique_authors FROM dim_dataset WHERE dataset = 'kols'").fetchone()[0]
        dim_count = con.execute("SELECT COUNT(*), MAX(followers_count) FROM dim_author").fetchone()
        scd_rows = con.execute(
            "SELECT followers_count, bio, is_current, valid_to IS NOT NULL AS expired "
            "FROM dim_author_scd2 ORDER BY valid_from"
        ).fetchall()
        assert unique_authors == 1
        assert dim_count == (1, 4200)
        assert len(scd_rows) == 2
        assert scd_rows[0] == (3552, "Healthcare in Africa", False, True)
        assert scd_rows[1] == (4200, "Healthcare & Oncology in Africa", True, False)
    finally:
        con.close()
        import logging

        logger = logging.getLogger("etl_pipeline")
        for h in list(logger.handlers):
            h.close()
            logger.removeHandler(h)
