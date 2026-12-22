import time
from pathlib import Path

import polars as pl

from etl_pipeline.ops.watermark import connect_duckdb
from etl_pipeline.pipeline.load import load_to_duckdb
from etl_pipeline.pipeline.transform import run_transform
from etl_pipeline.pipeline.validation import validate_raw


def _write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    pl.DataFrame(rows).write_csv(path)


def test_incremental_watermark_and_merge(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    db_path = tmp_path / "warehouse.duckdb"
    raw_dir.mkdir(parents=True)

    csv_path = raw_dir / "sample.csv"
    base_rows = [
        {
            "date": "2024-11-14T10:00:00.000Z",
            "tweet_id": "1001",
            "author_id": "a1",
            "username": "dr_one",
            "tweet_text": "Initial tweet 1",
            "likes_count": 5,
            "retweet_count": 1,
            "reply_count": 0,
            "quote_count": 0,
            "views_count": 100,
            "followers_count": 500,
            "verified": "True",
            "tweet_type": "original",
        },
        {
            "date": "2024-11-14T12:00:00.000Z",
            "tweet_id": "1002",
            "author_id": "a2",
            "username": "dr_two",
            "tweet_text": "Initial tweet 2",
            "likes_count": 10,
            "retweet_count": 2,
            "reply_count": 1,
            "quote_count": 0,
            "views_count": 200,
            "followers_count": 800,
            "verified": "False",
            "tweet_type": "original",
        },
    ]
    _write_csv(csv_path, base_rows)

    # Run 1: Initial load
    validate_raw(["sample.csv"], raw_dir=raw_dir, duckdb_path=db_path)
    updated_1 = run_transform(["sample.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path)
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path)
    assert updated_1 == ["sample"]

    # Run 2: Unchanged file -> skipped completely
    updated_2 = run_transform(["sample.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path)
    assert updated_2 == []

    # Run 3: Append 1 new row with newer timestamp -> only delta merged
    time.sleep(0.02)
    appended_rows = [
        *base_rows,
        {
            "date": "2024-11-15T09:30:00.000Z",
            "tweet_id": "1003",
            "author_id": "a3",
            "username": "dr_three",
            "tweet_text": "Day 2 tweet",
            "likes_count": 20,
            "retweet_count": 4,
            "reply_count": 2,
            "quote_count": 1,
            "views_count": 400,
            "followers_count": 1200,
            "verified": "True",
            "tweet_type": "original",
        },
    ]
    _write_csv(csv_path, appended_rows)

    validate_raw(["sample.csv"], raw_dir=raw_dir, duckdb_path=db_path)
    updated_3 = run_transform(["sample.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path)
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path)
    assert updated_3 == ["sample"]

    con = connect_duckdb(db_path, read_only=True)
    try:
        fact_count = con.execute("SELECT COUNT(*) FROM fact_tweets").fetchone()[0]
        wm = con.execute(
            "SELECT rows_processed, last_created_at FROM etl_watermarks WHERE dataset = 'sample'"
        ).fetchone()
        assert fact_count == 3
        assert wm[0] == 3
        assert str(wm[1]).startswith("2024-11-15 09:30:00")
    finally:
        con.close()
