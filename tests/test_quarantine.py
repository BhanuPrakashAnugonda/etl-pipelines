from pathlib import Path

import polars as pl

from etl_pipeline.ops.watermark import connect_duckdb
from etl_pipeline.pipeline.load import load_to_duckdb
from etl_pipeline.pipeline.transform import run_transform


def test_quarantine_routes_bad_rows_and_loads_valid(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    db_path = tmp_path / "warehouse.duckdb"
    raw_dir.mkdir(parents=True)

    pl.DataFrame(
        [
            {
                "date": "2024-11-14T10:00:00.000Z",
                "tweet_id": "2001",
                "author_id": "a1",
                "username": "valid_md",
                "tweet_text": "Valid oncology tweet",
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
                "date": "not-a-date",
                "tweet_id": "2002",
                "author_id": "a2",
                "username": "bad_date_user",
                "tweet_text": "Bad date tweet",
                "likes_count": 1,
                "retweet_count": 0,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 10,
                "followers_count": 50,
                "verified": "False",
                "tweet_type": "original",
            },
            {
                "date": "2024-11-14T11:00:00.000Z",
                "tweet_id": "2003",
                "author_id": "a3",
                "username": "neg_likes_user",
                "tweet_text": "Negative likes tweet",
                "likes_count": -3,
                "retweet_count": 0,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 10,
                "followers_count": 50,
                "verified": "False",
                "tweet_type": "original",
            },
            {
                "date": "2024-11-14T12:00:00.000Z",
                "tweet_id": None,
                "author_id": "a4",
                "username": "missing_id_user",
                "tweet_text": "Missing tweet id",
                "likes_count": 2,
                "retweet_count": 0,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 10,
                "followers_count": 50,
                "verified": "False",
                "tweet_type": "original",
            },
        ]
    ).write_csv(raw_dir / "mixed.csv")

    updated = run_transform(["mixed.csv"], raw_dir=raw_dir, proc_dir=proc_dir, duckdb_path=db_path)
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path)
    assert updated == ["mixed"]

    q_parquet = proc_dir / "quarantine" / "mixed_quarantine.parquet"
    assert q_parquet.exists()

    con = connect_duckdb(db_path, read_only=True)
    try:
        fact_count = con.execute("SELECT COUNT(*) FROM fact_tweets").fetchone()[0]
        reasons = dict(
            con.execute(
                "SELECT quarantine_reason, COUNT(*) FROM quarantine_tweets GROUP BY 1"
            ).fetchall()
        )
        assert fact_count == 1
        assert reasons == {
            "invalid_date": 1,
            "negative_metric": 1,
            "missing_tweet_id": 1,
        }
    finally:
        con.close()
