import logging
from pathlib import Path

import polars as pl

from etl_pipeline.analytics.reports import generate_reports
from etl_pipeline.ops.audit import new_run_id
from etl_pipeline.pipeline.load import load_to_duckdb
from etl_pipeline.pipeline.transform import run_transform
from etl_pipeline.pipeline.validation import validate_raw


def test_end_to_end_pipeline_and_reports(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    reports_dir = proc_dir / "reports"
    db_path = tmp_path / "warehouse.duckdb"
    log_path = tmp_path / "logs" / "etl.log"
    raw_dir.mkdir(parents=True)

    pl.DataFrame(
        [
            {
                "date": "2024-11-14T10:00:00.000Z",
                "tweet_id": "9001",
                "author_id": "a1",
                "username": "Oncology_MD",
                "name": "Dr. Oncology",
                "bio": "Medical Oncologist MD",
                "tweet_text": "Promising TKI trial data",
                "likes_count": 30,
                "retweet_count": 10,
                "reply_count": 2,
                "quote_count": 1,
                "views_count": 1200,
                "followers_count": 5000,
                "verified": "True",
                "tweet_type": "original",
                "tweet_pull_query_keyword": "PRMT5",
            },
            {
                "date": "2024-11-14T11:00:00.000Z",
                "tweet_id": "9002",
                "author_id": "a2",
                "username": "pharma_news",
                "name": "Pharma News",
                "bio": "Biotech news",
                "tweet_text": "ASH24 preview",
                "likes_count": 5,
                "retweet_count": 1,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 300,
                "followers_count": 1500,
                "verified": "False",
                "tweet_type": "retweet",
                "tweet_pull_query_keyword": "Abecma",
            },
        ]
    ).write_csv(raw_dir / "pharma_demo.csv")

    run_id = new_run_id()
    validate_raw(["pharma_demo.csv"], raw_dir=raw_dir, duckdb_path=db_path)
    run_transform(
        ["pharma_demo.csv"],
        raw_dir=raw_dir,
        proc_dir=proc_dir,
        duckdb_path=db_path,
        run_id=run_id,
        log_path=log_path,
    )
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path, run_id=run_id, log_path=log_path)

    reports = generate_reports(out_dir=reports_dir, duckdb_path=db_path)
    for name in ("share_of_voice", "monthly_trends", "top_kols", "top_keywords"):
        assert (reports_dir / f"{name}.csv").exists()
        assert reports[name].height >= 1

    assert reports["share_of_voice"]["total_tweets"][0] == 2
    assert reports["top_kols"]["canonical_username"][0] == "oncology_md"

    logger = logging.getLogger("etl_pipeline")
    for h in list(logger.handlers):
        h.close()
        logger.removeHandler(h)
