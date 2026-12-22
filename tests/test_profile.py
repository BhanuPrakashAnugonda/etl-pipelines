import logging
from pathlib import Path

import polars as pl

from etl_pipeline.pipeline.profile import profile_tables


def test_profile_tables_and_duplicate_count(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    log_path = tmp_path / "logs" / "etl.log"
    raw_dir.mkdir(parents=True)

    pl.DataFrame(
        [
            {
                "date": "2024-11-14T10:00:00.000Z",
                "tweet_id": "101",
                "author_id": "a1",
                "tweet_text": "Hello",
            },
            {
                "date": "2024-11-14T11:00:00.000Z",
                "tweet_id": "101",
                "author_id": "a1",
                "tweet_text": "Hello duplicate",
            },
        ]
    ).write_csv(raw_dir / "sample.csv")

    # Table without tweet_id/author_id/date/tweet_text should not crash formatting
    pl.DataFrame({"id": [1, 2], "val": ["x", "y"]}).write_csv(raw_dir / "other.csv")

    df = profile_tables(
        ["sample.csv", "other.csv", "missing.csv"],
        save_report=True,
        raw_dir=raw_dir,
        proc_dir=proc_dir,
        log_path=log_path,
    )

    assert df.height == 2
    assert (proc_dir / "profile_report.csv").exists()
    sample_row = df.filter(pl.col("table") == "sample.csv").to_dicts()[0]
    assert sample_row["rows"] == 2
    assert sample_row["unique_tweet_ids"] == 1
    assert sample_row["duplicate_rows"] == 1

    other_row = df.filter(pl.col("table") == "other.csv").to_dicts()[0]
    assert other_row["rows"] == 2
    assert other_row["unique_tweet_ids"] is None

    logger = logging.getLogger("etl_pipeline")
    for h in list(logger.handlers):
        h.close()
        logger.removeHandler(h)
