import json
from pathlib import Path

import polars as pl

from etl_pipeline.ops.audit import new_run_id
from etl_pipeline.ops.watermark import connect_duckdb
from etl_pipeline.pipeline.load import load_to_duckdb
from etl_pipeline.pipeline.transform import run_transform


def test_structured_logging_and_run_audit(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    proc_dir = tmp_path / "processed"
    db_path = tmp_path / "warehouse.duckdb"
    log_path = tmp_path / "logs" / "etl.log"
    raw_dir.mkdir(parents=True)

    pl.DataFrame(
        [
            {
                "date": "2024-11-14T10:00:00.000Z",
                "tweet_id": "3001",
                "author_id": "a1",
                "username": "dr_audit",
                "tweet_text": "Valid row",
                "likes_count": 4,
                "retweet_count": 1,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 50,
                "followers_count": 300,
                "verified": "True",
                "tweet_type": "original",
            },
            {
                "date": "bad-date",
                "tweet_id": "3002",
                "author_id": "a2",
                "username": "dr_bad",
                "tweet_text": "Bad row",
                "likes_count": 1,
                "retweet_count": 0,
                "reply_count": 0,
                "quote_count": 0,
                "views_count": 5,
                "followers_count": 10,
                "verified": "False",
                "tweet_type": "original",
            },
        ]
    ).write_csv(raw_dir / "audit_ds.csv")

    run_id = new_run_id()
    run_transform(
        ["audit_ds.csv"],
        raw_dir=raw_dir,
        proc_dir=proc_dir,
        duckdb_path=db_path,
        run_id=run_id,
        log_path=log_path,
    )
    load_to_duckdb(proc_dir=proc_dir, duckdb_path=db_path, run_id=run_id, log_path=log_path)

    assert log_path.exists()
    events = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert any(e["run_id"] == run_id and e["stage"] == "transform" for e in events)
    assert any(e["run_id"] == run_id and e["stage"] == "load" for e in events)

    con = connect_duckdb(db_path, read_only=True)
    try:
        rows = con.execute(
            "SELECT stage, dataset, status, rows_read, rows_valid, rows_quarantined, source_file "
            "FROM etl_run_audit WHERE run_id = ? ORDER BY stage",
            [run_id],
        ).fetchall()
        assert len(rows) == 2
        stages = {r[0]: r for r in rows}
        assert stages["transform"][2] == "SUCCESS"
        assert stages["transform"][3] == 2
        assert stages["transform"][4] == 1
        assert stages["transform"][5] == 1
        assert stages["transform"][6].endswith("audit_ds.csv")
        assert stages["load"][2] == "SUCCESS"
    finally:
        con.close()
        import logging

        logger = logging.getLogger("etl_pipeline")
        for h in list(logger.handlers):
            h.close()
            logger.removeHandler(h)
