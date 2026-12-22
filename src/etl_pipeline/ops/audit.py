"""
audit.py
--------
Structured JSON logging and DuckDB run-audit / lineage tracking (`etl_run_audit`).
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

from ..config import settings
from ..sql import load_sql


def new_run_id() -> str:
    return uuid.uuid4().hex[:12]


def get_logger(log_path: Path | None = None) -> logging.Logger:
    """Return a logger that writes structured JSON lines to `etl.log`."""
    logger = logging.getLogger("etl_pipeline")
    target = (log_path or (settings.data_warehouse / "logs" / "etl.log")).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)

    for h in list(logger.handlers):
        if isinstance(h, logging.FileHandler) and Path(h.baseFilename).resolve() == target:
            return logger
        h.close()
        logger.removeHandler(h)

    logger.setLevel(logging.INFO)
    handler = logging.FileHandler(target, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.propagate = False
    return logger


def log_event(
    logger: logging.Logger,
    run_id: str,
    stage: str,
    event: str,
    **fields: object,
) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "stage": stage,
        "event": event,
        **fields,
    }
    logger.info(json.dumps(payload, default=str))


def ensure_audit_table(con) -> None:
    con.execute(load_sql("ddl/etl_run_audit.sql"))


def record_audit_rows(con, rows: list[dict[str, object]]) -> None:
    ensure_audit_table(con)
    insert_sql = load_sql("ops/insert_audit_row.sql")
    for row in rows:
        con.execute(
            insert_sql,
            [
                row["run_id"],
                row["stage"],
                row["dataset"],
                row["source_file"],
                row["status"],
                row["rows_read"],
                row["rows_valid"],
                row["rows_quarantined"],
                row["started_at"],
                row["finished_at"],
                row["duration_ms"],
                row.get("error_message"),
            ],
        )
