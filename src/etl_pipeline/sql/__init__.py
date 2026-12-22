"""Helper to load external `.sql` query files under `src/etl_pipeline/sql/`."""
from __future__ import annotations

from pathlib import Path

SQL_DIR = Path(__file__).resolve().parent


def load_sql(rel_path: str, **params: str) -> str:
    """Read a `.sql` file relative to `SQL_DIR` and optionally format template tokens."""
    sql = (SQL_DIR / rel_path).read_text(encoding="utf-8")
    return sql.format(**params) if params else sql
