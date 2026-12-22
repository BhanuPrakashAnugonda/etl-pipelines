"""Core ETL pipeline stages (profile, validate, transform, load)."""
from __future__ import annotations

from .load import load_to_duckdb
from .profile import profile_tables
from .transform import run_transform
from .validation import validate_raw

__all__ = ["load_to_duckdb", "profile_tables", "run_transform", "validate_raw"]
