"""Shared type definitions and schema contracts for the ETL pipeline."""
from __future__ import annotations

from .columns import Col
from .tables import Table

__all__ = ["Col", "Table"]
