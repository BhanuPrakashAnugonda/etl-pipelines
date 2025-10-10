
"""
config.py
---------
Centralised configuration using **Pydantic**. This keeps paths and switches in one place and
avoids hard-coded strings scattered through the codebase.
"""
from __future__ import annotations
from pydantic import BaseModel, Field
from pathlib import Path
from datetime import date

class Settings(BaseModel):
    project_root: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2])
    data_raw: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "raw")
    data_processed: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "processed")
    data_warehouse: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "warehouse")

    # Data generation settings
    seed: int = 42
    n_suppliers: int = 8
    n_trusts: int = 10
    start_date: date = date(2025, 7, 1)  # start of Q3 FY example
    months: int = 4  # generate 4 months of data

    # Load options
    duckdb_path: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "warehouse" / "warehouse.duckdb")

settings = Settings()
