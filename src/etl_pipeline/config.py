
"""
config.py
---------
Centralised configuration using **Pydantic**. This keeps paths and switches in one place and
avoids hard-coded strings scattered through the codebase.
"""
from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, Field


class Settings(BaseModel):
    project_root: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2])
    data_raw: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "raw")
    data_processed: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "processed")
    data_warehouse: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "warehouse")

    # Target vertical tables (Pharma social listening)
    pharma_tables: list[str] = Field(
        default_factory=lambda: [
            "amgen_products.csv",
            "pfizer_products.csv",
            "bms_products.csv",
            "eisai_bla.csv",
            "ash23.csv",
            "ash24.csv",
            "ash24_v2.csv",
            "ash24_longitudinal.csv",
            "tki_drug_class.csv",
        ]
    )

    # Load options
    duckdb_path: Path = Field(default_factory=lambda: Path(__file__).resolve().parents[2] / "data" / "warehouse" / "warehouse.duckdb")

settings = Settings()
