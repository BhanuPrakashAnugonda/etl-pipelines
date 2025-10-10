
"""
validation.py
-------------
Data quality checks using **Pandera**. We validate the raw CSVs before transforming/loading.
"""
from __future__ import annotations
from pathlib import Path
import pandas as pd
import pandera as pa
from pandera import Column, Check
from .config import settings

class SuppliersSchema(pa.DataFrameModel):
    supplier_id: Column[int] = Column(int, Check.ge(1))
    supplier_name: Column[str] = Column(str, Check.str_length(3, 100))
    onboarded_date: Column[str] = Column(str)  # parse later

class TrustsSchema(pa.DataFrameModel):
    trust_id: Column[int] = Column(int, Check.ge(1))
    trust_name: Column[str] = Column(str, Check.str_length(3, 100))
    region: Column[str] = Column(str, Check.isin(["Wales", "England", "Scotland"]))

class SubmissionsSchema(pa.DataFrameModel):
    submission_id: Column[str] = Column(str)
    supplier_id: Column[int] = Column(int, Check.ge(1))
    trust_id: Column[int] = Column(int, Check.ge(1))
    period: Column[str] = Column(str, Check.str_matches(r"^\d{6}$"))
    deadline: Column[str] = Column(str)  # ISO-like
    submitted_at: Column[str] = Column(str)
    status: Column[str] = Column(str, Check.isin(["on_time", "late"]))
    metric_value: Column[float] = Column(float, Check.ge(0))

RAW = settings.data_raw

def validate_raw() -> None:
    """Validate suppliers, trusts, and all submissions CSVs under data/raw."""
    # suppliers
    s = pd.read_csv(RAW / "suppliers.csv")
    SuppliersSchema.validate(s, lazy=True)

    # trusts
    t = pd.read_csv(RAW / "trusts.csv")
    TrustsSchema.validate(t, lazy=True)

    # submissions*
    for p in RAW.glob("submissions_*.csv"):
        df = pd.read_csv(p)
        SubmissionsSchema.validate(df, lazy=True)
