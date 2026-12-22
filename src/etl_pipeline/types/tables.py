"""
tables.py
---------
Centralized warehouse table-name contract (`StrEnum`) shared across
pipeline, ops, and analytics modules.
"""
from __future__ import annotations

from enum import StrEnum


class Table(StrEnum):
    DIM_DATASET = "dim_dataset"
    DIM_AUTHOR = "dim_author"
    DIM_AUTHOR_SCD2 = "dim_author_scd2"
    FACT_TWEETS = "fact_tweets"
    AGG_DAILY_KPIS = "agg_daily_kpis"
    QUARANTINE_TWEETS = "quarantine_tweets"
    ETL_WATERMARKS = "etl_watermarks"
    ETL_RUN_AUDIT = "etl_run_audit"
