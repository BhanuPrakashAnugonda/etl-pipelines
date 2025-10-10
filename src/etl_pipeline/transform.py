
"""
transform.py
------------
Transform raw CSVs with **Polars** into curated, partitioned Parquet tables.
We create simple star-schema style outputs: dim_supplier, dim_trust, fact_submissions, and an agg table.
"""
from __future__ import annotations
from pathlib import Path
import polars as pl
from .config import settings

RAW = settings.data_raw
PROC = settings.data_processed
PROC.mkdir(parents=True, exist_ok=True)


def _read_suppliers() -> pl.DataFrame:
    return pl.read_csv(RAW / "suppliers.csv").with_columns(
        pl.col("onboarded_date").str.strptime(pl.Date, strict=False)
    )


def _read_trusts() -> pl.DataFrame:
    return pl.read_csv(RAW / "trusts.csv")


def _read_submissions() -> pl.DataFrame:
    files = sorted(RAW.glob("submissions_*.csv"))
    if not files:
        return pl.DataFrame()
    df = pl.concat([pl.read_csv(f) for f in files], how="diagonal_relaxed")
    # Types & derived columns
    df = df.with_columns([
        pl.col("deadline").str.strptime(pl.Datetime, strict=False),
        pl.col("submitted_at").str.strptime(pl.Datetime, strict=False),
        pl.col("period").cast(pl.Utf8),
        pl.col("year").str.strptime(pl.Int32).fill_null(
            pl.col("period").str.slice(0,4).cast(pl.Int32)
        ),
        pl.col("month").fill_null(
            pl.col("period").str.slice(4,2).cast(pl.Int8)
        ),
    ]).with_columns([
        # derive quarter from month
        ((pl.col("month") - 1) // 3 + 1).alias("quarter")
    ])
    return df


def build_dimensions() -> tuple[pl.DataFrame, pl.DataFrame]:
    dim_supplier = _read_suppliers().select([
        pl.col("supplier_id").cast(pl.Int32),
        pl.col("supplier_name"),
        pl.col("onboarded_date")
    ]).unique()

    dim_trust = _read_trusts().select([
        pl.col("trust_id").cast(pl.Int32),
        pl.col("trust_name"),
        pl.col("region")
    ]).unique()

    dim_supplier.write_parquet(PROC / "dim_supplier.parquet")
    dim_trust.write_parquet(PROC / "dim_trust.parquet")
    return dim_supplier, dim_trust


def build_fact_and_aggs() -> tuple[pl.DataFrame, pl.DataFrame]:
    subs = _read_submissions()
    if subs.height == 0:
        return pl.DataFrame(), pl.DataFrame()

    fact = subs.select([
        pl.col("submission_id"),
        pl.col("supplier_id").cast(pl.Int32),
        pl.col("trust_id").cast(pl.Int32),
        pl.col("year"), pl.col("quarter"), pl.col("month"), pl.col("period"),
        pl.col("deadline"), pl.col("submitted_at"), pl.col("status"),
        pl.col("metric_value")
    ])

    # Partitioned Parquet for analytics (year/quarter)
    for (y, q), part in fact.group_by(["year", "quarter"], maintain_order=True):
        out_dir = PROC / f"fact_submissions/year={y}/quarter={q}"
        out_dir.mkdir(parents=True, exist_ok=True)
        part.write_parquet(out_dir / "part.parquet")

    # Simple KPI aggregation per supplier/trust/period
    agg = fact.group_by(["year", "quarter", "supplier_id", "trust_id"]).agg([
        pl.len().alias("rows"),
        pl.col("metric_value").mean().round(2).alias("avg_metric"),
        (pl.col("status") == "on_time").sum().alias("on_time_count"),
        (pl.col("status") == "late").sum().alias("late_count"),
        ((pl.col("status") == "on_time").sum() / pl.len()).round(3).alias("on_time_rate")
    ])
    agg.write_parquet(PROC / "agg_kpis.parquet")

    return fact, agg


def run_transform() -> None:
    build_dimensions()
    build_fact_and_aggs()
