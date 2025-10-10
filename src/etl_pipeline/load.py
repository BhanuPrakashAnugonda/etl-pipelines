
"""
load.py
-------
Materialise curated tables in **DuckDB** and keep Parquet as the long-term storage format.
This pattern gives you both: fast local SQL *and* an open file format for interoperability.
"""
from __future__ import annotations
import duckdb
from pathlib import Path
from .config import settings

PROC = settings.data_processed
WH = settings.data_warehouse
WH.mkdir(parents=True, exist_ok=True)


def load_to_duckdb() -> None:
    con = duckdb.connect(str(settings.duckdb_path))

    # Replace tables each run (idempotent demo)
    con.execute("DROP TABLE IF EXISTS dim_supplier;")
    con.execute("DROP TABLE IF EXISTS dim_trust;")
    con.execute("DROP TABLE IF EXISTS fact_submissions;")
    con.execute("DROP TABLE IF EXISTS agg_kpis;")

    con.execute("""
        CREATE TABLE dim_supplier AS
        SELECT * FROM read_parquet(?);
    """, [str(PROC / "dim_supplier.parquet")])

    con.execute("""
        CREATE TABLE dim_trust AS
        SELECT * FROM read_parquet(?);
    """, [str(PROC / "dim_trust.parquet")])

    # Read all partitions of fact
    fact_glob = str(PROC / "fact_submissions/**/part.parquet")
    con.execute("""
        CREATE TABLE fact_submissions AS
        SELECT * FROM read_parquet(?, hive_partitioning=true, union_by_name=true);
    """, [fact_glob])

    con.execute("""
        CREATE TABLE agg_kpis AS
        SELECT * FROM read_parquet(?);
    """, [str(PROC / "agg_kpis.parquet")])

    con.close()
