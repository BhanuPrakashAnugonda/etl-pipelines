
# Modern ETL Pipeline (Portfolio Demo)

**Tech stack:** Polars • DuckDB • Parquet/Arrow • Pandera • Prefect • Pydantic

This repo shows a clean, modern ETL pattern on **synthetic data**:
- **Extract**: generate dummy CSVs for trusts, suppliers, and submissions
- **Validate**: schema checks with **Pandera** (types, ranges, nulls)
- **Transform**: **Polars** for fast, expressive transformations
- **Load**: write partitioned **Parquet** + materialize analytics tables in **DuckDB**
- **Orchestrate**: optional **Prefect** flow with retries & logging

> Designed as a **portfolio demo**: everything runs locally (no secrets), reproducible, and well‑commented.

## Repo layout
```
src/etl_pipeline/
  config.py         # Pydantic settings (paths, dates, switches)
  generate_data.py  # Synthetic data generator → data/raw/*.csv
  validation.py     # Pandera schemas + checks
  transform.py      # Polars transformations → data/processed/*.parquet
  load.py           # Load curated data to DuckDB + Parquet lake
  flow.py           # Prefect flow that wires steps together
  cli.py            # Simple CLI (python -m etl_pipeline.cli --help)

data/raw/          # generated CSVs
/data/processed/    # curated Parquet
/data/warehouse/    # DuckDB file
```

## Quick start
```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate

pip install -e .

# 1) Generate synthetic data
python -m etl_pipeline.cli generate

# 2) Run validation + transform + load
python -m etl_pipeline.cli run

# Or run full Prefect flow with logging & retries
python -m etl_pipeline.cli flow
```

## What you’ll see
- Partitioned Parquet under `data/processed/` (by year/quarter)
- A `warehouse.duckdb` with tables: `dim_supplier`, `dim_trust`, `fact_submissions`, `agg_kpis`
- Clear, commented code showing best practices and clean separation of concerns

## Why these tools?
- **Polars**: fast DataFrame engine on Arrow memory, easy APIs, great for modern ETL.
- **DuckDB**: embedded analytics database; perfect for local OLAP + Parquet.
- **Pandera**: declarative data quality checks as code.
- **Prefect**: lightweight orchestration, local-first, great developer UX.

## License
MIT
