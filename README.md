# Modern ETL Pipeline (Pharma Social Listening)

**Tech stack:** Polars • DuckDB • Parquet/Arrow • Pandera (Polars) • Prefect • Pydantic

This repository implements an end-to-end, incremental ETL and analytics pipeline over Pharma social-listening CSVs (`data/raw/`):

- **Profile:** Lazy Polars profiling (`profile.py`) to inspect row counts, unique IDs, date ranges, nulls, and schema drift (`data/processed/profile_report.csv`).
- **Validate:** Declarative schema checks with **Pandera for Polars** (`validation.py`), skipping unchanged files on incremental runs.
- **Transform:** **Polars** schema alignment (29–35 columns), date/metric normalization, `(dataset, tweet_id)` deduplication, **DLQ/Quarantine** routing for bad rows, and partitioned Parquet output (`data/processed/`).
- **Load:** Incremental **`MERGE` upserts** and **watermarking** (`etl_watermarks`) in **DuckDB** (`data/warehouse/warehouse.duckdb`, v1.2.0 storage compatibility), plus `quarantine_tweets` and `etl_run_audit`.
- **Observability:** Structured JSON line logging (`data/warehouse/logs/etl.log`) and per-dataset lineage in `etl_run_audit`.
- **Analytics:** Curated Pharma reports (`share_of_voice.csv`, `monthly_trends.csv`, `top_kols.csv`, `top_keywords.csv`) and an interactive notebook (`notebooks/pharma_insights.ipynb`).

> See [guid.md](guid.md) for a step-by-step runbook, verification commands, sample outputs, and the purpose of each result.

## Repo layout
```text
src/etl_pipeline/
  config.py               # Pydantic settings (paths, pharma_tables, duckdb_path)
  cli.py                  # CLI (python -m etl_pipeline.cli --help)
  types/
    columns.py            # Col(StrEnum) column contract
  pipeline/
    profile.py            # Polars lazy profiler -> data/processed/profile_report.csv
    validation.py         # Pandera (Polars) schema checks
    transform.py          # Polars transforms, DLQ quarantine split -> Parquet + staging deltas
    load.py               # DuckDB incremental MERGE / full-refresh + SCD2 loader
  ops/
    watermark.py          # DuckDB etl_watermarks state & unchanged-file detection
    audit.py              # Structured JSON logging + DuckDB etl_run_audit lineage
    flow.py               # Optional Prefect flow with retries & logging
  analytics/
    reports.py            # Pharma KPI & KOL CSV report generator

notebooks/
  pharma_insights.ipynb  # Interactive DuckDB + Polars explorer

scripts/
  run_job.bat       # Windows Task Scheduler runner (.venv)

tests/
  test_validation.py
  test_incremental.py
  test_quarantine.py
  test_audit.py
```

## Quick start
```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -e .

# 1) Profile raw tables
python -m etl_pipeline.cli profile

# 2) Run incremental Validate -> Transform -> Load (or add --full-refresh)
python -m etl_pipeline.cli run

# 3) Generate Pharma analytics reports
python -m etl_pipeline.cli report
```

## Warehouse & Parquet outputs
- **Parquet (`data/processed/`):** `dim_dataset.parquet`, `dim_author.parquet`, `agg_daily_kpis.parquet`, `fact_tweets/dataset=<name>/part.parquet`, `quarantine/<dataset>_quarantine.parquet`
- **DuckDB (`data/warehouse/warehouse.duckdb`):** `dim_dataset`, `dim_author`, `fact_tweets`, `agg_daily_kpis`, `etl_watermarks`, `quarantine_tweets`, `etl_run_audit`
- **Reports (`data/processed/reports/`):** `share_of_voice.csv`, `monthly_trends.csv`, `top_kols.csv`, `top_keywords.csv`

## License
MIT
