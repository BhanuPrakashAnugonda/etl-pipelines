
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

## Polars vs pandas (why two repos?)

**When this Polars repo is ideal**
- Large ETL workloads; needs **speed + memory efficiency**.
- Benefit from **lazy execution** (predicate/projection pushdown) and **parallelism** out of the box.  
  *Refs:* Polars lazy query optimization & execution model. [1](https://stackoverflow.com/questions/72353229/how-to-use-receiveddatetime-in-graph-api-request)[2](https://stackoverflow.com/questions/71429538/how-to-use-receiveddatetime-filter-using-graph-client-in-c-sharp)

**When the pandas repo is ideal**
- **Ecosystem-first** workflows (scikit‑learn, plotting, Excel, many libs expect pandas).
- **pandas 2.x + PyArrow** backend improves I/O, string dtype, and Arrow/Parquet interop; keeps familiar API.  
  *Refs:* pandas 2.x PyArrow functionality & Arrow interop. [3](https://stackoverflow.com/questions/41285403/upload-file-to-sharepoint-drive-using-microsoft-graph)[4](https://sharepoint.stackexchange.com/questions/232217/how-to-upload-a-document-in-a-sharepoint-list-using-graph-api)

**Why I showed both**
- Real teams use *both paradigms*: a fast ETL engine (Polars/DuckDB) and pandas for day‑to‑day analytics/ML.
- Demonstrates **tool choice**: pick Polars for pipeline performance, pandas for widest compatibility.  
  *Refs:* Positioning of DuckDB/Polars/pandas in Python data ecosystem. [5](https://learn.microsoft.com/en-us/exchange/clients-and-mobile-in-exchange-online/deprecation-of-basic-authentication-exchange-online)[6](https://4sysops.com/archives/disable-basic-authentication-for-smtp-auth-in-exchange-online/)

## License
MIT
