# ETL Pipeline Runbook & Verification Guide

This guide covers every stage of the pipeline:
1. **Run commands** for each step
2. **Files to check** and **sample data results**
3. **Purpose** of each output and table

> Activate your virtual environment first:
> ```powershell
> .venv\Scripts\activate
> ```

---

## Step 1: Profile (`profile`)

### 1. Run Command
```powershell
python -m etl_pipeline.cli profile
```

### 2. Files & Sample Result
- **File to check:** `data/processed/profile_report.csv`
- **Sample result:**
  ```csv
  table,size_mb,columns,rows,unique_tweet_ids,unique_authors,min_date,max_date,null_tweet_text
  amgen_products.csv,30.35,29,33792,33792,33792,2015-01-01T23:36:04.000Z,2024-11-14T23:02:31.000Z,0
  eisai_bla.csv,0.32,30,350,50,50,2024-11-14T17:31:35.000Z,2024-11-14T23:55:22.000Z,0
  tki_drug_class.csv,577.69,33,633280,633280,633280,2021-06-26T08:36:38.000Z,2025-09-16T23:52:08.000Z,0
  ```

### 3. Purpose
- Inspects raw CSVs lazily with Polars **before** running validation or loading.
- Reveals **schema drift** (`29` to `35` columns), **duplicate rows** (`eisai_bla.csv` has `350` rows for `50` unique `tweet_id`s), **null counts**, and **date ranges** so transformation rules are grounded in real data.

---

## Step 2: Validate (`validate`)

### 1. Run Command
```powershell
# Incremental (skips unchanged CSVs using etl_watermarks)
python -m etl_pipeline.cli validate

# Force validation of all configured CSVs
python -m etl_pipeline.cli validate --full-refresh
```

### 2. Files & Sample Result
- **Module:** `src/etl_pipeline/validation.py` (`TweetsCoreSchema`)
- **Sample console output:**
  - When unchanged: `[SKIP validate] amgen_products.csv (unchanged)`
  - When valid: `Validating raw data…` → `Done.` (exit code `0`)

### 3. Purpose
- Enforces core contract checks (`REQUIRED_COLUMNS`, date length `>= 10`, non-negative counts for `likes_count`, `retweet_count`, `reply_count`, `quote_count`, `views_count`, `followers_count`) via **Pandera (Polars)** before transforming data.

---

## Step 3: Transform (`transform`)

### 1. Run Command
```powershell
# Incremental (processes only changed files & rows > last_created_at)
python -m etl_pipeline.cli transform

# Full rebuild from scratch
python -m etl_pipeline.cli transform --full-refresh
```

### 2. Files & Sample Result
- **Files to check under `data/processed/`:**
  - `fact_tweets/dataset=<name>/part.parquet` (partitioned fact files)
  - `staging/<dataset>_delta.parquet` and `staging/manifest.parquet` (incremental batches)
  - `staging/audit.parquet` (transform timing & row counts)
  - `quarantine/<dataset>_quarantine.parquet` (created when invalid rows are found)
  - On `--full-refresh`: `dim_dataset.parquet`, `dim_author.parquet`, `agg_daily_kpis.parquet`
- **Sample console output:**
  ```text
  [DELTA] amgen_products.csv: 33,792 new/updated rows
  [QUARANTINE] mixed.csv: 3 bad rows routed to DLQ
  [SKIP transform] tki_drug_class.csv (unchanged)
  ```

### 3. Purpose
- Aligns 29–35 column variants into one canonical schema.
- Parses ISO timestamps (`created_at`, `tweet_date`, `year`, `month`) and computes `total_engagement`.
- Deduplicates `(dataset, tweet_id)`.
- Routes bad records (`missing_tweet_id`, `missing_author_id`, `missing_tweet_text`, `invalid_date`, `negative_metric`) to **Quarantine (DLQ)** instead of crashing the batch or silently dropping rows.

---

## Step 4: Load (`load`)

### 1. Run Command
```powershell
# Incremental MERGE upsert into DuckDB
python -m etl_pipeline.cli load

# Full rebuild of DuckDB tables
python -m etl_pipeline.cli load --full-refresh
```

### 2. Files & Sample Result
- **Files to check:**
  - `data/warehouse/warehouse.duckdb`
  - `data/warehouse/logs/etl.log` (JSON lines)
- **Verify tables in Python:**
  ```powershell
  python -c "import duckdb, polars as pl; con = duckdb.connect('data/warehouse/warehouse.duckdb', read_only=True); print(pl.from_arrow(con.sql('SELECT * FROM dim_dataset ORDER BY row_count DESC').to_arrow_table()))"
  ```
- **Observed table counts (9 Pharma tables):**
  - `dim_dataset`: `9` rows
  - `dim_author`: `1,410,396` rows
  - `fact_tweets`: `1,458,455` rows
  - `agg_daily_kpis`: `13,222` rows
  - `etl_watermarks`, `quarantine_tweets`, `etl_run_audit`: operational state, DLQ, and audit tables
- **Sample `etl.log` line:**
  ```json
  {"timestamp": "2026-12-19T16:40:28+00:00", "run_id": "a1b2c3d4e5f6", "stage": "load", "event": "dataset_loaded", "dataset": "sample", "rows_valid": 1, "rows_quarantined": 0, "duration_ms": 42}
  ```

### 3. Purpose
- **`fact_tweets`, `dim_author`, `dim_dataset`, `agg_daily_kpis`:** Analytical star schema for fast SQL queries without scanning raw CSVs.
- **`etl_watermarks`:** Tracks `file_size_bytes`, `file_mtime_ns`, and `last_created_at` so unchanged files are skipped and only new rows are merged.
- **`quarantine_tweets`:** SQL-queryable DLQ table for inspecting rejected rows and failure reasons.
- **`etl_run_audit` + `etl.log`:** End-to-end lineage (`run_id`, `source_file`, `rows_read`, `rows_valid`, `rows_quarantined`, `duration_ms`).

---

## Step 5: Combined Run (`run`) & Orchestration (`flow`)

### 1. Run Command
```powershell
# Recommended daily command (Validate -> Transform -> Load, incremental)
python -m etl_pipeline.cli run

# Full rebuild
python -m etl_pipeline.cli run --full-refresh

# Optional Prefect flow
python -m etl_pipeline.cli flow
```

### 2. Purpose
- `run` executes `validate` → `transform` → `load` under a single shared `run_id` for unified audit/lineage tracking.
- `scripts/run_job.bat` wraps `cli run` for Windows Task Scheduler (cron equivalent).

---

## Step 6: Analytics Reports (`report`) & Notebook

### 1. Run Command
```powershell
python -m etl_pipeline.cli report
```

### 2. Files & Sample Result (`data/processed/reports/`)
- **`share_of_voice.csv`** (`9` rows) — Sample:
  ```csv
  dataset,total_tweets,original_tweets,retweets,replies,quotes,unique_authors,total_views,total_likes,total_retweets,avg_engagement
  tki_drug_class,633280,145556,397137,79147,11440,633280,265492386,2256154,389966203,619.75
  pfizer_products,301502,24851,245695,28338,2618,301502,30962122,784369,1271215706,4219.18
  ```
- **`monthly_trends.csv`** (`486` rows) — Monthly volume, views, and engagement per dataset.
- **`top_kols.csv`** (`100` rows) — Top verified and clinician/researcher-bio authors ranked by engagement.
- **`top_keywords.csv`** (`41` rows) — Top drug/congress keywords (`PRMT5`, `Inotuzumab`, `Fidanacogene`, `Marstacimab`, `Abecma`, etc.).
- **Interactive Notebook:** Open `notebooks/pharma_insights.ipynb` in VS Code with the `.venv` kernel.

### 3. Purpose
- Converts the warehouse into ready-to-use Pharma business intelligence: brand/congress share of voice, time-series trends, Key Opinion Leader (KOL) rankings, and drug/topic keyword performance.

---

## Step 7: Automated Tests

### 1. Run Command
```powershell
python -c "import tempfile, pathlib; from tests.test_audit import test_structured_logging_and_run_audit; from tests.test_quarantine import test_quarantine_routes_bad_rows_and_loads_valid; from tests.test_incremental import test_incremental_watermark_and_merge; d1,d2,d3 = tempfile.TemporaryDirectory(), tempfile.TemporaryDirectory(), tempfile.TemporaryDirectory(); test_structured_logging_and_run_audit(pathlib.Path(d1.name)); test_quarantine_routes_bad_rows_and_loads_valid(pathlib.Path(d2.name)); test_incremental_watermark_and_merge(pathlib.Path(d3.name)); [d.cleanup() for d in (d1,d2,d3)]; print('All tests passed')"
```
*(Or `pytest -v` once `pytest` is installed in `.venv`.)*

### 2. Purpose
- Verifies incremental watermarking & `MERGE` upserts, DLQ quarantine routing, and structured logging / `etl_run_audit` lineage in isolated temporary directories without touching production data.
