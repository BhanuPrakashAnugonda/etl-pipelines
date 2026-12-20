# Data Engineering Column & Architecture Benchmarks and References

## Part 1: Column & Feature Selection Benchmark Checklist (Any Project)

### 1. Grain & Modeling Benchmarks
- **Define the grain first:** Every table must answer *"What does 1 row represent?"* before you pick a single column.
- **No `SELECT *` in production:** Explicitly list columns (`schema-on-write`) so upstream changes don't silently break downstream consumers.
- **Mandatory key & time triad:** Every fact/event table should have:
  1. **Primary / Dedup Key** (natural or surrogate hash)
  2. **Foreign Keys** (to join dimensions)
  3. **Two timestamps:** `event_time` (when it happened) + `ingested_at` (when your pipeline loaded it—essential for debugging & incremental watermarks).

### 2. Statistical & Quality Benchmarks (From Profiling)
- **Null-rate threshold:**
  - `0%` nulls → safe for **NOT NULL / required** contract.
  - `> 90–95%` nulls → candidate to **drop** unless it's a critical sparse signal (e.g., `refund_reason`).
- **Cardinality checks (`n_unique`):**
  - `n_unique == 1` (constant column) → **drop** (zero analytical value).
  - `n_unique == row_count` → **candidate Primary Key** (or high-cardinality free text/UUID; don't group-by or partition on it).
  - Low cardinality (`2–50` values) → **ideal for partitioning, clustering, or `GROUP BY` dimensions**.
- **Duplicate & Redundancy check:** Drop columns that are 1:1 transformations of another kept column (e.g., `raw_name` + `lowercase_name`).

### 3. Performance, Storage & Cost Benchmarks
- **Drop wide unused blobs:** Large JSON payloads, raw HTML, or OCR text bloat Parquet/warehouse storage and slow down scans—only keep them if a downstream consumer actually queries them.
- **Choose the smallest accurate type:** Use `Int32`/`Int16` instead of `Int64`, `Date` instead of `String`, and `Boolean` instead of `"True"/"False"` strings.
- **Partition on low-cardinality time/category keys:** Partition Parquet/lake tables by `date` (`year`/`month`) or `tenant`/`region`—never by `user_id` or `transaction_id`.

### 4. Security, Privacy & Compliance Benchmarks
- **Classify PII/PHI before ingestion:** Columns like `email`, `phone`, `ssn`, `ip_address`, `full_name`, `dob` must be **dropped**, **masked**, or **hashed** (`SHA-256` with salt) before reaching analytics/BI layers.
- **Never use sensitive PII as a join key** in the warehouse—generate a **surrogate key** instead.

### 5. Operational & Governance Benchmarks
- **Drop source-system noise:** Exclude internal scraper/app flags (`_airbyte_ab_id`, `process_id`, `row_version`) unless needed for CDC/lineage.
- **Explicit schema evolution policy:** Classify every incoming column as:
  - **Required** (missing/invalid → fail or route to **DLQ/Quarantine**)
  - **Optional** (missing → fill `NULL`)
  - **Ignored** (extra upstream columns don't enter the warehouse until explicitly approved)

> **Rule of thumb:** *Every column you keep must either **identify** a row, **join** a table, **filter/group** a query, **measure** a KPI, or **audit** the pipeline. If it does none of those five, drop it.*

---

## Part 2: Worldwide Industry Reference Standards

### 1. Kimball Dimensional Modeling (*The Data Warehouse Toolkit* — Ralph Kimball)
- **What it defines:** The 4-step design process (**Business Process → Declare Grain → Identify Dimensions → Identify Facts**), Star Schemas, Conformed Dimensions, and Slowly Changing Dimensions (SCD Type 1/2).
- **Used for:** Deciding which columns belong in `fact_*` (numeric measures + keys) vs. `dim_*` (descriptive attributes).
- **Reference:** https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/

### 2. Medallion Architecture (Bronze → Silver → Gold)
- **What it defines:** Organizing pipelines into **Bronze** (raw, append-only with ingestion metadata), **Silver** (validated, deduplicated, typed, quarantined), and **Gold** (business-ready star schemas & KPI aggregates).
- **Reference:** https://www.databricks.com/glossary/medallion-architecture

### 3. dbt Analytics Engineering Best Practices (Staging → Intermediate → Marts)
- **What it defines:** Explicit column selection (no `SELECT *`), 1:1 staging models for renaming/casting/filtering, mandatory `not_null` / `unique` / `relationships` tests, and source freshness checks.
- **Reference:** https://docs.getdbt.com/best-practices/how-we-structure-our-dbt-projects

### 4. DAMA-DMBOK (Data Management Body of Knowledge)
- **What it defines:** Enterprise governance standards for data quality dimensions (completeness, uniqueness, validity, timeliness), metadata/lineage, and PII/privacy classification.
- **Reference:** https://www.dama.org/cpages/body-of-knowledge
