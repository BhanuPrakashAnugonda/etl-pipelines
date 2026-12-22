-- Load a single Parquet file into a temporary DuckDB staging table (param: path).
CREATE TEMP TABLE {table_name} AS
SELECT * FROM read_parquet(?);
