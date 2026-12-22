-- Load multiple Parquet files by column name into a temp staging table (param: glob).
CREATE TEMP TABLE {table_name} AS
SELECT * FROM read_parquet(?, union_by_name=true);
