-- Build full fact_tweets table from Hive-partitioned Parquet files (param: glob).
CREATE TABLE fact_tweets AS
SELECT {fact_select}
FROM read_parquet(?, hive_partitioning=true, union_by_name=true);
