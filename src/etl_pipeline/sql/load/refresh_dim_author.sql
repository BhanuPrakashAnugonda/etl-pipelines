-- Materialize current active author snapshot (dim_author) from dim_author_scd2.
CREATE OR REPLACE TABLE dim_author AS
SELECT {author_cols_sql}
FROM dim_author_scd2
WHERE is_current = TRUE;
