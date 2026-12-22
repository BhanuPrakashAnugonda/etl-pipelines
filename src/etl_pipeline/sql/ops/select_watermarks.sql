-- Fetch all stored dataset watermarks for unchanged-file and delta checks.
SELECT
    dataset,
    file_name,
    file_size_bytes,
    file_mtime_ns,
    last_created_at,
    rows_processed
FROM etl_watermarks;
