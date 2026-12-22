-- Insert a single stage/dataset execution record into etl_run_audit.
INSERT INTO etl_run_audit (
    run_id,
    stage,
    dataset,
    source_file,
    status,
    rows_read,
    rows_valid,
    rows_quarantined,
    started_at,
    finished_at,
    duration_ms,
    error_message
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
