-- Check whether a table exists in the DuckDB catalog (param: table_name).
SELECT COUNT(*)
FROM information_schema.tables
WHERE table_name = ?;
