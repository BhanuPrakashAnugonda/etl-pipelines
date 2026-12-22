-- Delete existing rows for a single dataset before rollup refresh (param: dataset).
DELETE FROM {table_name}
WHERE dataset = ?;
