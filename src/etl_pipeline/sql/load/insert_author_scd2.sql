-- Insert new authors and new versions of changed authors into dim_author_scd2 (param: effective_ts).
INSERT INTO dim_author_scd2
SELECT s.*, ?, NULL, TRUE
FROM _incoming_authors AS s
LEFT JOIN dim_author_scd2 AS t
  ON s.author_key = t.author_key AND t.is_current = TRUE
WHERE t.author_key IS NULL;
