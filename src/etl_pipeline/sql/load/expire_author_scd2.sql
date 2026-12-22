-- Expire current dim_author_scd2 rows whose attr_hash changed (param: effective_ts).
UPDATE dim_author_scd2 AS t
SET valid_to = ?, is_current = FALSE
FROM _incoming_authors AS s
WHERE t.author_key = s.author_key
  AND t.is_current = TRUE
  AND t.attr_hash <> s.attr_hash;
