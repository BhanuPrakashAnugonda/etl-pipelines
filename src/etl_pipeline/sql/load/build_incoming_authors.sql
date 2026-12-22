-- Stage unique canonical authors from source_table with MD5 attribute hash.
CREATE TEMP TABLE _incoming_authors AS
WITH ranked AS (
    SELECT DISTINCT ON (author_key)
        {author_cols_sql}
    FROM {source_table}
    ORDER BY author_key, followers_count DESC
)
SELECT
    *,
    md5(concat_ws(
        '|',
        coalesce(name, ''),
        coalesce(bio, ''),
        coalesce(cast(verified AS VARCHAR), ''),
        coalesce(location, ''),
        coalesce(cast(followers_count AS VARCHAR), ''),
        coalesce(cast(following_count AS VARCHAR), '')
    )) AS attr_hash
FROM ranked;
