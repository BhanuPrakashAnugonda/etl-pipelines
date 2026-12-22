-- DDL for SCD Type 2 author history table (dim_author_scd2).
CREATE TABLE IF NOT EXISTS dim_author_scd2 (
    author_key VARCHAR,
    author_id VARCHAR,
    canonical_username VARCHAR,
    username VARCHAR,
    name VARCHAR,
    bio VARCHAR,
    verified BOOLEAN,
    location VARCHAR,
    followers_count BIGINT,
    following_count BIGINT,
    attr_hash VARCHAR,
    valid_from TIMESTAMP,
    valid_to TIMESTAMP,
    is_current BOOLEAN
);
