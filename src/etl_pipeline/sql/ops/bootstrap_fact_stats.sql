-- Aggregate max created_at and row counts from fact_tweets to seed watermarks.
SELECT
    dataset,
    MAX(created_at),
    COUNT(*)
FROM fact_tweets
GROUP BY dataset;
