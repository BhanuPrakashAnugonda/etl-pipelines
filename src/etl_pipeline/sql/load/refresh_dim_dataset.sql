-- Recompute dim_dataset summary for a single dataset (param: dataset).
INSERT INTO dim_dataset
SELECT
    dataset,
    COUNT(*) AS row_count,
    COUNT(DISTINCT author_key) AS unique_authors,
    MIN(tweet_date) AS min_date,
    MAX(tweet_date) AS max_date
FROM fact_tweets
WHERE dataset = ?
GROUP BY dataset;
