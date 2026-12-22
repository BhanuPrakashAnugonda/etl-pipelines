-- Build full dim_dataset summary table from fact_tweets.
CREATE TABLE dim_dataset AS
SELECT
    dataset,
    COUNT(*) AS row_count,
    COUNT(DISTINCT author_key) AS unique_authors,
    MIN(tweet_date) AS min_date,
    MAX(tweet_date) AS max_date
FROM fact_tweets
GROUP BY dataset;
