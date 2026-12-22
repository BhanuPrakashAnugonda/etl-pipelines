-- Monthly tweet volume, views, and engagement trends per dataset.
SELECT
    dataset,
    year,
    month,
    COUNT(*) AS tweet_count,
    SUM(CASE WHEN tweet_type = 'original' THEN 1 ELSE 0 END) AS original_tweets,
    SUM(views_count) AS total_views,
    SUM(total_engagement) AS total_engagement
FROM fact_tweets
WHERE year IS NOT NULL AND month IS NOT NULL
GROUP BY dataset, year, month
ORDER BY dataset, year, month;
