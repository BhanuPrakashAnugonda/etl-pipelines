-- Top 50 query keywords ranked by tweet volume and engagement.
SELECT
    dataset,
    tweet_pull_query_keyword AS keyword,
    COUNT(*) AS tweet_count,
    SUM(CASE WHEN tweet_type = 'original' THEN 1 ELSE 0 END) AS original_tweets,
    SUM(views_count) AS total_views,
    SUM(total_engagement) AS total_engagement
FROM fact_tweets
WHERE tweet_pull_query_keyword IS NOT NULL
  AND trim(tweet_pull_query_keyword) <> ''
GROUP BY dataset, tweet_pull_query_keyword
ORDER BY tweet_count DESC
LIMIT 50;
