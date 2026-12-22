-- Brand and congress share-of-voice summary across all datasets.
SELECT
    dataset,
    COUNT(*) AS total_tweets,
    SUM(CASE WHEN tweet_type = 'original' THEN 1 ELSE 0 END) AS original_tweets,
    SUM(CASE WHEN tweet_type = 'retweet' THEN 1 ELSE 0 END) AS retweets,
    SUM(CASE WHEN tweet_type = 'reply' THEN 1 ELSE 0 END) AS replies,
    SUM(CASE WHEN tweet_type = 'quote' THEN 1 ELSE 0 END) AS quotes,
    COUNT(DISTINCT author_key) AS unique_authors,
    SUM(views_count) AS total_views,
    SUM(likes_count) AS total_likes,
    SUM(retweet_count) AS total_retweets,
    ROUND(AVG(total_engagement), 2) AS avg_engagement
FROM fact_tweets
GROUP BY dataset
ORDER BY total_tweets DESC;
