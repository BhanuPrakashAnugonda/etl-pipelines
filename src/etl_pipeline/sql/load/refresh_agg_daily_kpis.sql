-- Recompute agg_daily_kpis for a single dataset (param: dataset).
INSERT INTO agg_daily_kpis
SELECT
    dataset,
    tweet_date,
    COUNT(*) AS tweet_count,
    COUNT(DISTINCT author_key) AS unique_authors,
    SUM(likes_count) AS total_likes,
    SUM(retweet_count) AS total_retweets,
    SUM(reply_count) AS total_replies,
    SUM(quote_count) AS total_quotes,
    SUM(views_count) AS total_views,
    ROUND(AVG(total_engagement), 2) AS avg_engagement
FROM fact_tweets
WHERE dataset = ?
GROUP BY dataset, tweet_date
ORDER BY tweet_date;
