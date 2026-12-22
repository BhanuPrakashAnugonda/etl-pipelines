-- Count total loaded rows in fact_tweets for a given dataset (param: dataset).
SELECT COUNT(*)
FROM fact_tweets
WHERE dataset = ?;
