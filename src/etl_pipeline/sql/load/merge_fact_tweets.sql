-- Upsert incremental delta batch into fact_tweets on (dataset, tweet_id).
MERGE INTO fact_tweets AS t
USING _delta AS s
ON t.dataset = s.dataset AND t.tweet_id = s.tweet_id
WHEN MATCHED THEN UPDATE SET {fact_update_sets}
WHEN NOT MATCHED THEN INSERT ({fact_insert_cols}) VALUES ({fact_insert_vals});
