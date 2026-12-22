-- Append staged quarantine Parquet batches into quarantine_tweets (param: glob).
INSERT INTO quarantine_tweets
SELECT * FROM read_parquet(?);
