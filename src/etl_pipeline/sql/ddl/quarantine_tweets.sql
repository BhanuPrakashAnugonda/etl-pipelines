-- DDL for Dead-Letter Queue (DLQ) table storing rejected raw records.
CREATE TABLE IF NOT EXISTS quarantine_tweets (
    dataset VARCHAR,
    tweet_id VARCHAR,
    author_id VARCHAR,
    raw_date VARCHAR,
    tweet_text VARCHAR,
    quarantine_reason VARCHAR,
    quarantined_at TIMESTAMP
);
