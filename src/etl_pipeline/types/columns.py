"""
columns.py
----------
Centralized column-name contract (`StrEnum`) shared across profiling,
validation, transformation, and loading so column names are defined once.
"""
from __future__ import annotations

from enum import StrEnum


class Col(StrEnum):
    # Raw & core identity / time
    DATE = "date"
    RAW_DATE = "raw_date"
    TWEET_ID = "tweet_id"
    AUTHOR_ID = "author_id"
    AUTHOR_KEY = "author_key"
    DATASET = "dataset"
    CREATED_AT = "created_at"
    TWEET_DATE = "tweet_date"
    YEAR = "year"
    MONTH = "month"

    # Author attributes
    CANONICAL_USERNAME = "canonical_username"
    USERNAME = "username"
    NAME = "name"
    BIO = "bio"
    VERIFIED = "verified"
    LOCATION = "location"
    FOLLOWERS_COUNT = "followers_count"
    FOLLOWING_COUNT = "following_count"

    # Tweet content & metadata
    TWEET_TYPE = "tweet_type"
    TWEET_PULL_QUERY_KEYWORD = "tweet_pull_query_keyword"
    TWEET_TEXT = "tweet_text"
    CLEAN_TWEET = "clean_tweet"
    HASHTAG = "hashtag"
    MENTIONS = "mentions"
    IMAGE_TEXT = "image_text"

    # Engagement metrics
    LIKES_COUNT = "likes_count"
    RETWEET_COUNT = "retweet_count"
    REPLY_COUNT = "reply_count"
    QUOTE_COUNT = "quote_count"
    VIEWS_COUNT = "views_count"
    TOTAL_ENGAGEMENT = "total_engagement"

    # Quarantine & audit
    QUARANTINE_REASON = "quarantine_reason"
    QUARANTINED_AT = "quarantined_at"
