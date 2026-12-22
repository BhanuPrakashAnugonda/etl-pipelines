import pandera.errors
import polars as pl
import pytest

from etl_pipeline.pipeline.validation import TweetsCoreSchema


def _sample_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "date": ["2024-11-14T17:31:35.000Z"],
            "tweet_id": ["1857111111111111111"],
            "author_id": ["42"],
            "username": ["oncology_md"],
            "tweet_text": ["New clinical trial update at ASH24"],
            "likes_count": [12],
            "retweet_count": [3],
            "reply_count": [1],
            "quote_count": [0],
            "views_count": [450],
            "followers_count": [1200],
            "verified": ["True"],
            "tweet_type": ["original"],
        }
    )


def test_tweets_core_schema_valid() -> None:
    validated = TweetsCoreSchema.validate(_sample_df(), lazy=True)
    assert validated.height == 1


def test_tweets_core_schema_rejects_negative_likes() -> None:
    bad = _sample_df().with_columns(pl.lit(-5).alias("likes_count"))
    with pytest.raises(pandera.errors.SchemaErrors):
        TweetsCoreSchema.validate(bad, lazy=True)
