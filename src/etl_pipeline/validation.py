"""
validation.py
-------------
Data quality checks using **Pandera (Polars)**. We validate the core social-listening
columns across configured raw CSVs before transforming/loading.
"""
from __future__ import annotations

from pathlib import Path

import pandera.polars as pa
import polars as pl
from pandera.typing.polars import Series

from .config import settings
from .watermark import is_unchanged, load_watermarks

REQUIRED_COLUMNS = [
    "date",
    "tweet_id",
    "author_id",
    "username",
    "tweet_text",
    "likes_count",
    "retweet_count",
    "reply_count",
    "quote_count",
    "views_count",
    "followers_count",
    "verified",
    "tweet_type",
]


class TweetsCoreSchema(pa.DataFrameModel):
    date: Series[str] = pa.Field(str_length={"min_value": 10})
    tweet_id: Series[str] = pa.Field(coerce=True)
    author_id: Series[str] = pa.Field(coerce=True)
    username: Series[str] = pa.Field(nullable=True, coerce=True)
    tweet_text: Series[str] = pa.Field(coerce=True)
    likes_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    retweet_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    reply_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    quote_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    views_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    followers_count: Series[float] = pa.Field(ge=0, nullable=True, coerce=True)
    verified: Series[str] = pa.Field(nullable=True, coerce=True)
    tweet_type: Series[str] = pa.Field(nullable=True, coerce=True)

    class Config:
        coerce = True


RAW: Path = settings.data_raw


def validate_raw(
    tables: list[str] | None = None,
    raw_dir: Path | None = None,
    duckdb_path: Path | None = None,
    full_refresh: bool = False,
) -> None:
    """Validate core schema across configured CSVs, skipping unchanged files unless full_refresh=True."""
    src_dir = raw_dir or RAW
    target_tables = tables if tables is not None else settings.pharma_tables
    watermarks = {} if full_refresh else load_watermarks(src_dir, target_tables, duckdb_path)

    for name in target_tables:
        path = src_dir / name
        if not path.exists():
            raise FileNotFoundError(f"Missing raw CSV: {path}")

        if not full_refresh and is_unchanged(path, watermarks.get(path.stem)):
            print(f"[SKIP validate] {name} (unchanged)")
            continue

        lf = pl.scan_csv(
            path,
            infer_schema_length=1000,
            ignore_errors=True,
            try_parse_dates=False,
        ).select(REQUIRED_COLUMNS)
        TweetsCoreSchema.validate(lf, lazy=True)
