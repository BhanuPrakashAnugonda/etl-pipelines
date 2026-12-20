"""
analytics.py
------------
Generate curated Pharma social-listening analytics reports from DuckDB
(`share_of_voice`, `monthly_trends`, `top_kols`, and `top_keywords`) into
`data/processed/reports/`.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import polars as pl

from .config import settings


def generate_reports(
    out_dir: Path | None = None,
    duckdb_path: Path | None = None,
) -> dict[str, pl.DataFrame]:
    """Run Pharma analytics queries against DuckDB and save CSV reports."""
    reports_dir = out_dir or (settings.data_processed / "reports")
    reports_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(duckdb_path or settings.duckdb_path), read_only=True)
    try:
        queries: dict[str, str] = {
            "share_of_voice": """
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
                ORDER BY total_tweets DESC
            """,
            "monthly_trends": """
                SELECT
                    dataset,
                    year,
                    month,
                    COUNT(*) AS tweet_count,
                    SUM(CASE WHEN tweet_type = 'original' THEN 1 ELSE 0 END) AS original_tweets,
                    SUM(views_count) AS total_views,
                    SUM(total_engagement) AS total_engagement
                FROM fact_tweets
                WHERE year IS NOT NULL AND month IS NOT NULL
                GROUP BY dataset, year, month
                ORDER BY dataset, year, month
            """,
            "top_kols": """
                WITH kol_authors AS (
                    SELECT
                        author_key,
                        canonical_username,
                        username,
                        name,
                        verified,
                        followers_count,
                        location,
                        bio
                    FROM dim_author
                    WHERE verified = TRUE
                       OR regexp_matches(
                           lower(coalesce(bio, '')),
                           '\\b(md|phd|oncolog|hematolog|haematolog|physician|doctor|professor|clinician)\\b'
                       )
                )
                SELECT
                    k.author_key,
                    k.canonical_username,
                    k.username,
                    k.name,
                    k.verified,
                    k.followers_count,
                    k.location,
                    COUNT(*) AS authored_tweets,
                    COUNT(DISTINCT f.dataset) AS datasets_covered,
                    SUM(f.views_count) AS total_views,
                    SUM(f.total_engagement) AS total_engagement,
                    ROUND(AVG(f.total_engagement), 2) AS avg_engagement
                FROM fact_tweets f
                JOIN kol_authors k ON f.author_key = k.author_key
                WHERE f.tweet_type IN ('original', 'reply', 'quote')
                GROUP BY k.author_key, k.canonical_username, k.username, k.name, k.verified, k.followers_count, k.location
                ORDER BY total_engagement DESC, followers_count DESC
                LIMIT 100
            """,
            "top_keywords": """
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
                LIMIT 50
            """,
        }

        results: dict[str, pl.DataFrame] = {}
        for name, sql in queries.items():
            df = pl.from_arrow(con.sql(sql).to_arrow_table())
            df.write_csv(reports_dir / f"{name}.csv")
            results[name] = df
            print(f"Saved {name}.csv ({df.height} rows)")

        return results
    finally:
        con.close()
