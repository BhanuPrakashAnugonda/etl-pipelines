-- Top 100 verified or clinician/researcher KOLs ranked by authored engagement.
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
           '\b(md|phd|oncolog|hematolog|haematolog|physician|doctor|professor|clinician)\b'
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
GROUP BY
    k.author_key,
    k.canonical_username,
    k.username,
    k.name,
    k.verified,
    k.followers_count,
    k.location
ORDER BY total_engagement DESC, followers_count DESC
LIMIT 100;
