-- Health checks to run after the first runs and then daily.

-- 1. Feed health over the last 24 hours: which feeds fail?
SELECT source_id, feed_url,
       count(*)                                          AS runs,
       sum(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)    AS ok_runs,
       sum(CASE WHEN status = 'not_modified' THEN 1 ELSE 0 END) AS not_modified,
       sum(CASE WHEN status IN ('error', 'parse_problem') THEN 1 ELSE 0 END) AS failed,
       sum(items_new)                                    AS new_items,
       max_by(error, started_at)                         AS last_error
FROM gcp.bronze.feed_runs
WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY ALL
ORDER BY failed DESC, new_items;

-- 2. Articles per outlet per day (should be stable; a drop to 0 = broken feed).
SELECT a.published_date, s.name, s.leaning_draft, count(*) AS articles
FROM gcp.silver.articles a
JOIN gcp.ref.sources s USING (source_id)
WHERE a.published_date >= current_date() - INTERVAL 7 DAYS
GROUP BY ALL
ORDER BY a.published_date DESC, articles DESC;

-- 3. Duplicates that slipped through (same URL, different item_id).
SELECT url, count(DISTINCT item_id) AS ids
FROM gcp.silver.articles
GROUP BY url
HAVING ids > 1
ORDER BY ids DESC
LIMIT 50;

-- 4. Publishing delay: minutes between published_at and when we saw it.
SELECT source_id,
       percentile(timestampdiff(MINUTE, published_at, fetched_at), 0.5) AS median_delay_min,
       percentile(timestampdiff(MINUTE, published_at, fetched_at), 0.9) AS p90_delay_min
FROM gcp.silver.articles
WHERE fetched_at >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY source_id
ORDER BY median_delay_min DESC;
