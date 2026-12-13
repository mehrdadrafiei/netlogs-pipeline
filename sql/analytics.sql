-- =============================================================================
-- analytics.sql : analytical queries on mart_daily_network_stats
--
-- Three independent read-only queries, separated by semicolons.
-- =============================================================================


-- Query 1: top 5 error sources.
-- Ties are common (many IPs have the same error count), so src_ip breaks them to keep the
-- result deterministic. IPs with no error events are not error sources and are excluded.
-- src_ip is compared with the C collation so the answer is the same on every database.
-- A locale collation ignores dots and would put 10.0.101.66 before 1.143.79.174.
SELECT src_ip,
       sum(error_events)::bigint AS total_error_events
FROM mart_daily_network_stats
GROUP BY src_ip
HAVING sum(error_events) > 0
ORDER BY total_error_events DESC, src_ip COLLATE "C" ASC
LIMIT 5;


-- Query 2: daily traffic ranking.
-- RANK() gives IPs with equal total_bytes on the same day the same rank, and skips the next
-- rank(s) as usual. The final ORDER BY only makes the output order stable, and it uses the
-- C collation for src_ip for the same reason as in Query 1.
SELECT event_date,
       src_ip,
       total_bytes,
       RANK() OVER (PARTITION BY event_date ORDER BY total_bytes DESC) AS daily_rank
FROM mart_daily_network_stats
ORDER BY event_date, daily_rank, src_ip COLLATE "C";


-- Query 3 (bonus): 7-day moving average of daily event counts.
-- daily_events sums total_events across all IPs for each date. A calendar spine from the first
-- to the last mart date makes days without events count as 0, so the average is a true 7-calendar-day
-- average and not an average over only the days that happen to have data.
-- The window is RANGE over dates, so it always means "this day and the 6 days before it",
-- regardless of gaps. The first 6 days of the series have fewer than 7 days available, so the
-- average is taken over what exists, and window_days shows how many days it covers.
WITH daily AS (
    SELECT event_date, sum(total_events) AS daily_events
    FROM mart_daily_network_stats
    GROUP BY event_date
),
spine AS (
    SELECT d::date AS event_date
    FROM generate_series((SELECT min(event_date)::timestamp FROM daily),
                         (SELECT max(event_date)::timestamp FROM daily),
                         interval '1 day') AS d
)
SELECT s.event_date,
       COALESCE(d.daily_events, 0)::bigint                                  AS daily_events,
       round(avg(COALESCE(d.daily_events, 0)) OVER w, 2)                    AS ma7_events,
       count(*) OVER w                                                      AS window_days
FROM spine s
LEFT JOIN daily d USING (event_date)
WINDOW w AS (ORDER BY s.event_date
             RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW)
ORDER BY s.event_date;