-- ============================================================
-- sql/04_summing_mergetree.sql
-- SummingMergeTree — Automatic Pre-Aggregation Engine
-- ============================================================
--
-- THE PROBLEM IT SOLVES:
--   Your dashboard queries "total revenue by zone per day" 10,000 times/day.
--   Scanning millions of raw trip rows every time is expensive.
--   SummingMergeTree pre-sums during background merges, so your query
--   reads a tiny fraction of data.
--
-- HOW SummingMergeTree WORKS:
--   - You define the "grouping key" via ORDER BY
--   - Any numeric column NOT in ORDER BY gets automatically SUMMED
--     during background merge when rows share the same ORDER BY key
--   - After merge, one row per (date, zone) with accumulated sums
--
-- THE CATCH — Same "eventually consistent" issue:
--   Between merges, you may have multiple rows per (date, zone).
--   ALWAYS wrap numeric columns in sum() in your SELECT query.
--   Never trust the raw row values.
--
-- WHEN TO USE IT:
--   ✓ Real-time revenue dashboards
--   ✓ Event count aggregations
--   ✓ Metric rollups (requests per minute → per hour → per day)
--   ✗ NOT when you need average, count distinct, or percentiles
--     (use AggregatingMergeTree for those)
--   ✗ NOT when you need row-level data after aggregation
-- ============================================================

USE nyc_taxi;

DROP TABLE IF EXISTS daily_zone_revenue;

CREATE TABLE nyc_taxi.daily_zone_revenue
(
    -- ── GROUPING KEY (ORDER BY columns) ──────────────────
    -- These define "what to sum over". All rows with the same
    -- (trip_date, pu_location_id) will be merged into one row.
    trip_date               Date,                       -- Daily granularity
    pu_location_id          UInt16,                     -- Pickup zone

    -- ── SUMMED COLUMNS ───────────────────────────────────
    -- These are automatically summed during merge.
    -- Column names are intentional: "total" signals they're accumulators.
    trip_count              UInt64,                     -- Count of trips
    passenger_count_total   UInt64,                     -- Total passengers
    fare_amount_total       Decimal(15, 2),             -- Total fares
    tip_amount_total        Decimal(15, 2),             -- Total tips
    total_amount_total      Decimal(15, 2),             -- Total revenue
    trip_distance_total     Float64                     -- Total distance
)
ENGINE = SummingMergeTree()
-- Specify which columns to sum (optional — by default, ALL numeric cols not in ORDER BY)
-- Being explicit is better practice for clarity.
-- SummingMergeTree((trip_count, passenger_count_total, fare_amount_total, ...))

PARTITION BY toYYYYMM(trip_date)

-- ORDER BY = the aggregation key (like GROUP BY in SQL)
ORDER BY (trip_date, pu_location_id)

SETTINGS index_granularity = 8192;


-- ============================================================
-- POPULATE from raw table
-- In production, this is done by a Materialized View (see 06)
-- ============================================================
INSERT INTO nyc_taxi.daily_zone_revenue
SELECT
    toDate(tpep_pickup_datetime)    AS trip_date,
    pu_location_id,
    count()                         AS trip_count,
    sum(assumeNotNull(passenger_count))  AS passenger_count_total,
    sum(fare_amount)                AS fare_amount_total,
    sum(tip_amount)                 AS tip_amount_total,
    sum(total_amount)               AS total_amount_total,
    sum(trip_distance)              AS trip_distance_total
FROM nyc_taxi.yellow_trips_raw
GROUP BY trip_date, pu_location_id;


-- ============================================================
-- QUERY PATTERN — ALWAYS use sum() wrapper
-- Even after merge, always wrap in sum() to handle pre-merge state.
-- ============================================================

-- Top 10 most profitable pickup zones in December 2025
SELECT
    pu_location_id,
    sum(trip_count)             AS total_trips,
    sum(fare_amount_total)      AS total_fares,
    sum(tip_amount_total)       AS total_tips,
    round(sum(tip_amount_total) / sum(fare_amount_total) * 100, 2) AS tip_pct
FROM nyc_taxi.daily_zone_revenue
WHERE trip_date BETWEEN '2025-12-01' AND '2025-12-31'
GROUP BY pu_location_id
ORDER BY total_fares DESC
LIMIT 10;


-- Average daily revenue per zone (requires careful division)
SELECT
    pu_location_id,
    count(DISTINCT trip_date)   AS active_days,
    sum(trip_count)             AS total_trips,
    round(sum(total_amount_total) / count(DISTINCT trip_date), 2) AS avg_daily_revenue
FROM nyc_taxi.daily_zone_revenue
WHERE toYYYYMM(trip_date) IN (202512, 202601)
GROUP BY pu_location_id
HAVING active_days >= 20
ORDER BY avg_daily_revenue DESC
LIMIT 20;


-- ============================================================
-- INSPECT: Storage savings vs raw table
-- ============================================================
SELECT
    table,
    formatReadableSize(sum(bytes_on_disk)) AS disk_size,
    sum(rows)                               AS row_count,
    formatReadableSize(sum(bytes_on_disk) / sum(rows)) AS bytes_per_row
FROM system.parts
WHERE database = 'nyc_taxi'
  AND table IN ('yellow_trips_raw', 'daily_zone_revenue')
  AND active = 1
GROUP BY table;
