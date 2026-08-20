-- ============================================================
-- sql/07_explain_queries.sql
-- EXPLAIN Workshop — Reading ClickHouse's Query Planner
-- ============================================================
--
-- ClickHouse offers 4 levels of EXPLAIN:
--
--   EXPLAIN SYNTAX    — Shows normalized/optimized SQL (AST)
--   EXPLAIN PLAN      — Logical query plan (what steps will execute)
--   EXPLAIN PIPELINE  — Physical execution plan (threading, operators)
--   EXPLAIN ESTIMATE  — Row/mark count estimates (like EXPLAIN ANALYZE in Postgres)
--
-- KEY CONCEPTS TO LOOK FOR IN EXPLAIN OUTPUT:
--
-- 1. "ReadFromMergeTree" — good (using index/partition)
--    "ReadInOrder" vs "ReadFromMergeTree" — in-order is faster for sorted reads
--
-- 2. Mark ranges — "Marks: N" means N granules (8192 rows each) will be scanned
--    Fewer marks = better index utilization = faster query
--
-- 3. "Aggregating" node — how aggregation happens
--    "TwoLevelAggregatingTransform" = spills to disk (too much RAM pressure)
--
-- 4. "FilterStep" — pushed down to storage (good) vs applied after scan (bad)
-- ============================================================

USE nyc_taxi;


-- ============================================================
-- EXAMPLE 1: Full Partition Scan (BAD — scans everything)
-- ============================================================
-- This query has NO partition filter. ClickHouse must read ALL partitions.
EXPLAIN PLAN
SELECT payment_type, count(), sum(total_amount)
FROM nyc_taxi.yellow_trips_raw
WHERE payment_type = 2
GROUP BY payment_type;
-- Look for: large "Marks" count = reading many granules
-- payment_type is NOT in the ORDER BY, so no index skipping possible.


-- ============================================================
-- EXAMPLE 2: Partition Pruning (GOOD — skips months)
-- ============================================================
-- Adding toYYYYMM() filter lets ClickHouse skip entire partitions.
EXPLAIN PLAN
SELECT count(), sum(total_amount)
FROM nyc_taxi.yellow_trips_raw
WHERE toYYYYMM(tpep_pickup_datetime) = 202512;
-- Look for: "Selected 1 parts out of 2" in the ESTIMATE output


-- ============================================================
-- EXAMPLE 3: Sorting Key Range Scan (GREAT — uses sparse index)
-- ============================================================
-- Filtering on the ORDER BY key (tpep_pickup_datetime) skips granules.
EXPLAIN PLAN
SELECT count(), avg(fare_amount)
FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-24 00:00:00' AND '2025-12-24 23:59:59';
-- Look for: much smaller "Marks" count vs Example 1


-- ============================================================
-- EXAMPLE 4: Compound Sorting Key (BEST — skips on 2 keys)
-- ============================================================
-- Filters on tpep_pickup_datetime AND pu_location_id (both in ORDER BY).
-- ClickHouse can skip granules where neither condition matches.
EXPLAIN PLAN
SELECT count(), sum(fare_amount)
FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-01' AND '2025-12-31'
  AND pu_location_id = 132;
-- Look for: even fewer marks than Example 3


-- ============================================================
-- EXAMPLE 5: Aggregating from Materialized View (FASTEST)
-- ============================================================
-- Reading pre-aggregated data from zone_hour_agg.
-- The MV did the work at insert time — reads almost nothing now.
EXPLAIN PLAN
SELECT
    hour_bucket,
    countMerge(trip_count_state)         AS trips,
    round(avgMerge(avg_fare_state), 2)   AS avg_fare
FROM nyc_taxi.zone_hour_agg
WHERE pu_location_id = 132
GROUP BY hour_bucket
ORDER BY hour_bucket;
-- Compare Marks here vs Example 4 — dramatically fewer!


-- ============================================================
-- ESTIMATE — Shows row and mark counts ClickHouse will scan
-- ============================================================
EXPLAIN ESTIMATE
SELECT count()
FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-01' AND '2025-12-31';
-- Returns: database, table, parts, rows, marks
-- This is your key metric: lower marks = faster query


-- ============================================================
-- PIPELINE — See physical threading and operator pipeline
-- ============================================================
EXPLAIN PIPELINE
SELECT pu_location_id, count()
FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime >= '2025-12-01'
GROUP BY pu_location_id
LIMIT 10;
-- Look for: number of parallel threads, Aggregating transforms


-- ============================================================
-- PRACTICAL EXERCISE: Compare these two queries
-- Run both, compare EXPLAIN ESTIMATE output
-- ============================================================

-- Query A: Inefficient (no index use)
EXPLAIN ESTIMATE
SELECT count() FROM nyc_taxi.yellow_trips_raw
WHERE toHour(tpep_pickup_datetime) = 8;  -- function wrapping breaks index!

-- Query B: Efficient (direct comparison, uses index)
EXPLAIN ESTIMATE
SELECT count() FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime >= '2025-12-01 08:00:00'
  AND tpep_pickup_datetime <  '2025-12-01 09:00:00';

-- The marks count difference shows why wrapping columns in functions
-- prevents ClickHouse from using the sparse index.
-- This is one of the most common ClickHouse performance mistakes.
