-- ============================================================
-- sql/06_materialized_view.sql
-- Materialized Views — Automatic Incremental Aggregation
-- ============================================================
--
-- THE PROBLEM IT SOLVES:
--   In scripts 04 and 05, we manually ran INSERT ... SELECT to populate
--   aggregation tables. In production, new data arrives continuously.
--   Manually re-running population queries is fragile.
--
-- HOW MATERIALIZED VIEWS WORK IN CLICKHOUSE:
--   A Materialized View is an INSERT TRIGGER, not a cached query.
--   When you INSERT into the source table:
--     1. ClickHouse runs the MV's SELECT on the NEW ROWS ONLY (not all rows)
--     2. The result is INSERTed into the target table automatically
--
--   This is fundamentally different from traditional SQL materialized views,
--   which are snapshots you have to REFRESH. ClickHouse MVs are incremental
--   and happen synchronously with the source insert.
--
-- THE ARCHITECTURE PATTERN:
--   Source Table (MergeTree raw) → MV trigger → Target Table (AggregatingMT)
--
--   Read from target:  SELECT ... FROM zone_hour_agg  (fast, pre-aggregated)
--   Write to source:   INSERT INTO yellow_trips_raw   (MV fires automatically)
--
-- IMPORTANT LIMITATION:
--   The MV only processes data that arrives AFTER the MV is created.
--   For historical data, you must do a one-time backfill (shown below).
-- ============================================================

USE nyc_taxi;

-- ============================================================
-- STEP 1: Ensure target table exists (from 05_aggregating_mergetree.sql)
-- The MV will INSERT into this table.
-- ============================================================
-- (Already created in 05 — skip if running sequentially)


-- ============================================================
-- STEP 2: Ensure target table for SummingMergeTree MV exists
-- ============================================================
DROP TABLE IF EXISTS daily_zone_revenue_mv_target;

CREATE TABLE nyc_taxi.daily_zone_revenue_mv_target
(
    trip_date               Date,
    pu_location_id          UInt16,
    trip_count              UInt64,
    fare_amount_total       Decimal(15, 2),
    tip_amount_total        Decimal(15, 2),
    total_amount_total      Decimal(15, 2),
    trip_distance_total     Float64
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(trip_date)
ORDER BY (trip_date, pu_location_id);


-- ============================================================
-- STEP 3: Create the Materialized Views
-- ============================================================

-- ── MV 1: Zone/Hour Aggregation (feeds AggregatingMergeTree) ─
-- Fires on every INSERT to yellow_trips_raw.
-- Runs the SELECT on new rows only, inserts *State() blobs into zone_hour_agg.
DROP VIEW IF EXISTS mv_zone_hour_stats;

CREATE MATERIALIZED VIEW nyc_taxi.mv_zone_hour_stats
TO nyc_taxi.zone_hour_agg           -- target table
AS
SELECT
    toStartOfHour(tpep_pickup_datetime)         AS hour_bucket,
    pu_location_id,
    -- *State() functions create intermediate states for the target AggregatingMT
    countState()                                AS trip_count_state,
    avgState(trip_distance)                     AS avg_distance_state,
    avgState(fare_amount)                       AS avg_fare_state,
    quantileState(0.95)(fare_amount)            AS p95_fare_state,
    uniqState(vendor_id)                        AS uniq_vendors_state,
    sumState(total_amount)                      AS total_revenue_state
FROM nyc_taxi.yellow_trips_raw      -- source table
GROUP BY hour_bucket, pu_location_id;


-- ── MV 2: Daily Revenue Rollup (feeds SummingMergeTree) ───────
DROP VIEW IF EXISTS mv_daily_revenue;

CREATE MATERIALIZED VIEW nyc_taxi.mv_daily_revenue
TO nyc_taxi.daily_zone_revenue_mv_target
AS
SELECT
    toDate(tpep_pickup_datetime)    AS trip_date,
    pu_location_id,
    count()                         AS trip_count,
    sum(fare_amount)                AS fare_amount_total,
    sum(tip_amount)                 AS tip_amount_total,
    sum(total_amount)               AS total_amount_total,
    sum(trip_distance)              AS trip_distance_total
FROM nyc_taxi.yellow_trips_raw
GROUP BY trip_date, pu_location_id;


-- ============================================================
-- STEP 4: Backfill historical data (one-time, run ONCE)
-- The MV only captures future inserts. For existing data:
-- ============================================================

-- Backfill zone_hour_agg from existing raw data
INSERT INTO nyc_taxi.zone_hour_agg
SELECT
    toStartOfHour(tpep_pickup_datetime)         AS hour_bucket,
    pu_location_id,
    countState()                                AS trip_count_state,
    avgState(trip_distance)                     AS avg_distance_state,
    avgState(fare_amount)                       AS avg_fare_state,
    quantileState(0.95)(fare_amount)            AS p95_fare_state,
    uniqState(vendor_id)                        AS uniq_vendors_state,
    sumState(total_amount)                      AS total_revenue_state
FROM nyc_taxi.yellow_trips_raw
GROUP BY hour_bucket, pu_location_id;

-- Backfill daily_zone_revenue_mv_target
INSERT INTO nyc_taxi.daily_zone_revenue_mv_target
SELECT
    toDate(tpep_pickup_datetime)    AS trip_date,
    pu_location_id,
    count()                         AS trip_count,
    sum(fare_amount)                AS fare_amount_total,
    sum(tip_amount)                 AS tip_amount_total,
    sum(total_amount)               AS total_amount_total,
    sum(trip_distance)              AS trip_distance_total
FROM nyc_taxi.yellow_trips_raw
GROUP BY trip_date, pu_location_id;


-- ============================================================
-- VERIFY: Inspect the materialized views
-- ============================================================

-- List all MVs in the database
SELECT name, engine, create_table_query
FROM system.tables
WHERE database = 'nyc_taxi' AND engine = 'MaterializedView';

-- Check target table has data
SELECT
    toYYYYMM(hour_bucket) AS month,
    countMerge(trip_count_state) AS total_trips
FROM nyc_taxi.zone_hour_agg
GROUP BY month
ORDER BY month;

-- Verify MV fires on new insert:
-- 1. Run this INSERT:
-- INSERT INTO nyc_taxi.yellow_trips_raw VALUES (...);
-- 2. Then check zone_hour_agg for that hour — the MV should have updated it automatically.
