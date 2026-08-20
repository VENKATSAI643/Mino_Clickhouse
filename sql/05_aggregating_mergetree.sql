-- ============================================================
-- sql/05_aggregating_mergetree.sql
-- AggregatingMergeTree — The Most Powerful Pre-Aggregation Engine
-- ============================================================
--
-- THE PROBLEM IT SOLVES:
--   SummingMergeTree only handles sum(). But real analytics needs:
--     - avg(trip_distance) — can't sum partial averages naively!
--     - uniq(vendor_id) — approximate distinct count (HyperLogLog)
--     - quantile(0.95)(fare_amount) — 95th percentile fares
--   AggregatingMergeTree stores the INTERMEDIATE STATE of aggregations
--   (not the final value), so merges can combine partial results correctly.
--
-- HOW AggregatingMergeTree WORKS:
--   - Uses special column type: AggregateFunction(func, arg_types...)
--   - On INSERT: use *State() functions to create intermediate state
--   - On SELECT: use *Merge() functions to finalize the state
--   - Example: avgState(3.5, 4.2) + avgState(2.1) → avgMerge() → 3.27
--
-- THE *State / *Merge Pattern:
--   INSERT:  countState()     → stores a binary blob
--   SELECT:  countMerge()     → reads blob, returns final count
--   INSERT:  avgState(col)    → stores sum + count as blob
--   SELECT:  avgMerge(col)    → computes sum/count → returns average
--   INSERT:  uniqState(col)   → stores HyperLogLog sketch
--   SELECT:  uniqMerge(col)   → finalizes sketch → approx distinct count
--
-- WHEN TO USE IT:
--   ✓ When you need avg, uniq, quantile, or other complex aggregations
--   ✓ Always used as the TARGET of a Materialized View (see 06)
--   ✓ Real-time dashboards with complex metrics
--   ✗ NOT for simple counts/sums (use SummingMergeTree instead)
--   ✗ The *State syntax is verbose — always pair with a Materialized View
-- ============================================================

USE nyc_taxi;

DROP TABLE IF EXISTS zone_hour_agg;

-- ============================================================
-- TARGET TABLE: Stores intermediate aggregate states
-- ============================================================
CREATE TABLE nyc_taxi.zone_hour_agg
(
    -- ── Grouping Key (ORDER BY) ────────────────────────────
    hour_bucket             DateTime,               -- Truncated to hour
    pu_location_id          UInt16,

    -- ── Aggregate State Columns ────────────────────────────
    -- IMPORTANT: These are NOT regular numbers!
    -- They're binary blobs storing intermediate aggregate states.
    -- You CANNOT read them with SELECT col — use *Merge() functions.

    -- Count of trips: stored as a packed integer state
    trip_count_state        AggregateFunction(count),

    -- Average trip distance: stores (sum, count) as blob
    avg_distance_state      AggregateFunction(avg, Float32),

    -- Average fare: stores (sum, count) as blob
    avg_fare_state          AggregateFunction(avg, Decimal(10, 2)),

    -- 95th percentile fare: stores a t-digest sketch (probabilistic)
    p95_fare_state          AggregateFunction(quantile(0.95), Decimal(10, 2)),

    -- Approximate distinct vendor count: stores HyperLogLog sketch
    uniq_vendors_state      AggregateFunction(uniq, LowCardinality(String)),

    -- Sum of total amount (can still use AggregatingMergeTree for sum)
    total_revenue_state     AggregateFunction(sum, Decimal(10, 2))
)
ENGINE = AggregatingMergeTree()

PARTITION BY toYYYYMM(hour_bucket)

-- ORDER BY = the aggregation grouping key
ORDER BY (hour_bucket, pu_location_id)

SETTINGS index_granularity = 8192;


-- ============================================================
-- MANUAL INSERT EXAMPLE (normally done via Materialized View)
-- Note the *State() functions on all aggregate columns
-- ============================================================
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


-- ============================================================
-- QUERY PATTERN — Use *Merge() to read aggregate states
-- ============================================================

-- Hourly trip stats for zone 132 (JFK Airport area) in December 2025
SELECT
    hour_bucket,
    pu_location_id,
    countMerge(trip_count_state)                AS total_trips,
    round(avgMerge(avg_distance_state), 2)      AS avg_distance_miles,
    round(avgMerge(avg_fare_state), 2)          AS avg_fare_usd,
    round(quantileMerge(0.95)(p95_fare_state), 2) AS p95_fare_usd,
    uniqMerge(uniq_vendors_state)               AS unique_vendors,
    round(sumMerge(total_revenue_state), 2)     AS total_revenue_usd
FROM nyc_taxi.zone_hour_agg
WHERE pu_location_id = 132
  AND hour_bucket BETWEEN '2025-12-01 00:00:00' AND '2025-12-31 23:59:59'
GROUP BY hour_bucket, pu_location_id
ORDER BY hour_bucket;


-- Peak hour analysis: which hour of day has most trips?
SELECT
    toHour(hour_bucket)             AS hour_of_day,
    countMerge(trip_count_state)    AS total_trips,
    round(avgMerge(avg_fare_state), 2) AS avg_fare
FROM nyc_taxi.zone_hour_agg
WHERE toYYYYMM(hour_bucket) IN (202512, 202601)
GROUP BY hour_of_day
ORDER BY total_trips DESC;
