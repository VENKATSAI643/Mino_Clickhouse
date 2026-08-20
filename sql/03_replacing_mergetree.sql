-- ============================================================
-- sql/03_replacing_mergetree.sql
-- ReplacingMergeTree — Automatic Deduplication Engine
-- ============================================================
--
-- THE PROBLEM IT SOLVES:
--   In real pipelines, data arrives with duplicates. Why?
--   - Kafka "at-least-once" delivery: same message processed twice
--   - Pipeline retries on failure: same batch inserted again
--   - Source system re-sends corrections with updated values
--
-- HOW ReplacingMergeTree WORKS:
--   - Stores ALL rows on insert (like regular MergeTree)
--   - During background MERGE, for rows with the same ORDER BY key,
--     it keeps ONLY the one with the highest `version` column value
--   - If no version column, keeps the LAST inserted row
--
-- THE CATCH — "Eventually Consistent" Deduplication:
--   Merges happen in the BACKGROUND. Between merges, duplicates exist!
--   You must handle this at query time using:
--     1. SELECT ... FINAL  (forces merge at read time — SLOW)
--     2. GROUP BY with argMax() to pick latest version
--     3. Application-level dedup logic
--
-- WHEN TO USE IT:
--   ✓ Maintaining "latest state" of entities (user profiles, device status)
--   ✓ CDC (Change Data Capture) pipelines with updates
--   ✓ When source guarantees unique business keys
--   ✗ NOT for financial summaries (use SummingMergeTree)
--   ✗ NOT if you need exact row-level dedup immediately (use SELECT FINAL)
-- ============================================================

USE nyc_taxi;

DROP TABLE IF EXISTS yellow_trips_deduped;

-- ── Version column: used to pick "winner" among duplicates ────
-- We'll use ingestion_timestamp as version — the latest ingest wins.
-- Alternatively, use a monotonically increasing sequence from your source.

CREATE TABLE nyc_taxi.yellow_trips_deduped
(
    -- Business key components (will form the dedup key via ORDER BY)
    vendor_id               LowCardinality(String),
    tpep_pickup_datetime    DateTime                CODEC(DoubleDelta, LZ4),
    tpep_dropoff_datetime   DateTime                CODEC(DoubleDelta, LZ4),
    pu_location_id          UInt16,
    do_location_id          UInt16,

    -- Metrics
    passenger_count         Nullable(UInt8),
    trip_distance           Float32                 CODEC(Gorilla, LZ4),
    payment_type            UInt8,
    fare_amount             Decimal(10, 2),
    tip_amount              Decimal(10, 2),
    total_amount            Decimal(10, 2),
    congestion_surcharge    Nullable(Decimal(10, 2)),

    -- ── VERSION COLUMN ───────────────────────────────────────
    -- ReplacingMergeTree uses this to pick the winner.
    -- Higher value = newer = kept after merge.
    -- UInt64 Unix timestamp in milliseconds gives enough precision.
    ingestion_ts            UInt64 DEFAULT toUnixTimestamp64Milli(now64())
)
ENGINE = ReplacingMergeTree(ingestion_ts)  -- <-- version column specified here

PARTITION BY toYYYYMM(tpep_pickup_datetime)

-- ── ORDER BY = Deduplication Key ─────────────────────────────
-- Two rows with the SAME (vendor_id, pickup_datetime, pu_location, do_location)
-- are considered duplicates. Only the highest ingestion_ts survives.
-- Design this to match your business "unique trip" definition.
ORDER BY (vendor_id, tpep_pickup_datetime, pu_location_id, do_location_id)

SETTINGS index_granularity = 8192;


-- ============================================================
-- SIMULATE DEDUPLICATION — Insert same trip twice
-- ============================================================

-- First insert (simulating original batch)
INSERT INTO nyc_taxi.yellow_trips_deduped
    (vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime,
     pu_location_id, do_location_id, fare_amount, total_amount, ingestion_ts)
VALUES
    ('1', '2025-12-01 08:00:00', '2025-12-01 08:20:00', 132, 261, 12.50, 14.00, 1000);

-- Second insert (simulating a retry — same trip, higher timestamp, corrected fare)
INSERT INTO nyc_taxi.yellow_trips_deduped
    (vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime,
     pu_location_id, do_location_id, fare_amount, total_amount, ingestion_ts)
VALUES
    ('1', '2025-12-01 08:00:00', '2025-12-01 08:20:00', 132, 261, 13.00, 14.50, 2000);


-- ============================================================
-- QUERY STRATEGIES FOR DEDUPLICATION
-- ============================================================

-- OPTION 1: SELECT FINAL (simplest but SLOW — forces merge at read time)
-- Use only for dev/testing or very small tables.
-- In production with millions of rows, this can be 10-100x slower.
SELECT vendor_id, tpep_pickup_datetime, fare_amount, ingestion_ts
FROM nyc_taxi.yellow_trips_deduped FINAL
WHERE tpep_pickup_datetime = '2025-12-01 08:00:00';


-- OPTION 2: argMax() — Production-grade approach
-- Pick the version with the highest ingestion_ts per business key.
-- This works WITHOUT FINAL and can run in parallel.
SELECT
    vendor_id,
    tpep_pickup_datetime,
    pu_location_id,
    do_location_id,
    -- argMax(value_col, version_col) — returns value_col for the row with max version_col
    argMax(fare_amount, ingestion_ts)   AS fare_amount,
    argMax(total_amount, ingestion_ts)  AS total_amount,
    max(ingestion_ts)                   AS latest_ingestion
FROM nyc_taxi.yellow_trips_deduped
GROUP BY vendor_id, tpep_pickup_datetime, pu_location_id, do_location_id;


-- ============================================================
-- INSPECT: How many raw parts exist? (Before background merge)
-- ============================================================
SELECT
    partition,
    count()             AS part_count,
    sum(rows)           AS total_rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk_size
FROM system.parts
WHERE database = 'nyc_taxi'
  AND table = 'yellow_trips_deduped'
  AND active = 1
GROUP BY partition;

-- Force an immediate merge (dev only — never do in production under load)
-- OPTIMIZE TABLE nyc_taxi.yellow_trips_deduped FINAL;
