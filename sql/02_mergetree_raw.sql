-- ============================================================
-- sql/02_mergetree_raw.sql
-- THE CORE MERGETREE TABLE — Your primary raw data store
-- ============================================================
--
-- DEEP DIVE: How MergeTree Actually Works
-- =========================================
-- When you INSERT into a MergeTree table, ClickHouse writes data into
-- "PARTS" — immutable, sorted chunks stored on disk. Each INSERT batch
-- creates one part. ClickHouse then MERGES parts in the background,
-- keeping data sorted by ORDER BY.
--
-- Key concepts you'll learn here:
--
-- 1. ORDER BY (Sorting Key)
--    Controls HOW data is physically sorted on disk within each partition.
--    This is the most important performance decision you make.
--    Queries filtering on ORDER BY columns skip huge amounts of data.
--    Rule: Put your highest-cardinality, most-queried column LAST.
--
-- 2. PRIMARY KEY vs ORDER BY
--    By default, PRIMARY KEY = ORDER BY (ClickHouse makes the index
--    from the first N columns of ORDER BY). You can set a shorter
--    PRIMARY KEY to reduce index size while keeping ORDER BY for sorting.
--
-- 3. PARTITION BY
--    Divides data into separate directories on disk. Queries filtering
--    on the partition key skip entire partitions (partition pruning).
--    Rule: Partition by a low-cardinality time dimension (month/year).
--    Over-partitioning (e.g., by day) is a common mistake that creates
--    too many small files.
--
-- 4. LowCardinality(String)
--    Encodes strings as integers internally (dictionary encoding).
--    Dramatically reduces storage and speeds up GROUP BY on string cols.
--    Use for any string column with < 10,000 unique values.
--
-- 5. Nullable vs NOT NULL
--    ClickHouse stores NULL as a separate bitmask column.
--    Avoid Nullable unless you genuinely need NULLs — it adds overhead.
--    For payment_type, vendor_id: use LowCardinality(String) instead.
-- ============================================================

USE nyc_taxi;

-- ============================================================
-- DROP (for re-runs during development)
-- ============================================================
DROP TABLE IF EXISTS yellow_trips_raw;

-- ============================================================
-- PRIMARY TABLE: MergeTree (raw, append-only)
-- ============================================================
CREATE TABLE nyc_taxi.yellow_trips_raw
(
    -- ── Identifiers ──────────────────────────────────────
    -- LowCardinality: vendor_id has only 2-3 unique values (1, 2, 6)
    -- Storing as dict-encoded string instead of raw string saves 60-80%.
    vendor_id               LowCardinality(String),

    -- ── Time Columns ─────────────────────────────────────
    -- DateTime (not DateTime64) is sufficient — we don't need sub-second.
    -- Using pickup as the primary time anchor for partitioning + sorting.
    tpep_pickup_datetime    DateTime                CODEC(DoubleDelta, LZ4),
    tpep_dropoff_datetime   DateTime                CODEC(DoubleDelta, LZ4),
    -- DoubleDelta is the best codec for monotonically increasing timestamps.
    -- It stores the delta-of-deltas, which is tiny for regular time series.

    -- ── Trip Metrics ─────────────────────────────────────
    passenger_count         Nullable(UInt8),        -- 0-255 range, often NULL
    trip_distance           Float32                 CODEC(Gorilla, LZ4),
    -- Gorilla codec is optimized for floating-point sequences (GPS, metrics).

    -- ── Location IDs ─────────────────────────────────────
    -- UInt16 (0-65535): TLC has ~265 zones, so UInt8 (255) isn't enough.
    pu_location_id          UInt16,
    do_location_id          UInt16,

    -- ── Category Columns ─────────────────────────────────
    ratecode_id             LowCardinality(String),     -- 6 values
    store_and_fwd_flag      LowCardinality(FixedString(1)), -- 'Y' or 'N'
    payment_type            UInt8,                      -- 1-6

    -- ── Financial Columns ────────────────────────────────
    -- Decimal(10,2): exact decimal arithmetic for money. Never use Float for money!
    fare_amount             Decimal(10, 2),
    extra                   Decimal(10, 2),
    mta_tax                 Decimal(10, 2),
    tip_amount              Decimal(10, 2),
    tolls_amount            Decimal(10, 2),
    improvement_surcharge   Decimal(10, 2),
    total_amount            Decimal(10, 2),
    congestion_surcharge    Nullable(Decimal(10, 2)),   -- Added 2019, NULL for older trips
    airport_fee             Nullable(Decimal(10, 2))    -- Added later, NULL for non-airport trips
)
ENGINE = MergeTree()

-- ── PARTITION BY ─────────────────────────────────────────────
-- Partition by month. Each partition is a separate directory.
-- A query for "December 2025 only" will skip January's partition entirely.
-- toYYYYMM() returns an integer: 202512 for December 2025.
PARTITION BY toYYYYMM(tpep_pickup_datetime)

-- ── ORDER BY (Sorting Key) ───────────────────────────────────
-- Data within each partition is sorted by these columns.
-- Query: "trips in last hour from zone 132" → ultra-fast range scan.
-- Order matters: go from low-cardinality (time) to high-cardinality (location).
ORDER BY (tpep_pickup_datetime, pu_location_id, do_location_id)

-- ── PRIMARY KEY (Index) ──────────────────────────────────────
-- We set PRIMARY KEY to just datetime for a smaller sparse index.
-- The index has 1 entry per 8192 rows (index_granularity).
-- ClickHouse uses this to skip "granules" without reading them.
PRIMARY KEY tpep_pickup_datetime

-- ── SETTINGS ─────────────────────────────────────────────────
SETTINGS
    -- Granule size: how many rows between sparse index entries.
    -- 8192 is the default and works well for most cases.
    -- Smaller = more index entries = faster point lookups but more memory.
    -- Larger = fewer index entries = better compression but slower lookups.
    index_granularity = 8192,

    -- Allow out-of-order inserts within the same month.
    -- Important for our pipeline which may insert in parallel.
    min_bytes_for_wide_part = 0;


-- ============================================================
-- VERIFY: After loading data, run these inspection queries
-- ============================================================

-- How many rows per partition?
-- SELECT partition, rows, bytes_on_disk, name
-- FROM system.parts
-- WHERE database = 'nyc_taxi' AND table = 'yellow_trips_raw' AND active = 1
-- ORDER BY partition;

-- What does the sparse index look like?
-- SELECT * FROM system.part_log WHERE database='nyc_taxi' LIMIT 10;

-- Column sizes and compression ratios:
-- SELECT
--     name,
--     formatReadableSize(data_compressed_bytes) AS compressed,
--     formatReadableSize(data_uncompressed_bytes) AS uncompressed,
--     round(data_uncompressed_bytes / data_compressed_bytes, 2) AS ratio
-- FROM system.columns
-- WHERE database = 'nyc_taxi' AND table = 'yellow_trips_raw'
-- ORDER BY data_compressed_bytes DESC;
