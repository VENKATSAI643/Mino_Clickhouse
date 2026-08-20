#!/usr/bin/env python3
"""
pipeline/02_load_minio_to_clickhouse.py
=======================================
Production-grade script: Load Parquet files from MinIO → ClickHouse

HOW IT WORKS:
  ClickHouse's s3() table function reads Parquet files DIRECTLY from MinIO
  over the network — no local file download needed. ClickHouse does the
  Parquet parsing and column projection internally.

  SQL used internally:
    INSERT INTO nyc_taxi.yellow_trips_raw
    SELECT ... FROM s3(
        'http://minio:9000/raw-zone/yellow-taxi/year=2025/month=12/...parquet',
        'minioadmin', 'minioadmin123', 'Parquet'
    )

  This is the production pattern for MinIO → ClickHouse at scale:
  - No intermediate storage needed
  - ClickHouse parallelizes the read automatically
  - Memory-efficient: streams in batches

IDEMPOTENCY:
  Before loading, checks system.parts to see if the partition already exists.
  Safe to re-run without duplicate data. Use --force-reload to override.

USAGE:
  python pipeline/02_load_minio_to_clickhouse.py
  python pipeline/02_load_minio_to_clickhouse.py --months 2025-12 2026-01
  python pipeline/02_load_minio_to_clickhouse.py --dry-run
  python pipeline/02_load_minio_to_clickhouse.py --month 2025-12 --force-reload
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect
from rich.console import Console
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.table import Table

# ============================================================
#  CONFIGURATION
# ============================================================
CH_HOST     = os.getenv("CH_HOST", "localhost")
CH_PORT     = int(os.getenv("CH_HTTP_PORT", "8123"))
CH_USER     = os.getenv("CH_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_DEFAULT_PASSWORD", "")
CH_DATABASE = os.getenv("CLICKHOUSE_DB", "nyc_taxi")

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT_INTERNAL", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "raw-zone")

DEFAULT_MONTHS = ["2025-12", "2026-01"]

# S3 path pattern (must match 01_download_and_upload.py)
S3_KEY_TEMPLATE = "yellow-taxi/year={year}/month={month}/yellow_tripdata_{year}-{month}.parquet"

LOG_DIR = Path(__file__).parent.parent / "logs"

console = Console()


# ============================================================
#  STRUCTURED LOGGER
# ============================================================
class JsonLineLogger:
    def __init__(self, log_path: Path):
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path = log_path
        self.session_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    def log(self, level: str, event: str, **kwargs):
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "session_id": self.session_id,
            "level": level,
            "event": event,
            **kwargs,
        }
        with open(self.log_path, "a") as f:
            f.write(json.dumps(record) + "\n")


# ============================================================
#  CLICKHOUSE CLIENT FACTORY
#  clickhouse-connect is the official Python client.
#  Uses HTTP interface (port 8123), not native TCP.
# ============================================================
def make_ch_client():
    """
    Create a ClickHouse HTTP client.

    Why clickhouse-connect over clickhouse-driver?
    - clickhouse-driver (TCP) is deprecated and unmaintained
    - clickhouse-connect uses HTTP interface (more stable, firewall-friendly)
    - clickhouse-connect is the official ClickHouse Inc. client
    - Supports async, arrow format, and connection pooling
    """
    return clickhouse_connect.get_client(
        host=CH_HOST,
        port=CH_PORT,
        username=CH_USER,
        password=CH_PASSWORD,
        database=CH_DATABASE,
        # Connection settings
        connect_timeout=30,
        query_limit=0,              # No row limit on queries
        compress=True,              # LZ4 compress data in transit
    )


# ============================================================
#  IDEMPOTENCY CHECK
#  Query system.parts to see if a partition already has data.
#  Partition key format: YYYYMM integer (e.g., 202512)
# ============================================================
def partition_exists(client, table: str, yyyymm: int) -> tuple[bool, int]:
    """
    Returns (exists: bool, row_count: int).
    Checks the active parts for a specific partition.
    """
    result = client.query("""
        SELECT
            count()     AS part_count,
            sum(rows)   AS total_rows
        FROM system.parts
        WHERE database = {db:String}
          AND table = {tbl:String}
          AND partition = {part:String}
          AND active = 1
    """, parameters={
        "db": CH_DATABASE,
        "tbl": table,
        "part": str(yyyymm),
    })
    row = result.first_row
    part_count = row[0] if row else 0
    row_count  = row[1] if row else 0
    return (part_count > 0), (row_count or 0)


# ============================================================
#  SCHEMA VALIDATION
#  Verify the Parquet file schema matches our ClickHouse table
#  before attempting a full load.
# ============================================================
def validate_parquet_schema(client, s3_url: str, dry_run: bool) -> bool:
    """
    Use ClickHouse's s3() function to peek at the Parquet schema.
    Reads 0 rows but fetches column names from the Parquet metadata.
    """
    if dry_run:
        console.print("  [yellow][DRY RUN] Skipping schema validation.[/yellow]")
        return True

    try:
        result = client.query(f"""
            DESCRIBE TABLE s3(
                '{s3_url}',
                '{MINIO_ACCESS_KEY}',
                '{MINIO_SECRET_KEY}',
                'Parquet'
            )
        """)
        parquet_cols = {row[0] for row in result.result_rows}
        console.print(f"  [dim]Parquet columns: {len(parquet_cols)} detected[/dim]")

        # Required columns that must exist in the Parquet file.
        # TLC uses PascalCase: VendorID, PULocationID, DOLocationID, RatecodeID.
        # We compare after lowercasing both sides (strips case differences).
        # Note: lowercasing strips underscores too — so we compare without them:
        #   vendor_id  -> vendorid  | VendorID   -> vendorid  ✓
        #   pu_location_id -> pulocationid | PULocationID -> pulocationid ✓
        required_lower = {
            "vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
            "pulocationid", "dolocationid", "fare_amount", "total_amount"
        }
        # Normalize: lowercase + strip underscores for robust comparison
        parquet_normalized = {c.lower().replace("_", "") for c in parquet_cols}
        required_normalized = {r.replace("_", "") for r in required_lower}
        missing = required_normalized - parquet_normalized
        if missing:
            console.print(f"  [red]✗ Schema mismatch — missing columns: {missing}[/red]")
            return False

        console.print(f"  [green]✓ Schema validated[/green]")
        return True

    except Exception as e:
        console.print(f"  [red]✗ Schema validation failed: {e}[/red]")
        return False


# ============================================================
#  CORE LOAD FUNCTION
#  Uses ClickHouse's s3() table function — NO local download needed.
def load_partition(
    client,
    year: str,
    month: str,
    logger: JsonLineLogger,
    dry_run: bool = False,
    force_reload: bool = False,
) -> dict:
    """
    Load one month of NYC Taxi data from MinIO into ClickHouse.

    The INSERT ... SELECT FROM s3() pattern:
    - ClickHouse sends an HTTP request to MinIO to fetch the Parquet
    - Parquet is decoded in-process by ClickHouse
    - Data is written directly into MergeTree parts
    - The s3() function handles Parquet column projection + type casting
    """
    yyyymm = int(f"{year}{month}")
    s3_key = S3_KEY_TEMPLATE.format(year=year, month=month)
    # Use internal Docker network hostname for ClickHouse → MinIO communication
    s3_url = f"{MINIO_ENDPOINT}/{MINIO_BUCKET}/{s3_key}"

    result = {"month": f"{year}-{month}", "status": "unknown", "rows_loaded": 0}

    console.print(f"\n[bold]Loading:[/bold] {year}-{month}")
    console.print(f"  S3 URL: {s3_url}")

    # ── Idempotency check ──────────────────────────────────────
    if not force_reload and not dry_run:
        exists, row_count = partition_exists(client, "yellow_trips_raw", yyyymm)
        if exists:
            console.print(f"  [green]✓ Partition {yyyymm} already loaded ({row_count:,} rows) — skipping.[/green]")
            logger.log("info", "partition_skipped", yyyymm=yyyymm, existing_rows=row_count)
            result.update({"status": "skipped", "rows_loaded": row_count})
            return result

    # ── Schema validation ──────────────────────────────────────
    if not validate_parquet_schema(client, s3_url, dry_run):
        result["status"] = "schema_error"
        return result

    if dry_run:
        console.print(f"  [yellow][DRY RUN] Would INSERT from s3() into yellow_trips_raw[/yellow]")
        result["status"] = "dry_run_ok"
        return result

    # ── Execute the load ───────────────────────────────────────
    # This is the production INSERT pattern for MinIO -> ClickHouse:
    # ClickHouse reads Parquet from MinIO and inserts into MergeTree.
    #
    # Column mapping — TLC uses PascalCase in Parquet, we normalise to snake_case:
    #   VendorID     -> vendor_id      (Int32 Nullable -> String LowCardinality)
    #   PULocationID -> pu_location_id (Int32 Nullable -> UInt16 non-nullable)
    #   DOLocationID -> do_location_id (Int32 Nullable -> UInt16 non-nullable)
    #   RatecodeID   -> ratecode_id    (Int64 Nullable -> String LowCardinality)
    #   Airport_fee  -> airport_fee    (capital A in source)
    #   cbd_congestion_fee -> skipped  (new 2025+ column, not in our schema yet)
    #
    # NULL HANDLING:
    #   The Parquet file uses Nullable for almost everything.
    #   Our MergeTree table has non-nullable columns for hot-path columns.
    #   We use ifNull(col, default) to safely coerce NULLs to typed defaults.
    insert_sql = f"""
    INSERT INTO {CH_DATABASE}.yellow_trips_raw (
        vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime,
        passenger_count, trip_distance, ratecode_id, store_and_fwd_flag,
        pu_location_id, do_location_id, payment_type,
        fare_amount, extra, mta_tax, tip_amount, tolls_amount,
        improvement_surcharge, total_amount, congestion_surcharge, airport_fee
    )
    SELECT
        -- Non-nullable String: NULL -> '0' (unknown vendor)
        toString(ifNull(VendorID, 0))                         AS vendor_id,
        -- DateTime: Parquet DateTime64(6) -> ClickHouse DateTime (truncates microseconds)
        CAST(tpep_pickup_datetime  AS DateTime)               AS tpep_pickup_datetime,
        CAST(tpep_dropoff_datetime AS DateTime)               AS tpep_dropoff_datetime,
        -- Nullable UInt8: keeps NULL as-is
        CAST(passenger_count AS Nullable(UInt8))              AS passenger_count,
        -- Non-nullable Float32: NULL -> 0.0
        ifNull(CAST(trip_distance AS Float32), 0.0)           AS trip_distance,
        -- Non-nullable LowCardinality String: NULL -> '0'
        toString(ifNull(RatecodeID, 0))                       AS ratecode_id,
        -- Non-nullable FixedString(1): NULL -> 'N'
        ifNull(store_and_fwd_flag, 'N')                       AS store_and_fwd_flag,
        -- Non-nullable UInt16: NULL -> 0 (unknown zone)
        ifNull(CAST(PULocationID AS Nullable(UInt16)), 0)     AS pu_location_id,
        ifNull(CAST(DOLocationID AS Nullable(UInt16)), 0)     AS do_location_id,
        -- Non-nullable UInt8: NULL -> 0
        ifNull(CAST(payment_type AS Nullable(UInt8)), 0)      AS payment_type,
        -- Non-nullable Decimal: NULL -> 0.00
        ifNull(CAST(fare_amount          AS Decimal(10,2)), 0) AS fare_amount,
        ifNull(CAST(extra                AS Decimal(10,2)), 0) AS extra,
        ifNull(CAST(mta_tax              AS Decimal(10,2)), 0) AS mta_tax,
        ifNull(CAST(tip_amount           AS Decimal(10,2)), 0) AS tip_amount,
        ifNull(CAST(tolls_amount         AS Decimal(10,2)), 0) AS tolls_amount,
        ifNull(CAST(improvement_surcharge AS Decimal(10,2)), 0) AS improvement_surcharge,
        ifNull(CAST(total_amount         AS Decimal(10,2)), 0) AS total_amount,
        -- Nullable Decimal: keeps NULL as-is
        CAST(congestion_surcharge AS Nullable(Decimal(10,2))) AS congestion_surcharge,
        CAST(Airport_fee          AS Nullable(Decimal(10,2))) AS airport_fee
    FROM s3(
        '{s3_url}',
        '{MINIO_ACCESS_KEY}',
        '{MINIO_SECRET_KEY}',
        'Parquet'
    )
    """


    start_time = time.time()
    logger.log("info", "load_start", s3_url=s3_url, yyyymm=yyyymm)

    try:
        # If force_reload: drop the partition first
        if force_reload:
            exists, _ = partition_exists(client, "yellow_trips_raw", yyyymm)
            if exists:
                console.print(f"  [yellow]Force reload: dropping partition {yyyymm}...[/yellow]")
                client.command(f"""
                    ALTER TABLE {CH_DATABASE}.yellow_trips_raw
                    DROP PARTITION {yyyymm}
                """)
                logger.log("info", "partition_dropped", yyyymm=yyyymm)

        # Execute INSERT (may take several minutes for large files)
        console.print(f"  [cyan]Executing INSERT ... SELECT FROM s3()...[/cyan]")
        with Progress(
            SpinnerColumn(),
            TextColumn("[cyan]{task.description}"),
            TimeElapsedColumn(),
            console=console,
        ) as prog:
            task = prog.add_task(f"Loading {year}-{month}...", total=None)
            client.command(insert_sql)
            prog.update(task, completed=True)

        elapsed = time.time() - start_time

        # Verify row count after load
        _, rows_loaded = partition_exists(client, "yellow_trips_raw", yyyymm)
        console.print(f"  [green]✓ Loaded {rows_loaded:,} rows in {elapsed:.1f}s[/green]")

        logger.log("info", "load_complete",
                   yyyymm=yyyymm, rows=rows_loaded, elapsed_sec=round(elapsed, 2))
        result.update({"status": "loaded", "rows_loaded": rows_loaded, "elapsed_sec": elapsed})

    except Exception as e:
        logger.log("error", "load_failed", yyyymm=yyyymm, error=str(e))
        console.print(f"  [red]✗ Load failed: {e}[/red]")

        # Rollback: drop the partial partition to avoid corrupt state
        try:
            console.print(f"  [yellow]Rolling back: dropping partial partition {yyyymm}...[/yellow]")
            client.command(f"""
                ALTER TABLE {CH_DATABASE}.yellow_trips_raw
                DROP PARTITION {yyyymm}
            """)
        except Exception as rollback_err:
            console.print(f"  [red]Rollback also failed: {rollback_err}[/red]")

        result["status"] = "failed"

    return result


# ============================================================
#  POST-LOAD VALIDATION
#  Run sanity checks after loading to confirm data quality
# ============================================================
def validate_loaded_data(client, months: list[str]):
    """Run basic sanity checks on the loaded data."""
    console.print("\n[bold]Post-load Validation[/bold]")

    # 1. Row counts per partition
    result = client.query("""
        SELECT
            partition,
            sum(rows)                                   AS row_count,
            formatReadableSize(sum(bytes_on_disk))      AS disk_size,
            count()                                     AS part_count
        FROM system.parts
        WHERE database = 'nyc_taxi'
          AND table = 'yellow_trips_raw'
          AND active = 1
        GROUP BY partition
        ORDER BY partition
    """)

    table = Table(title="Partition Summary", show_header=True, header_style="bold magenta")
    table.add_column("Partition")
    table.add_column("Rows", justify="right")
    table.add_column("Disk Size", justify="right")
    table.add_column("Parts", justify="right")

    for row in result.result_rows:
        table.add_row(str(row[0]), f"{row[1]:,}", row[2], str(row[3]))

    console.print(table)

    # 2. Data quality check
    result2 = client.query("""
        SELECT
            toYYYYMM(tpep_pickup_datetime)  AS month,
            countIf(fare_amount <= 0)       AS bad_fares,
            countIf(trip_distance < 0)      AS bad_distances,
            countIf(passenger_count = 0)    AS zero_passengers,
            count()                         AS total
        FROM nyc_taxi.yellow_trips_raw
        GROUP BY month
        ORDER BY month
    """)

    table2 = Table(title="Data Quality", show_header=True, header_style="bold blue")
    table2.add_column("Month")
    table2.add_column("Bad Fares", justify="right", style="red")
    table2.add_column("Bad Distances", justify="right", style="red")
    table2.add_column("Zero Passengers", justify="right", style="yellow")
    table2.add_column("Total Rows", justify="right")

    for row in result2.result_rows:
        table2.add_row(str(row[0]), str(row[1]), str(row[2]), str(row[3]), f"{row[4]:,}")

    console.print(table2)


# ============================================================
#  MAIN ORCHESTRATOR
# ============================================================
def run_pipeline(months: list[str], dry_run: bool, force_reload: bool):
    logger = JsonLineLogger(LOG_DIR / "load_pipeline.jsonl")

    console.print(Panel.fit(
        "[bold cyan]MinIO → ClickHouse Load Pipeline[/bold cyan]\n"
        f"Months: {', '.join(months)}\n"
        f"ClickHouse: {CH_HOST}:{CH_PORT} (DB: {CH_DATABASE})\n"
        f"MinIO: {MINIO_ENDPOINT}/{MINIO_BUCKET}\n"
        f"Dry run: {'[yellow]YES[/yellow]' if dry_run else '[green]NO[/green]'}\n"
        f"Force reload: {'[yellow]YES[/yellow]' if force_reload else '[green]NO[/green]'}",
        title="Pipeline Config",
    ))

    # Connect to ClickHouse
    try:
        client = make_ch_client()
        version = client.query("SELECT version()").first_row[0]
        console.print(f"[green]✓[/green] Connected to ClickHouse {version}\n")
    except Exception as e:
        console.print(f"[red]✗ Cannot connect to ClickHouse: {e}[/red]")
        sys.exit(1)

    # Ensure database and table exist
    if not dry_run:
        client.command("CREATE DATABASE IF NOT EXISTS nyc_taxi")

    results = []
    for month_str in months:
        year, month = month_str.split("-")
        r = load_partition(client, year, month, logger, dry_run, force_reload)
        results.append(r)

    # Summary
    console.print("\n")
    table = Table(title="Load Summary", show_header=True, header_style="bold magenta")
    table.add_column("Month", style="cyan")
    table.add_column("Status")
    table.add_column("Rows Loaded", justify="right")
    table.add_column("Elapsed (s)", justify="right")

    status_colors = {
        "loaded": "[green]✓ loaded[/green]",
        "skipped": "[blue]⊙ skipped[/blue]",
        "dry_run_ok": "[yellow]~ dry run[/yellow]",
        "failed": "[red]✗ failed[/red]",
        "schema_error": "[red]✗ schema error[/red]",
    }
    for r in results:
        table.add_row(
            r["month"],
            status_colors.get(r["status"], r["status"]),
            f"{r.get('rows_loaded', 0):,}",
            str(round(r.get("elapsed_sec", 0), 1)),
        )
    console.print(table)

    # Post-load validation (skip if all failed or dry run)
    if not dry_run and any(r["status"] in ("loaded", "skipped") for r in results):
        validate_loaded_data(client, months)

    logger.log("info", "pipeline_complete", results=results)


# ============================================================
#  CLI
# ============================================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Load NYC Taxi Parquet files from MinIO into ClickHouse"
    )
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS,
                        help="Months to load (YYYY-MM format)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Validate connectivity and schema without loading")
    parser.add_argument("--force-reload", action="store_true",
                        help="Drop and reload existing partitions")
    args = parser.parse_args()

    logging.basicConfig(level=logging.WARNING)
    run_pipeline(args.months, args.dry_run, args.force_reload)
