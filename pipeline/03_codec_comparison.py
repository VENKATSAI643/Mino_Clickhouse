#!/usr/bin/env python3
"""
pipeline/03_codec_comparison.py
================================
Benchmark: LZ4 vs ZSTD(1) vs ZSTD(6) Column Compression Codecs

WHAT ARE CODECS IN CLICKHOUSE?
  ClickHouse compresses each column independently (columnar storage).
  You can choose the codec per column or per table.

  Available codecs (from fastest to best compression):
    NONE          — no compression (fastest read, most space)
    LZ4           — default; excellent balance of speed and compression
    LZ4HC(level)  — LZ4 High Compression; slower write, better ratio
    ZSTD(level)   — Zstandard; levels 1-22, better compression than LZ4
    Delta         — good for slowly-changing integers (IDs, counters)
    DoubleDelta   — good for timestamps (monotonically increasing)
    Gorilla       — good for floating-point metrics

  MULTI-CODEC CHAINING:
    CODEC(DoubleDelta, LZ4) — apply DoubleDelta then LZ4
    ClickHouse applies codecs left-to-right on write, right-to-left on read.
    Delta/DoubleDelta/Gorilla are "transforming" codecs (change byte patterns).
    LZ4/ZSTD are "compressing" codecs (reduce size). Chain them for best results.

WHAT THIS SCRIPT MEASURES:
  - Creates 3 tables: LZ4, ZSTD(1), ZSTD(6)
  - Inserts identical data from the raw MergeTree table
  - Queries system.columns for compressed/uncompressed byte sizes
  - Measures INSERT duration as a proxy for write speed
  - Prints a comparison table

RESULTS INTERPRETATION:
  - LZ4: ~100-150 MB/s compression speed. Compression ratio ~2-4x.
  - ZSTD(1): ~50-80 MB/s. Ratio ~3-6x. Good balance.
  - ZSTD(6): ~15-25 MB/s. Ratio ~4-8x. Best size, slowest write.
  For analytics (read-heavy), ZSTD(3) is a common production sweet spot.

USAGE:
  python pipeline/03_codec_comparison.py
  python pipeline/03_codec_comparison.py --rows 1000000
"""

import argparse
import os
import time
from dataclasses import dataclass
from typing import Optional

import clickhouse_connect
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

# ============================================================
#  CONFIGURATION
# ============================================================
CH_HOST     = os.getenv("CH_HOST", "localhost")
CH_PORT     = int(os.getenv("CH_HTTP_PORT", "8123"))
CH_USER     = os.getenv("CH_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_DEFAULT_PASSWORD", "")
CH_DATABASE = os.getenv("CLICKHOUSE_DB", "nyc_taxi")

console = Console()


# ============================================================
#  TABLE DEFINITIONS FOR EACH CODEC
# ============================================================
CODEC_TABLES = {
    "lz4": {
        "label": "LZ4 (Default)",
        "table": "codec_test_lz4",
        "codec": "LZ4",
        "time_codec": "DoubleDelta, LZ4",
        "float_codec": "Gorilla, LZ4",
    },
    "zstd1": {
        "label": "ZSTD(1) — Level 1",
        "table": "codec_test_zstd1",
        "codec": "ZSTD(1)",
        "time_codec": "DoubleDelta, ZSTD(1)",
        "float_codec": "Gorilla, ZSTD(1)",
    },
    "zstd6": {
        "label": "ZSTD(6) — Level 6",
        "table": "codec_test_zstd6",
        "codec": "ZSTD(6)",
        "time_codec": "DoubleDelta, ZSTD(6)",
        "float_codec": "Gorilla, ZSTD(6)",
    },
}

CREATE_TABLE_TEMPLATE = """
CREATE TABLE IF NOT EXISTS nyc_taxi.{table_name}
(
    vendor_id               LowCardinality(String)          CODEC({codec}),
    tpep_pickup_datetime    DateTime                        CODEC({time_codec}),
    tpep_dropoff_datetime   DateTime                        CODEC({time_codec}),
    passenger_count         Nullable(UInt8)                 CODEC({codec}),
    trip_distance           Float32                         CODEC({float_codec}),
    pu_location_id          UInt16                          CODEC(Delta, {codec}),
    do_location_id          UInt16                          CODEC(Delta, {codec}),
    payment_type            UInt8                           CODEC({codec}),
    fare_amount             Decimal(10, 2)                  CODEC({codec}),
    tip_amount              Decimal(10, 2)                  CODEC({codec}),
    total_amount            Decimal(10, 2)                  CODEC({codec})
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(tpep_pickup_datetime)
ORDER BY (tpep_pickup_datetime, pu_location_id, do_location_id)
SETTINGS index_granularity = 8192
"""

INSERT_TEMPLATE = """
INSERT INTO nyc_taxi.{table_name}
SELECT
    vendor_id,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    pu_location_id,
    do_location_id,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount
FROM nyc_taxi.yellow_trips_raw
LIMIT {rows}
"""


# ============================================================
#  COLUMN SIZE QUERY
#  Reads from system.columns — ClickHouse's internal column metadata.
#  compressed_bytes = actual bytes on disk (after codec)
#  uncompressed_bytes = logical bytes (before codec)
# ============================================================
def get_column_sizes(client, table_name: str) -> list[dict]:
    result = client.query("""
        SELECT
            name,
            type,
            data_compressed_bytes,
            data_uncompressed_bytes,
            round(data_uncompressed_bytes / greatest(data_compressed_bytes, 1), 2) AS ratio
        FROM system.columns
        WHERE database = {db:String}
          AND table = {tbl:String}
        ORDER BY data_compressed_bytes DESC
    """, parameters={"db": CH_DATABASE, "tbl": table_name})
    return [
        {
            "column": r[0],
            "type": r[1],
            "compressed_bytes": r[2],
            "uncompressed_bytes": r[3],
            "ratio": r[4],
        }
        for r in result.result_rows
    ]


def format_bytes(b: int) -> str:
    if b >= 1024**3: return f"{b/1024**3:.2f} GB"
    if b >= 1024**2: return f"{b/1024**2:.2f} MB"
    if b >= 1024:    return f"{b/1024:.2f} KB"
    return f"{b} B"


# ============================================================
#  MAIN BENCHMARK
# ============================================================
def run_benchmark(client, rows: int):
    console.print(Panel.fit(
        f"[bold cyan]Codec Compression Benchmark[/bold cyan]\n"
        f"Comparing LZ4 vs ZSTD(1) vs ZSTD(6)\n"
        f"Rows per test: {rows:,}",
        title="Benchmark Config",
    ))

    # Check source data exists
    count_result = client.query(
        "SELECT count() FROM nyc_taxi.yellow_trips_raw"
    )
    source_rows = count_result.first_row[0]
    if source_rows == 0:
        console.print("[red]✗ No data in yellow_trips_raw. Run pipeline first.[/red]")
        return
    console.print(f"[green]✓[/green] Source: {source_rows:,} rows in yellow_trips_raw\n")

    benchmark_results = {}

    for codec_key, codec_cfg in CODEC_TABLES.items():
        label = codec_cfg["label"]
        table = codec_cfg["table"]
        console.print(f"[bold]Testing: {label}[/bold]")

        # 1. Drop and recreate table
        client.command(f"DROP TABLE IF EXISTS nyc_taxi.{table}")
        client.command(CREATE_TABLE_TEMPLATE.format(
            table_name=table,
            codec=codec_cfg["codec"],
            time_codec=codec_cfg["time_codec"],
            float_codec=codec_cfg["float_codec"],
        ))
        console.print(f"  [dim]Created table {table}[/dim]")

        # 2. Measure INSERT time
        start = time.perf_counter()
        client.command(INSERT_TEMPLATE.format(table_name=table, rows=rows))
        # Force merge to get accurate sizes (merges combine parts + recompresses)
        client.command(f"OPTIMIZE TABLE nyc_taxi.{table} FINAL")
        elapsed = time.perf_counter() - start
        console.print(f"  [dim]Insert + optimize: {elapsed:.2f}s[/dim]")

        # 3. Get column sizes
        col_sizes = get_column_sizes(client, table)
        total_compressed   = sum(c["compressed_bytes"]   for c in col_sizes)
        total_uncompressed = sum(c["uncompressed_bytes"] for c in col_sizes)
        overall_ratio = round(total_uncompressed / max(total_compressed, 1), 2)

        benchmark_results[codec_key] = {
            "label": label,
            "elapsed_sec": round(elapsed, 2),
            "total_compressed": total_compressed,
            "total_uncompressed": total_uncompressed,
            "overall_ratio": overall_ratio,
            "col_sizes": col_sizes,
            "rows_per_sec": round(rows / elapsed),
        }
        console.print(f"  [green]Total compressed: {format_bytes(total_compressed)} "
                      f"(ratio: {overall_ratio}x)[/green]")

    # ── Overall Comparison Table ─────────────────────────────────
    console.print("\n")
    summary = Table(
        title="📊 Codec Comparison Summary",
        show_header=True,
        header_style="bold magenta",
        show_lines=True,
    )
    summary.add_column("Codec",             style="cyan",   min_width=18)
    summary.add_column("Uncompressed",      justify="right")
    summary.add_column("Compressed",        justify="right", style="green")
    summary.add_column("Ratio",             justify="right", style="yellow")
    summary.add_column("Write Speed",       justify="right")
    summary.add_column("Rows/sec",          justify="right")

    for k, r in benchmark_results.items():
        rows_s = r["rows_per_sec"]
        speed_color = "green" if rows_s > 1_000_000 else "yellow" if rows_s > 500_000 else "red"
        summary.add_row(
            r["label"],
            format_bytes(r["total_uncompressed"]),
            format_bytes(r["total_compressed"]),
            f"{r['overall_ratio']}x",
            f"[{speed_color}]{r['elapsed_sec']}s[/{speed_color}]",
            f"[{speed_color}]{rows_s:,}[/{speed_color}]",
        )
    console.print(summary)

    # ── Per-Column Breakdown (most interesting columns) ───────────
    console.print("\n[bold]Per-Column Breakdown (LZ4 vs ZSTD6)[/bold]")
    col_table = Table(show_header=True, header_style="bold blue", show_lines=True)
    col_table.add_column("Column")
    col_table.add_column("LZ4 Size",    justify="right")
    col_table.add_column("LZ4 Ratio",   justify="right")
    col_table.add_column("ZSTD6 Size",  justify="right", style="green")
    col_table.add_column("ZSTD6 Ratio", justify="right", style="green")
    col_table.add_column("Space Saved", justify="right", style="yellow")

    lz4_cols   = {c["column"]: c for c in benchmark_results["lz4"]["col_sizes"]}
    zstd6_cols = {c["column"]: c for c in benchmark_results["zstd6"]["col_sizes"]}

    for col_name in lz4_cols:
        lz4 = lz4_cols[col_name]
        z6  = zstd6_cols.get(col_name, {})
        if not z6:
            continue
        saved = lz4["compressed_bytes"] - z6["compressed_bytes"]
        saved_pct = round(saved / max(lz4["compressed_bytes"], 1) * 100, 1)
        col_table.add_row(
            col_name,
            format_bytes(lz4["compressed_bytes"]),
            f"{lz4['ratio']}x",
            format_bytes(z6["compressed_bytes"]),
            f"{z6['ratio']}x",
            f"{saved_pct}% smaller" if saved > 0 else f"[red]{abs(saved_pct)}% larger[/red]",
        )
    console.print(col_table)

    # Recommendation
    console.print(Panel(
        "[bold]Recommendation:[/bold]\n"
        "• Use [cyan]CODEC(DoubleDelta, LZ4)[/cyan] for timestamp columns (best speed)\n"
        "• Use [cyan]CODEC(ZSTD(3))[/cyan] for string/categorical columns (good ratio)\n"
        "• Use [cyan]CODEC(Gorilla, LZ4)[/cyan] for float metrics\n"
        "• Use [cyan]CODEC(Delta, ZSTD(1))[/cyan] for slowly-changing integers\n"
        "• For read-heavy OLAP: [green]ZSTD(3)[/green] is the production sweet spot",
        title="💡 Codec Recommendation",
        border_style="green",
    ))


# ============================================================
#  CLI
# ============================================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Benchmark ClickHouse compression codecs"
    )
    parser.add_argument("--rows", type=int, default=2_000_000,
                        help="Number of rows to use for benchmark (default: 2M)")
    args = parser.parse_args()

    client = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD
    )
    run_benchmark(client, args.rows)
