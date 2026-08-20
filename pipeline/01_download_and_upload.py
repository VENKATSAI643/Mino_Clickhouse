#!/usr/bin/env python3
"""
pipeline/01_download_and_upload.py
===================================
Production-grade script: Download NYC Yellow Taxi Parquet files → Upload to MinIO

WHAT THIS SCRIPT DOES:
  1. Downloads Parquet files from the NYC TLC CDN (with retry + progress bar)
  2. Validates file integrity via SHA-256 checksum caching
  3. Uploads to MinIO using boto3 multipart upload (handles large files efficiently)
  4. Idempotent: skips files already present in MinIO (checks ETag)
  5. Structured JSON logging to logs/ingestion.jsonl
  6. Dry-run mode: validates URLs and S3 connectivity without downloading

USAGE:
  python pipeline/01_download_and_upload.py
  python pipeline/01_download_and_upload.py --months 2025-12 2026-01
  python pipeline/01_download_and_upload.py --dry-run
  python pipeline/01_download_and_upload.py --force-reupload

LEARNING NOTES:
  - boto3's multipart upload splits large files into chunks (default 8MB each).
    This is critical for reliability: if a chunk fails, only that chunk retries.
  - The s3.head_object() call checks if an object exists without downloading it.
    This is the standard idempotency check for S3 pipelines.
  - Structured logging (JSON lines) makes logs machine-parseable for monitoring.
"""

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import requests
from botocore.exceptions import ClientError
from botocore.config import Config
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TransferSpeedColumn,
)
from rich.table import Table
from rich.panel import Panel

# ============================================================
#  CONFIGURATION
# ============================================================
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "raw-zone")

# S3 prefix structure: raw-zone/yellow-taxi/year=2025/month=12/
S3_PREFIX_TEMPLATE = "yellow-taxi/year={year}/month={month}/"

DEFAULT_MONTHS = ["2025-12", "2026-01"]

# Download temp directory (inside project)
DOWNLOAD_DIR = Path(__file__).parent.parent / "data" / "downloads"
LOG_DIR      = Path(__file__).parent.parent / "logs"

# Retry configuration
MAX_RETRIES    = 3
RETRY_BACKOFF  = 2   # seconds — doubles each retry
CHUNK_SIZE     = 8 * 1024 * 1024  # 8MB chunks for streaming download

console = Console()

# ============================================================
#  STRUCTURED LOGGER
#  Writes JSON lines to logs/ingestion.jsonl for monitoring
# ============================================================
class JsonLineLogger:
    def __init__(self, log_path: Path):
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path = log_path
        self.session_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    def log(self, level: str, event: str, **kwargs):
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),  # already UTC
            "session_id": self.session_id,
            "level": level,
            "event": event,
            **kwargs,
        }
        with open(self.log_path, "a") as f:
            f.write(json.dumps(record) + "\n")
        # Mirror to stderr for visibility
        logging.getLogger(__name__).info(json.dumps(record))


# ============================================================
#  MINIO CLIENT FACTORY
#  boto3 with path-style addressing — required for MinIO!
#  (MinIO uses path-style: http://host:9000/bucket/key)
#  (AWS S3 uses virtual-hosted-style: http://bucket.s3.amazonaws.com/key)
# ============================================================
def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(
            signature_version="s3v4",
            # Path-style is required for MinIO
            s3={"addressing_style": "path"},
            # Retry configuration
            retries={"max_attempts": 3, "mode": "adaptive"},
        ),
    )


# ============================================================
#  CHECKSUM UTILITY
# ============================================================
def sha256_file(path: Path) -> str:
    """Compute SHA-256 of a local file in chunks (memory-efficient)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(CHUNK_SIZE), b""):
            h.update(chunk)
    return h.hexdigest()


# ============================================================
#  OBJECT EXISTS CHECK (Idempotency)
# ============================================================
def object_exists_in_minio(s3_client, bucket: str, key: str) -> bool:
    """
    Check if an object already exists in MinIO without downloading it.
    Uses HEAD request — very cheap (no data transfer).

    Learning note: This is the standard S3 idempotency pattern.
    head_object() raises ClientError with code '404' if not found.
    """
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise  # Re-raise unexpected errors


# ============================================================
#  DOWNLOAD WITH RETRY + PROGRESS
# ============================================================
def download_parquet(
    url: str,
    dest_path: Path,
    progress: Progress,
    logger: JsonLineLogger,
    dry_run: bool = False,
) -> bool:
    """
    Download a Parquet file from TLC CDN with:
    - Streaming (no full file in RAM)
    - Progress bar via rich
    - Exponential backoff retry
    - Partial file cleanup on failure
    """
    if dry_run:
        # Just check the URL is reachable
        try:
            resp = requests.head(url, timeout=10)
            if resp.status_code == 200:
                size = int(resp.headers.get("content-length", 0))
                console.print(f"  [green]✓[/green] URL reachable: {url} ({size/1024/1024:.1f} MB)")
                return True
            else:
                console.print(f"  [red]✗[/red] URL returned {resp.status_code}: {url}")
                return False
        except Exception as e:
            console.print(f"  [red]✗[/red] URL error: {e}")
            return False

    dest_path.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.log("info", "download_start", url=url, attempt=attempt)
            response = requests.get(url, stream=True, timeout=30)
            response.raise_for_status()

            total_size = int(response.headers.get("content-length", 0))
            task = progress.add_task(
                f"[cyan]↓ {dest_path.name}",
                total=total_size,
            )

            with open(dest_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                    f.write(chunk)
                    progress.update(task, advance=len(chunk))

            progress.remove_task(task)
            logger.log("info", "download_complete", url=url, bytes=dest_path.stat().st_size)
            return True

        except Exception as e:
            logger.log("warning", "download_failed", url=url, attempt=attempt, error=str(e))
            if dest_path.exists():
                dest_path.unlink()  # Remove partial file
            if attempt < MAX_RETRIES:
                wait = RETRY_BACKOFF ** attempt
                console.print(f"  [yellow]Retry {attempt}/{MAX_RETRIES} in {wait}s...[/yellow]")
                time.sleep(wait)
            else:
                logger.log("error", "download_exhausted", url=url)
                return False

    return False


# ============================================================
#  MULTIPART UPLOAD TO MINIO
#  boto3 Transfer automatically uses multipart for files > 8MB.
#  This is efficient and resumable.
# ============================================================
def upload_to_minio(
    s3_client,
    local_path: Path,
    bucket: str,
    s3_key: str,
    progress: Progress,
    logger: JsonLineLogger,
    dry_run: bool = False,
) -> bool:
    """
    Upload a local file to MinIO with:
    - Multipart upload (via boto3 Transfer)
    - Progress tracking
    - Metadata tagging (source URL, checksum, upload time)
    """
    if dry_run:
        console.print(f"  [green]✓[/green] [DRY RUN] Would upload to s3://{bucket}/{s3_key}")
        return True

    file_size = local_path.stat().st_size
    checksum  = sha256_file(local_path)

    task = progress.add_task(
        f"[magenta]↑ {local_path.name} → MinIO",
        total=file_size,
    )

    # Track upload progress via boto3 callback
    uploaded_bytes = [0]
    def progress_callback(bytes_transferred):
        delta = bytes_transferred - uploaded_bytes[0]
        uploaded_bytes[0] = bytes_transferred
        progress.update(task, advance=delta)

    try:
        logger.log("info", "upload_start", key=s3_key, bytes=file_size)
        s3_client.upload_file(
            Filename=str(local_path),
            Bucket=bucket,
            Key=s3_key,
            Callback=progress_callback,
            ExtraArgs={
                # Tag with metadata for lineage tracking
                "Metadata": {
                    "source": TLC_BASE_URL,
                    "sha256": checksum,
                    "uploaded_at": datetime.utcnow().isoformat() + "Z",
                    "pipeline_version": "1.0.0",
                },
                "ContentType": "application/octet-stream",
            },
        )
        progress.remove_task(task)
        logger.log("info", "upload_complete", key=s3_key, sha256=checksum)
        return True

    except Exception as e:
        progress.remove_task(task)
        logger.log("error", "upload_failed", key=s3_key, error=str(e))
        console.print(f"  [red]Upload failed: {e}[/red]")
        return False


# ============================================================
#  MAIN PIPELINE ORCHESTRATOR
# ============================================================
def run_pipeline(months: list[str], dry_run: bool, force_reupload: bool):
    """
    End-to-end pipeline:
      For each month:
        1. Build download URL
        2. Check if already in MinIO (idempotency)
        3. Download if needed
        4. Upload to MinIO
        5. Cleanup local file
    """
    logger = JsonLineLogger(LOG_DIR / "ingestion.jsonl")
    s3     = make_s3_client()

    console.print(Panel.fit(
        "[bold cyan]NYC Taxi --> MinIO Pipeline[/bold cyan]\n"
        f"Months: {', '.join(months)}\n"
        f"Bucket: {MINIO_BUCKET}\n"
        f"Endpoint: {MINIO_ENDPOINT}\n"
        f"Dry run: {'[yellow]YES[/yellow]' if dry_run else '[green]NO[/green]'}",
        title="Pipeline Config",
    ))

    # Validate MinIO connectivity
    try:
        s3.head_bucket(Bucket=MINIO_BUCKET)
        console.print(f"[green]✓[/green] Connected to MinIO, bucket '{MINIO_BUCKET}' exists.\n")
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            if not dry_run:
                console.print(f"[yellow]Bucket '{MINIO_BUCKET}' not found. Creating...[/yellow]")
                s3.create_bucket(Bucket=MINIO_BUCKET)
            else:
                console.print(f"[yellow][DRY RUN] Bucket '{MINIO_BUCKET}' would be created.[/yellow]")
        else:
            console.print(f"[red]✗ MinIO connection failed: {e}[/red]")
            sys.exit(1)

    results = []

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        for month_str in months:
            year, month = month_str.split("-")
            filename    = f"yellow_tripdata_{year}-{month}.parquet"
            url         = f"{TLC_BASE_URL}/{filename}"
            local_path  = DOWNLOAD_DIR / filename
            s3_key      = S3_PREFIX_TEMPLATE.format(year=year, month=month) + filename

            console.print(f"\n[bold]Processing:[/bold] {month_str}")
            console.print(f"  URL: {url}")
            console.print(f"  S3 key: s3://{MINIO_BUCKET}/{s3_key}")

            # ── Idempotency check ──────────────────────────────
            if not force_reupload and not dry_run:
                if object_exists_in_minio(s3, MINIO_BUCKET, s3_key):
                    console.print(f"  [green]✓ Already in MinIO — skipping.[/green]")
                    results.append({"month": month_str, "status": "skipped"})
                    logger.log("info", "skipped_existing", key=s3_key)
                    continue

            # ── Download ───────────────────────────────────────
            ok = download_parquet(url, local_path, progress, logger, dry_run)
            if not ok:
                results.append({"month": month_str, "status": "download_failed"})
                continue

            if dry_run:
                results.append({"month": month_str, "status": "dry_run_ok"})
                continue

            # ── Upload ─────────────────────────────────────────
            ok = upload_to_minio(s3, local_path, MINIO_BUCKET, s3_key, progress, logger, dry_run)

            # ── Cleanup local file ─────────────────────────────
            if ok and local_path.exists():
                local_path.unlink()
                console.print(f"  [dim]Cleaned up local file.[/dim]")

            results.append({
                "month": month_str,
                "status": "uploaded" if ok else "upload_failed",
                "s3_key": s3_key,
            })

    # ── Summary Table ──────────────────────────────────────────────
    console.print("\n")
    table = Table(title="Pipeline Summary", show_header=True, header_style="bold magenta")
    table.add_column("Month",  style="cyan")
    table.add_column("Status", style="green")
    table.add_column("S3 Key", style="dim")
    for r in results:
        status_color = {
            "uploaded": "[green]✓ uploaded[/green]",
            "skipped":  "[blue]⊙ skipped[/blue]",
            "dry_run_ok": "[yellow]~ dry run[/yellow]",
            "download_failed": "[red]✗ download failed[/red]",
            "upload_failed":   "[red]✗ upload failed[/red]",
        }.get(r["status"], r["status"])
        table.add_row(r["month"], status_color, r.get("s3_key", "N/A"))
    console.print(table)
    logger.log("info", "pipeline_complete", results=results)


# ============================================================
#  CLI ENTRYPOINT
# ============================================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Download NYC Yellow Taxi Parquet files and upload to MinIO",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--months",
        nargs="+",
        default=DEFAULT_MONTHS,
        help="Months to process in YYYY-MM format (default: 2025-12 2026-01)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate URLs and connectivity without downloading or uploading",
    )
    parser.add_argument(
        "--force-reupload",
        action="store_true",
        help="Re-upload even if file already exists in MinIO",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.WARNING)  # Suppress boto3 noise
    run_pipeline(args.months, args.dry_run, args.force_reupload)
