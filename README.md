# 🚕 NYC Taxi Data Warehouse — MinIO + ClickHouse Deep Dive

A production-grade local data warehouse using **MinIO** (S3 equivalent) as the raw data
lake and **ClickHouse** (columnar OLAP engine) as the warehouse.  
Loads NYC Yellow Taxi Parquet data for **December 2025** and **January 2026**.

> **Environment:** Docker Desktop + WSL2 · Python virtual environment inside WSL

---

## 📐 Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                     Docker Compose Stack                     │
│                                                              │
│  MinIO (raw lake)   ─── S3 API ──►  ClickHouse (warehouse)  │
│  Port 9000 / 9001                   Port 8123 / 19000        │
│                                                              │
│  Python Pipeline (WSL venv):                                 │
│    01  TLC CDN  -->  MinIO   (download + upload)             │
│    02  MinIO    -->  ClickHouse  (via s3() table function)   │
│    03  Codec benchmark  (LZ4 vs ZSTD)                        │
│                                                              │
│  Streamlit Dashboard: Port 8501                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 🖥️ Environment Setup (WSL2 + Python venv)

All Python work runs **inside WSL**, not in Windows PowerShell.
Docker Desktop must have WSL2 integration enabled for your distro.

### 1. Open a WSL terminal

```bash
# From Windows — open your WSL distro (Ubuntu / Debian / etc.)
wsl
```

### 2. Navigate to the project

The Windows drive `E:\` is mounted at `/mnt/e/` inside WSL:

```bash
cd "/mnt/e/Personal/MinIo and ClickHouse"
```

> **Tip:** Add an alias to your `~/.bashrc` for convenience:
> ```bash
> alias cdtaxi='cd "/mnt/e/Personal/MinIo and ClickHouse"'
> ```

### 3. Create and activate the Python virtual environment

```bash
# Create the venv (one-time setup)
python3 -m venv .venv

# Activate it — required every new terminal session
source .venv/bin/activate

# Verify Python is from the venv
which python
# Expected: /mnt/e/Personal/MinIo and ClickHouse/.venv/bin/python
```

### 4. Install Python dependencies

```bash
# With venv active:
pip install -r requirements.txt
```

---

## 🚀 Quick Start

### Step 1 — Start Docker services

Run this from your WSL terminal (Docker commands work the same since WSL2 has Docker integration):

```bash
cd "/mnt/e/Personal/MinIo and ClickHouse"
docker compose up -d
```

Wait ~30 seconds, then verify:

```bash
docker compose ps
```

**Expected output:**
```
NAME         STATUS           PORTS
clickhouse   Up (healthy)     0.0.0.0:8123->8123/tcp, 0.0.0.0:19000->9000/tcp
minio        Up (healthy)     0.0.0.0:9000-9001->9000-9001/tcp
```

> If ClickHouse shows `(health: starting)` — wait 30 more seconds. It takes ~60s on first boot.

### Step 2 — Activate venv (every new terminal)

```bash
source .venv/bin/activate
# Prompt changes to: (.venv) user@machine:...
```

### Step 3 — Download NYC Taxi data → MinIO

```bash
# Dry run first — validates URLs and MinIO connectivity
python pipeline/01_download_and_upload.py --dry-run

# Real run — downloads Dec 2025 (~70 MB) and Jan 2026 (~61 MB) then uploads to MinIO
python pipeline/01_download_and_upload.py
```

This script is **idempotent** — safe to re-run. Already-uploaded files are skipped.

### Step 4 — Apply ClickHouse schemas

The schemas are already applied if you started fresh. To re-apply manually:

```bash
# Apply all SQL files in order using the ClickHouse shell:
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/02_mergetree_raw.sql
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/03_replacing_mergetree.sql
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/04_summing_mergetree.sql
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/05_aggregating_mergetree.sql
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/06_materialized_view.sql
docker exec -i clickhouse clickhouse-client --database nyc_taxi --multiquery < sql/08_users_and_roles.sql
```

Or use the interactive shell for learning:

```bash
docker exec -it clickhouse clickhouse-client --database nyc_taxi
```

### Step 5 — Load data: MinIO → ClickHouse

```bash
# Dry run first — validates connectivity without writing data
python pipeline/02_load_minio_to_clickhouse.py --dry-run

# Real run — streams Parquet from MinIO into ClickHouse via s3() function
python pipeline/02_load_minio_to_clickhouse.py
```

### Step 6 — Launch the Streamlit Dashboard

```bash
# With venv active:
python -m streamlit run dashboard/app.py --server.port 8501

# Then open in your Windows browser:
# http://localhost:8501
```

### Step 7 — Run codec benchmark (optional)

```bash
python pipeline/03_codec_comparison.py --rows 2000000
```

---

## 📁 Project Structure

```
.
├── docker-compose.yml          # Full stack: MinIO + ClickHouse
├── .env                        # Credentials (DO NOT commit)
├── Makefile                    # Convenience targets (Linux/WSL only)
├── requirements.txt            # Python deps for venv
│
├── config/clickhouse/
│   ├── config.xml              # Server config: named collections, timezone, merge_tree
│   └── users.xml               # Profiles and quotas (users managed via SQL)
│
├── pipeline/
│   ├── 01_download_and_upload.py    # TLC CDN --> MinIO (retry, multipart, idempotent)
│   ├── 02_load_minio_to_clickhouse.py  # MinIO --> ClickHouse via s3()
│   └── 03_codec_comparison.py       # LZ4 vs ZSTD(1) vs ZSTD(6) benchmark
│
├── sql/
│   ├── 01_create_database.sql
│   ├── 02_mergetree_raw.sql         # Core MergeTree (partitioning + sorting keys)
│   ├── 03_replacing_mergetree.sql   # Deduplication engine
│   ├── 04_summing_mergetree.sql     # Revenue pre-aggregation
│   ├── 05_aggregating_mergetree.sql # avg/uniq/quantile with *State/*Merge
│   ├── 06_materialized_view.sql     # Auto-incremental aggregation on INSERT
│   ├── 07_explain_queries.sql       # EXPLAIN workshop (index vs full scan)
│   └── 08_users_and_roles.sql       # RBAC: analyst + ingestor + row policy
│
├── dashboard/
│   ├── app.py                  # Streamlit 5-tab dashboard
│   └── requirements.txt
│
└── logs/
    ├── ingestion.jsonl         # Download/upload structured logs
    └── load_pipeline.jsonl     # ClickHouse load structured logs
```

---

## 🔌 Service Endpoints

| Service | URL | Credentials |
|---------|-----|-------------|
| **MinIO Console** | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| **MinIO S3 API** | http://localhost:9000 | same |
| **ClickHouse HTTP** | http://localhost:8123 | `default` / *(no password)* |
| **ClickHouse Play** | http://localhost:8123/play | `default` / *(no password)* |
| **Streamlit Dashboard** | http://localhost:8501 | — |

> **Why no password?** The Docker ClickHouse image auto-manages the `default` user with an
> empty password for local dev. All Python scripts and the dashboard use an empty password by
> default. See `.env` → `CLICKHOUSE_DEFAULT_PASSWORD=` (intentionally blank).

---

## 🧠 Learning Guide

### Phase 1: Understanding MergeTree (Start Here)

Open `sql/02_mergetree_raw.sql` — every comment is a concept explanation.

**Why does `ORDER BY` matter?**
```sql
ORDER BY (tpep_pickup_datetime, pu_location_id, do_location_id)
```
ClickHouse physically sorts data on disk by these columns and builds a sparse index
(one entry per 8,192 rows = one "granule"). A query with a matching filter:

```sql
WHERE tpep_pickup_datetime BETWEEN '2025-12-24' AND '2025-12-25'
  AND pu_location_id = 132
```

...can **skip** 99%+ of the file without reading it. That's the entire performance model.

**Experiment:**
```sql
-- In the ClickHouse shell:
EXPLAIN ESTIMATE
SELECT count() FROM yellow_trips_raw WHERE payment_type = 2;
-- Marks = many (full scan — payment_type not in ORDER BY)

EXPLAIN ESTIMATE
SELECT count() FROM yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-01' AND '2025-12-31';
-- Marks = few (index skip — matches ORDER BY prefix)
```

---

### Phase 2: Engine Comparison

| Engine | When rows merge | What happens | Read syntax |
|--------|----------------|--------------|-------------|
| `MergeTree` | Always | Nothing special | Normal `SELECT` |
| `ReplacingMergeTree` | On merge | Keeps latest version per key | `SELECT ... FINAL` or `argMax()` |
| `SummingMergeTree` | On merge | Sums numeric columns | Always use `sum(col)` in queries |
| `AggregatingMergeTree` | On merge | Combines `*State` blobs | `SELECT *Merge(col)` |

---

### Phase 3: The `s3()` Table Function

The load script streams Parquet directly from MinIO into ClickHouse — no local download:

```sql
INSERT INTO nyc_taxi.yellow_trips_raw
SELECT * FROM s3(
    'http://minio:9000/raw-zone/yellow-taxi/year=2025/month=12/yellow_tripdata_2025-12.parquet',
    'minioadmin',
    'minioadmin123',
    'Parquet'
)
```

**Why this is powerful:**
- ClickHouse reads Parquet directly from MinIO — Python is just the orchestrator
- Column projection and row filtering pushed into Parquet reads (predicate pushdown)
- Parallelized automatically across ClickHouse threads
- Swap the URL and credentials → works identically against real AWS S3

---

### Phase 4: EXPLAIN Workshop

```bash
# Open the ClickHouse interactive shell:
docker exec -it clickhouse clickhouse-client --database nyc_taxi
```

```sql
-- Step 1: Full scan (no index help)
EXPLAIN ESTIMATE
SELECT count() FROM yellow_trips_raw WHERE payment_type = 2;

-- Step 2: Partition pruning only
EXPLAIN ESTIMATE
SELECT count() FROM yellow_trips_raw
WHERE toYYYYMM(tpep_pickup_datetime) = 202512;

-- Step 3: Sorting key range scan (best — uses sparse index)
EXPLAIN ESTIMATE
SELECT count() FROM yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-01' AND '2025-12-31';
```

Compare the `Marks` column — lower = fewer granules read = faster.

**Golden rule:** Don't wrap an ORDER BY column in a function inside WHERE:
```sql
-- BREAKS index (function result not indexed):
WHERE toHour(tpep_pickup_datetime) = 8

-- USES index (range on raw column):
WHERE tpep_pickup_datetime >= '2025-12-01 08:00:00'
  AND tpep_pickup_datetime <  '2025-12-01 09:00:00'
```

See `sql/07_explain_queries.sql` for the full workshop with annotated examples.

---

### Phase 5: Codec Benchmark

```bash
# With venv active:
python pipeline/03_codec_comparison.py --rows 2000000
```

Expected results (approximate, hardware-dependent):

| Codec | Storage | Ratio | Write Speed |
|-------|---------|-------|-------------|
| LZ4 | ~180 MB | 3.2x | ~2M rows/s |
| ZSTD(1) | ~140 MB | 4.1x | ~1.5M rows/s |
| ZSTD(6) | ~110 MB | 5.2x | ~500K rows/s |

**Production recommendation:**
- `ZSTD(3)` — best balance for most columns
- `DoubleDelta, LZ4` — for timestamp columns (dramatically better)
- `Gorilla, LZ4` — for float/distance columns

---

## 🔒 Users & Roles

Users are created via SQL in `sql/08_users_and_roles.sql`.

| User | Role | Permissions |
|------|------|-------------|
| `default` | Admin | Full access (no password for local dev) |
| `analyst` | `analyst_role` | SELECT on `nyc_taxi.*` |
| `ingestor` | `ingestor_role` | INSERT on `yellow_trips_raw` |
| `pipeline_user` | `pipeline_role` | SELECT + INSERT on `nyc_taxi.*` |
| `vendor1_analyst` | Row policy | SELECT filtered to `vendor_id = '1'` |

Test RBAC from WSL:
```bash
# Verify analyst cannot INSERT (should get ACCESS_DENIED)
docker exec -it clickhouse clickhouse-client \
  --user analyst --password analyst_pass_2025 \
  --query "INSERT INTO nyc_taxi.yellow_trips_raw VALUES ()"
```

---

## 🗄️ Data: NYC Yellow Taxi

| Field | Value |
|-------|-------|
| **Source** | NYC TLC Trip Record Data |
| **CDN** | `https://d37ci6vzurychx.cloudfront.net/trip-data/` |
| **Dec 2025** | `yellow_tripdata_2025-12.parquet` (~70 MB compressed) |
| **Jan 2026** | `yellow_tripdata_2026-01.parquet` (~61 MB compressed) |
| **Data dictionary** | [TLC PDF](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) |

---

## 🛠️ Troubleshooting

### WSL — venv not found after reopening terminal

```bash
# Always activate after opening a new WSL session:
cd "/mnt/e/Personal/MinIo and ClickHouse"
source .venv/bin/activate
```

### UnicodeEncodeError on Windows terminal

If running scripts from PowerShell (not WSL), set UTF-8 mode:
```powershell
$env:PYTHONUTF8="1"
python pipeline/01_download_and_upload.py
```
From WSL this is not needed — Linux terminals default to UTF-8.

### Docker not found inside WSL

Ensure **WSL integration** is enabled in Docker Desktop:
> Docker Desktop → Settings → Resources → WSL Integration → enable your distro

Then test:
```bash
docker compose ps   # should work from WSL without sudo
```

### ClickHouse shows `unhealthy` on startup

It takes ~60s to fully initialize. Wait and retry:
```bash
watch docker compose ps   # press Ctrl+C when status is 'healthy'
```

### ClickHouse can't reach MinIO (s3() errors)

Both containers must be on the same Docker network:
```bash
docker network inspect minioandclickhouse_warehouse_net
# Both 'clickhouse' and 'minio' should appear in the 'Containers' section
```

### "Too many parts" error on INSERT

```bash
docker exec clickhouse clickhouse-client \
  --query "SELECT count() FROM system.parts WHERE database='nyc_taxi' AND active=1"
# If > 300, wait for background merges or force-merge:
docker exec clickhouse clickhouse-client \
  --database nyc_taxi \
  --query "OPTIMIZE TABLE yellow_trips_raw FINAL"
```

### Port 9000 conflict (MinIO vs ClickHouse native TCP)

```
ClickHouse native TCP is mapped to HOST port 19000 (not 9000).
MinIO S3 API is on port 9000.

Inside WSL:   clickhouse-client --host localhost --port 19000
Via Docker:   docker exec -it clickhouse clickhouse-client   (no --port needed)
```
