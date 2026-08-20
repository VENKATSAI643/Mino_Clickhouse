# ============================================================
#  Makefile — NYC Taxi MinIO + ClickHouse Project
#  Convenience commands for common operations
#
#  Usage:
#    make up          # Start all Docker services
#    make down        # Stop all services
#    make download    # Download Parquet files and upload to MinIO
#    make load        # Load from MinIO into ClickHouse
#    make schema      # Apply all SQL schemas in order
#    make dashboard   # Launch Streamlit dashboard
#    make ch-shell    # Open ClickHouse interactive client
#    make status      # Check health of all services
# ============================================================

.PHONY: up down logs status download load schema dashboard ch-shell minio-ui bench clean help

# Load environment variables from .env
include .env
export

# ── Infrastructure ────────────────────────────────────────────
up:
	@echo "🚀 Starting MinIO + ClickHouse stack..."
	docker compose up -d
	@echo ""
	@echo "✅ Services starting. Waiting for health checks..."
	@sleep 10
	$(MAKE) status

down:
	@echo "🛑 Stopping all services..."
	docker compose down

down-volumes:
	@echo "⚠️  Stopping services AND removing all data volumes..."
	docker compose down -v

logs:
	docker compose logs -f --tail=50

logs-ch:
	docker compose logs -f clickhouse --tail=100

logs-minio:
	docker compose logs -f minio --tail=50

# ── Health Status ─────────────────────────────────────────────
status:
	@echo "=== Service Status ==="
	@docker compose ps
	@echo ""
	@echo "=== ClickHouse Health ==="
	@curl -s http://localhost:8123/ping && echo " ✅ ClickHouse OK" || echo " ❌ ClickHouse not ready"
	@echo ""
	@echo "=== MinIO Health ==="
	@curl -s http://localhost:9000/minio/health/live && echo " ✅ MinIO OK" || echo " ❌ MinIO not ready"

# ── Data Pipeline ─────────────────────────────────────────────
download:
	@echo "📥 Downloading NYC Taxi Parquet files → MinIO..."
	python pipeline/01_download_and_upload.py --months 2025-12 2026-01

download-dry:
	@echo "🔍 Dry run: validating URLs and MinIO connectivity..."
	python pipeline/01_download_and_upload.py --months 2025-12 2026-01 --dry-run

load:
	@echo "🔄 Loading Parquet from MinIO → ClickHouse..."
	python pipeline/02_load_minio_to_clickhouse.py --months 2025-12 2026-01

load-dry:
	python pipeline/02_load_minio_to_clickhouse.py --months 2025-12 2026-01 --dry-run

load-force:
	@echo "⚠️  Force reloading (drops existing partitions)..."
	python pipeline/02_load_minio_to_clickhouse.py --months 2025-12 2026-01 --force-reload

# ── ClickHouse Schema ─────────────────────────────────────────
schema:
	@echo "📐 Applying ClickHouse schemas in order..."
	@for f in sql/01_create_database.sql sql/02_mergetree_raw.sql sql/03_replacing_mergetree.sql sql/04_summing_mergetree.sql sql/05_aggregating_mergetree.sql sql/06_materialized_view.sql sql/08_users_and_roles.sql; do \
		echo "  Applying $$f..."; \
		docker exec -i clickhouse clickhouse-client --password=$(CLICKHOUSE_DEFAULT_PASSWORD) < $$f; \
	done
	@echo "✅ Schema applied."

# ── Benchmarks ────────────────────────────────────────────────
bench:
	@echo "🏎️  Running codec comparison benchmark..."
	python pipeline/03_codec_comparison.py --rows 2000000

# ── Dashboard ─────────────────────────────────────────────────
dashboard:
	@echo "📊 Starting Streamlit dashboard at http://localhost:8501"
	streamlit run dashboard/app.py \
		--server.port 8501 \
		--server.headless true \
		--theme.base dark \
		--theme.primaryColor "#6366f1"

# ── ClickHouse Shell ──────────────────────────────────────────
ch-shell:
	@echo "💻 Opening ClickHouse interactive shell..."
	docker exec -it clickhouse clickhouse-client \
		--user default \
		--password $(CLICKHOUSE_DEFAULT_PASSWORD) \
		--database nyc_taxi \
		--multiline

ch-shell-analyst:
	docker exec -it clickhouse clickhouse-client \
		--user analyst \
		--password $(ANALYST_PASSWORD) \
		--database nyc_taxi

ch-query:
	@echo "Run: make ch-query SQL='SELECT count() FROM yellow_trips_raw'"
	docker exec clickhouse clickhouse-client \
		--password $(CLICKHOUSE_DEFAULT_PASSWORD) \
		--query "$(SQL)"

# ── MinIO ─────────────────────────────────────────────────────
minio-ui:
	@echo "🌐 MinIO Console: http://localhost:9001"
	@echo "   User: $(MINIO_ROOT_USER)"
	@echo "   Pass: $(MINIO_ROOT_PASSWORD)"

minio-ls:
	docker exec mc mc ls local/raw-zone --recursive

# ── Install Dependencies ──────────────────────────────────────
install:
	pip install -r requirements.txt
	pip install -r dashboard/requirements.txt

# ── Full Setup (one command) ──────────────────────────────────
setup: up install
	@echo "⏳ Waiting 30s for services to be fully ready..."
	@sleep 30
	$(MAKE) download
	$(MAKE) schema
	$(MAKE) load
	@echo ""
	@echo "🎉 Setup complete!"
	@echo "   MinIO UI:   http://localhost:9001"
	@echo "   Dashboard:  run 'make dashboard'"
	@echo "   CH Shell:   run 'make ch-shell'"

# ── Cleanup ───────────────────────────────────────────────────
clean:
	@echo "🧹 Cleaning temp data..."
	rm -rf data/downloads/*.parquet
	rm -rf logs/*.jsonl

# ── Help ──────────────────────────────────────────────────────
help:
	@echo "Available commands:"
	@echo "  make up           Start Docker services"
	@echo "  make down         Stop Docker services"
	@echo "  make status       Check service health"
	@echo "  make download     Download Parquet → MinIO"
	@echo "  make load         Load MinIO → ClickHouse"
	@echo "  make schema       Apply SQL schemas"
	@echo "  make bench        Run codec benchmark"
	@echo "  make dashboard    Start Streamlit UI"
	@echo "  make ch-shell     Open ClickHouse CLI"
	@echo "  make setup        Full one-command setup"
	@echo "  make clean        Remove temp files"
