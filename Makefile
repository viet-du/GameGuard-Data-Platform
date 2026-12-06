# ──────────────────────────────────────────────────────────────────────────────
# GameGuard Data Platform — Makefile
# Convenience targets for local development and CI.
# ──────────────────────────────────────────────────────────────────────────────

.PHONY: help up down logs ps build restart clean \
        gen-1m gen-10m gen-100m gen-live ingest bronze silver gold detect airflow \
        test lint benchmark eval-detection diagram init-minio setup-kafka

# Default target
help:
	@echo "GameGuard Data Platform — Available targets"
	@echo ""
	@echo "  Infrastructure"
	@echo "    make up          Start all services (docker-compose up -d)"
	@echo "    make down        Stop all services"
	@echo "    make logs        Tail logs from all services"
	@echo "    make ps          Show running containers"
	@echo "    make restart     Restart all services"
	@echo "    make clean       Remove all containers, volumes, and images"
	@echo ""
	@echo "  Generation"
	@echo "    make gen-1m      Generate 1M synthetic events to Kafka"
	@echo "    make gen-10m     Generate 10M synthetic events to Kafka"
	@echo "    make gen-100m    Generate 100M synthetic events to Kafka"
	@echo "    make gen-live    Run 1 live match with 1 hidden cheater (interactive)"
	@echo ""
	@echo "  Pipeline stages"
	@echo "    make ingest      Run event collector (FastAPI)"
	@echo "    make bronze      Run bronze ingest Spark job"
	@echo "    make silver      Run silver transform Spark job"
	@echo "    make gold        Run gold model Spark job"
	@echo "    make detect      Run detection engine"
	@echo "    make airflow     Show Airflow webserver URL"
	@echo ""
	@echo "  Quality"
	@echo "    make test        Run pytest on all services"
	@echo "    make lint        Run ruff/mypy on all services"
	@echo "    make benchmark   Run performance benchmark suite (throughput/latency/storage)"
	@echo "    make eval-detection  Evaluate detection quality (precision/recall/FPR)"
	@echo "    make diagram     Regenerate end-to-end architecture diagram (SVG + PNG)"
	@echo ""
	@echo "  Setup"
	@echo "    make init-minio  Initialize MinIO buckets"
	@echo "    make setup-kafka Create Kafka topics"

# ── Infrastructure ──────────────────────────────────────────────────────────────

up:
	docker compose up -d --build
	@echo "Waiting for services to be healthy..."
	@docker compose ps --format "table {{.Name}}\t{{.Status}}"

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

restart: down up

clean:
	docker compose down -v --remove-orphans
	docker system prune -f

build:
	docker compose build

# ── Generation ─────────────────────────────────────────────────────────────────

gen-1m:
	@echo "Generating 1M events..."
	docker compose run --rm synthetic-generator \
		python -m generator.main --scale 1m --rate 500

gen-10m:
	@echo "Generating 10M events..."
	docker compose run --rm synthetic-generator \
		python -m generator.main --scale 10m --rate 1000

gen-100m:
	@echo "Generating 100M events (this will take a while)..."
	docker compose run --rm synthetic-generator \
		python -m generator.main --scale 100m --rate 2000

# ── Pipeline ───────────────────────────────────────────────────────────────────

ingest:
	docker compose up -d event-collector
	@echo "Event Collector: http://localhost:8000"

bronze:
	docker compose run --rm bronze-ingest \
		python jobs/kafka_to_bronze.py

silver:
	docker compose run --rm silver-transform \
		python jobs/bronze_to_silver.py

gold:
	docker compose run --rm gold-model \
		python jobs/silver_to_gold.py

detect:
	docker compose run --rm detection-engine \
		python batch/spark_batch_detect.py

airflow:
	@echo "Airflow UI: http://localhost:8080"
	@echo "  User: admin"
	@echo "  Password: admin123"

# ── Quality ────────────────────────────────────────────────────────────────────

test:
	@echo "Running pytest across all services..."
	cd services/event_collector && pytest tests/ -v --tb=short
	cd services/synthetic_generator && pytest tests/ -v --tb=short
	cd services/bronze_ingest && pytest tests/ -v --tb=short
	cd services/silver_transform && pytest tests/ -v --tb=short
	cd services/gold_model && pytest tests/ -v --tb=short
	cd services/detection_engine && pytest tests/ -v --tb=short
	cd services/case_management && pytest tests/ -v --tb=short
	cd shared && pytest tests/ -v --tb=short

lint:
	@echo "Running ruff lint..."
	find services shared -name "*.py" | xargs ruff check --fix
	@echo "Running mypy..."
	find services shared -name "*.py" | xargs mypy --ignore-missing-imports

benchmark:
	@echo "Running benchmark suite..."
	bash scripts/benchmark.sh --events 10000 --concurrency 20

# ── Evaluation & documentation ───────────────────────────────────────────────

eval-detection:
	@echo "Evaluating detection quality (precision / recall / FPR)..."
	python3 scripts/evaluate_detection.py \
		--players-per-cohort 300 --seed 42 \
		--json-out reports/detection_eval.json \
		--markdown-out docs/detection_evaluation.md

diagram:
	@echo "Regenerating architecture diagram (vector fallback)..."
	python3 scripts/generate_architecture_diagram.py --force
	bash scripts/render_diagram_png.sh
	@echo "✓ image-end-end/gameguard_end_to_end_flow.svg + .png"

# ── Live interactive simulator ────────────────────────────────────────────────

gen-live:
	@echo "Running live game simulator (1 match, 1 hidden cheater)..."
	python3 scripts/live_game_simulator.py

gen-live-3:
	@echo "Running 3 consecutive live matches..."
	python3 scripts/live_game_simulator.py --matches 3 --tick 0.2

# ── Setup ─────────────────────────────────────────────────────────────────────

init-minio:
	@echo "Creating MinIO buckets..."
	docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin || true
	docker compose exec minio mc mb local/gameguard-bronze --ignore-existing || true
	docker compose exec minio mc mb local/gameguard-silver --ignore-existing || true
	docker compose exec minio mc mb local/gameguard-gold --ignore-existing || true
	docker compose exec minio mc anonymous set download gameguard-bronze || true
	docker compose exec minio mc anonymous set download gameguard-silver || true
	docker compose exec minio mc anonymous set download gameguard-gold || true

setup-kafka:
	@echo "Creating Kafka topics..."
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.events.raw \
		--partitions 12 \
		--replication-factor 1
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.events.combat \
		--partitions 12 \
		--replication-factor 1
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.events.session \
		--partitions 12 \
		--replication-factor 1
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.events.system \
		--partitions 6 \
		--replication-factor 1
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.events.report \
		--partitions 6 \
		--replication-factor 1
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create \
		--if-not-exists \
		--topic game.alerts \
		--partitions 6 \
		--replication-factor 1
	@echo "Topics created successfully."

# ── Alerting / ML ─────────────────────────────────────────────────────────────

# Apply schema migrations cho DB da co du lieu (init.sql chi chay lan dau)
migrate:
	@echo "Applying alerting-layer schema migrations..."
	docker compose exec -T postgres psql -U gameguard -d gameguard_gold \
		< infra/postgres/migrations/002_alerting.sql
	@echo "✓ Migrations applied."

# Xem nhanh cac canh bao moi nhat trong DB
alerts:
	@echo "=== Recent alerts ==="
	docker compose exec postgres psql -U gameguard -d gameguard_gold -c \
		"SELECT alert_id, player_id, severity, risk_score, model_name, anomaly_score, action_taken, acknowledged_at, created_at FROM fact_alert ORDER BY created_at DESC LIMIT 20;"

# Thong ke canh bao theo muc do nghiem trong
alert-stats:
	@echo "=== Alerts by severity ==="
	docker compose exec postgres psql -U gameguard -d gameguard_gold -c \
		"SELECT severity, COUNT(*) AS n, COUNT(*) FILTER (WHERE acknowledged_at IS NULL) AS unacked FROM fact_alert GROUP BY severity ORDER BY n DESC;"
	@echo "=== Alert topic ==="
	docker compose exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 --topic game.alerts --from-beginning --max-messages 5 --timeout-ms 5000 || true

# Dong bo phan hoi cua reviewer vao tap nhan ML
ml-retrain:
	docker compose run --rm detection-engine python batch/retrain_model.py

# Feedback (nhan reviewer) hien tai
feedback:
	@echo "=== ML feedback pool ==="
	docker compose exec postgres psql -U gameguard -d gameguard_gold -c \
		"SELECT label, review_status, COUNT(*) AS n FROM ml_feedback GROUP BY label, review_status ORDER BY label, review_status;"

# ── Dev helpers ────────────────────────────────────────────────────────────────

shell-collector:
	docker compose exec event-collector /bin/bash

shell-spark:
	docker compose exec spark-master /opt/bitnami/spark/bin/pyspark

pg:
	docker compose exec postgres psql -U gameguard -d gameguard_gold

ch:
	docker compose exec clickhouse clickhouse-client
