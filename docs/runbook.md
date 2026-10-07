# GameGuard Data Platform — Runbook

## Quick Start

```bash
# Start all services
make up

# Generate 1M events
make gen-1m

# Run pipeline
make bronze
make silver
make gold

# Run detection
make detect

# Check Airflow
make airflow
```

## Service URLs

| Service | URL | Credentials |
|---|---|---|
| Event Collector | http://localhost:8000 | - |
| Case Management | http://localhost:8001 | - |
| Observability | http://localhost:8002 | - |
| Airflow | http://localhost:8080 | admin / admin123 |
| Grafana | http://localhost:3000 | admin / admin123 |
| Spark Master | http://localhost:8080 (Spark UI) | - |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Prometheus | http://localhost:9090 | - |

## Common Operations

### Generating Data

```bash
# 1M events (development)
make gen-1m

# 10M events (integration)
make gen-10m

# 100M events (benchmark)
make gen-100m
```

### Running Pipeline Stages

```bash
# All stages
make bronze && make silver && make gold

# Individual stages
docker compose run --rm bronze-ingest python jobs/kafka_to_bronze.py --batch
docker compose run --rm silver-transform python jobs/bronze_to_silver.py
docker compose run --rm gold-model python jobs/silver_to_gold.py
```

### Running Tests

```bash
make test        # All services
pytest services/event_collector/tests/ -v
pytest services/synthetic_generator/tests/ -v
pytest services/detection_engine/tests/ -v
```

### Debugging

```bash
# Tail all logs
make logs

# Tail specific service
docker compose logs -f event-collector

# Shell into service
docker compose exec event-collector /bin/bash

# Check Kafka topics
docker compose exec kafka kafka-topics \
    --bootstrap-server localhost:9092 --list

# Check PostgreSQL
make pg

# Check ClickHouse
make ch
```

## Troubleshooting

### Kafka not starting
```bash
# Reset Kafka storage
docker compose down -v
docker compose up -d kafka-init kafka
docker compose up -d
```

### Bronze ingest failing
- Check MinIO is healthy: `make init-minio`
- Verify Kafka topic exists: `make setup-kafka`
- Check schema: events must have all required fields

### Spark jobs failing
- Ensure Spark master is healthy
- Check driver logs in Spark UI
- Verify MinIO connectivity

### Case Management API errors
- Check PostgreSQL is healthy: `docker compose ps postgres`
- Run migrations: Check `infra/postgres/init.sql`
