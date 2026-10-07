# Docker Setup Status

## Verified

- All 8 application images build with `docker compose --parallel 2 build`.
- `docker compose config --quiet` passes.
- Import smoke tests pass for all 8 application images.
- The Event Collector `/health` endpoint returns HTTP 200 in its image.
- The Compose stack was not started as part of this build verification.

## Docker fixes

- Application image build contexts use the repository root so Dockerfiles can
  install the shared package and copy service code.
- Spark batch images use Python 3.11 with Java. Their PySpark dependency is
  constrained to Spark 3.5.x to match the Compose Spark 3.5.0 services.
- Shared code is installed from `shared/`. Poetry installs fail the image build
  on errors instead of masking them, and omit the service root package.
- Project Python metadata is constrained to `>=3.11,<4` for dependency
  resolution. Pip retries and timeouts accommodate slow package downloads.
- `.dockerignore` excludes the local `.env`, repository metadata, and Python
  caches from the build context.
- Event Collector Prometheus metrics live in `app/core/metrics.py`, avoiding a
  circular import during application startup.

## Start the local stack

1. If `.env` does not exist, copy the template: `cp .env.example .env`.
2. Run `make up` to build and start all services.
3. Wait for infrastructure services, especially Kafka, to become healthy.
4. Run `make ps` to inspect container health.
5. Run `make init-minio` and `make setup-kafka` to create buckets and topics.
6. Run `make gen-1m` to generate synthetic events, or `make gen-live` for the
   interactive demo.

## Known caveats

- Batch Spark services are one-shot jobs and do not have healthchecks; run them
  with `make bronze`, `make silver`, `make gold`, or `make detect`.
- Airflow's configured Fernet key is empty. Airflow can run locally, but a
  real key should be set for production.
- If the Grafana ClickHouse datasource does not load, install the
  `grafana-clickhouse-datasource` plugin in Grafana.
