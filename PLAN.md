# GameGuard Data Platform — Implementation Plan

> **Last updated:** 2026-10-07
> **Status:** Phase A scaffold complete, entering Phase B
> **Owner:** Data Engineering team

This file is the **single source of truth** for what we will build next,
in what order, with which acceptance criteria. It maps directly to the
9 build phases from the original proposal (see `README.md` §19) and the
12 milestones (see `README.md` §18).

---

## 0. Current State Snapshot

| Layer | Status | Notes |
|---|---|---|
| Monorepo structure | ✅ Done | service-based layout, 25 docker services |
| `docker-compose.yml` | ✅ Done | kafka (KRaft), postgres, clickhouse, minio, airflow, spark, grafana, prometheus, redis, 8 app services |
| Event Collector (FastAPI) | 🟡 Skeleton | Contract + validation + Kafka producer wired |
| Synthetic Generator | 🟡 Skeleton | 5 archetypes, fault injector, CLI |
| Bronze ingest (Spark streaming) | 🟡 Skeleton | Kafka → MinIO partitioned parquet |
| Silver transform | 🟡 Skeleton | Dedup + domain extraction + DQ checks |
| Gold model | 🟡 Skeleton | Match/daily/rolling + warehouse loaders |
| Detection engine | 🟡 Skeleton | Statistical + rule + risk score + queues |
| Case management | 🟡 Skeleton | Lifecycle + FastAPI CRUD |
| Airflow DAGs | 🟡 Skeleton | Daily + hourly DAGs |
| Observability | 🟡 Skeleton | Prometheus metrics exporter |
| Documentation | ✅ | README + 9 docs in `docs/` |
| **End-to-end run on real infra** | 🔴 Pending | Not yet executed on Docker Compose |
| **Benchmark at 1M / 10M / 100M** | 🔴 Pending | Scripts exist, not executed |
| **CI/CD (GitHub Actions)** | 🔴 Pending | No pipeline yet |
| **Real ML detector** | 🔴 Pending | Optional, deferred |

Legend: ✅ Done · 🟡 Skeleton (code exists, not validated end-to-end) · 🔴 Pending

---

## 1. Roadmap Overview (9 Phases)

| Phase | Theme | Milestones | Status |
|---|---|---|---|
| **A** | Requirements → Domain model | M1 | ✅ Complete |
| **B** | Synthetic sim → FastAPI → Kafka | M2, M3 | 🟡 Skeleton |
| **C** | Bronze / R2 → Spark → Silver → DQ | M4, M5 | 🟡 Skeleton |
| **D** | Gold → features | M6 | 🟡 Skeleton |
| **E** | Streaming → Spark SS → Grafana | M7 | 🟡 Skeleton |
| **F** | Detection → statistical → rules → risk | M3, M7 | 🟡 Skeleton |
| **G** | Investigation → case mgmt → dashboard | M8 | 🟡 Skeleton |
| **H** | Feedback → labels → optional ML | M11 | 🔴 Pending |
| **I** | Prod eng → tests → observability → benchmark → docs | M9, M10, M12 | 🟡 Partial |

---

## 2. Detailed Phase Backlog

### P0 — Foundations (currently in progress)
- [x] A0.1  Monorepo service-based layout
- [x] A0.2  docker-compose with 25 services
- [x] A0.3  Makefile, .env.example, .gitignore
- [x] A0.4  Event contract v2 (Pydantic + JSON schema)
- [x] A0.5  DQ score formula, Risk score formula, Case lifecycle
- [x] A0.6  Shared library (config, logging, kafka, storage, postgres, clickhouse, events, dq)
- [x] A0.7  README + docs/* + schemas/* + infra/*
- [x] A0.8  **Live game simulator** (`scripts/live_game_simulator.py`)
        — 10-player FPS match with 1 hidden cheater, real-time battle
        log, post-match detection signals table. Tested: cheater flagged
        by all 6 detection signals (reaction time, accuracy, headshot %,
        move speed, instant kills, perfect-aim shots).
- [ ] A0.9  **Boot the platform end-to-end on Docker Compose** — `make up`
        must succeed and every container must reach `healthy`. **This is
        the gate before further work.**

### P1 — Real ingestion (Phase B from proposal)
- [ ] P1.1  Smoke test FastAPI: `POST /v1/events` with a valid combat event reaches Kafka topic `game.events.raw`.
- [ ] P1.2  Smoke test FastAPI: invalid event → quarantine metric increments; no topic write.
- [ ] P1.3  Synthetic generator: `--scale 1m` produces 1M events across 5 archetypes, with at least one intentional anomalous cohort and one DQ-fault-injected cohort.
- [ ] P1.4  Synthetic generator: `--scale 10m` and `--scale 100m` CLI works (burst params acceptable).
- [ ] P1.5  Hidden ground-truth labels written to a side path (NOT used by detection engine).
- [ ] P1.6  Validate event contract v1 vs v2 parsing in collector (`EventParser`).

### P2 — Bronze & Silver (Phase C from proposal)
- [ ] P2.1  Bronze ingest job: writes `bronze/game_events/ingestion_date=…/hour=…/*.parquet` with `event_time` + `ingestion_time` separated.
- [ ] P2.2  Bronze ingest job: invalid events go to `bronze/quarantine/...` with reason metadata.
- [ ] P2.3  Silver transform: dedup by `event_id`, parse payload, normalize 5 silver tables.
- [ ] P2.4  Silver DQ suite passes on a smoke sample (uniqueness, completeness, validity, temporal consistency, freshness).
- [ ] P2.5  Idempotent re-run on same Bronze produces same Silver row counts.

### P3 — Gold & Features (Phase D from proposal)
- [ ] P3.1  `fact_match_player`, `fact_player_daily`, `fact_player_rolling` (windows = 5/10/20 matches) populated.
- [ ] P3.2  Gold DQ: grain uniqueness + Silver↔Gold reconciliation within tolerance.
- [ ] P3.4  Append-only writes to PostgreSQL warehouse; backup parquet to `gold/` bucket.
- [ ] P3.5  Feature versions tagged for detection outputs.

### P4 — Streaming detection (Phase E from proposal)
- [ ] P4.1  Spark Structured Streaming: real-time features → risk score → ClickHouse.
- [ ] P4.2  Streaming targets met: ingestion < 2s, processing < 10s, detection < 30s (median).
- [ ] P4.3  Queue router writes to `cases_normal`, `cases_review`, `cases_high_risk` tables.

### P5 — Detection rules & risk (Phase F from proposal)
- [ ] P5.1  Statistical detectors (z-score, percentile, IQR) wired with peer-group baselines.
- [ ] P5.2  Rule engine with at least 5 domain-consistency rules.
- [ ] P5.3  Risk score formula validated on synthetic ground truth; FPR target documented.
- [ ] P5.4  Top contributing signals stored with each detection.

### P6 — Case management (Phase G from proposal)
- [ ] P6.1  Case CRUD API.
- [ ] P6.2  Lifecycle transitions enforced (no invalid jumps).
- [ ] P6.3  Evidence builder assembles recent stats + peer baseline + rolling trend + top signals + DQ status.
- [ ] P6.4  Reviewer labels feed back into a labels table.

### P7 — Orchestration & Observability (Phase I from proposal)
- [ ] P7.1  Airflow DAG `daily_gameguard_pipeline` schedules all 10 steps.
- [ ] P7.2  Airflow DAG `hourly_streaming_health` reports pipeline health.
- [ ] P7.3  Prometheus scrape targets for kafka, postgres, clickhouse, airflow, spark, app services.
- [ ] P7.4  Grafana `pipeline-health` dashboard renders with live data.
- [ ] P7.5  Observability service exposes `/metrics` with DQ score, events/min, lag, freshness.

### P8 — Optional ML (Phase H from proposal) — **DEFER unless P0–P7 stable**
- [ ] P8.1  Only after P5 stable: Isolation Forest + classifier on reviewed labels.
- [ ] P8.2  Autoencoder optional; require TensorFlow container.
- [ ] P8.3  Drift detection between live and training distributions.

### P9 — Benchmark & Documentation (Phase I from proposal)
- [ ] P9.1  Benchmark 1M events — report (`docs/benchmark.md`).
- [ ] P9.2  Benchmark 10M events — report.
- [ ] P9.3  Benchmark 100M events — report.
- [ ] P9.4  Documentation final pass (CV summary, runbook, decisions log).

---

## 3. Next-30-Days Focus

The first 4 weeks concentrate on **making the platform actually run**:

| Week | Focus | Exit criteria |
|---|---|---|
| **W1** | Boot platform + smoke ingestion | `make up` succeeds, FastAPI ↔ Kafka works for 1K synthetic events |
| **W2** | Bronze + Silver + DQ | 1M events go end-to-end Bronze → Silver with DQ score > 95% |
| **W3** | Gold + features + risk score | 1M events produce gold facts, detection fires on known anomalous cohort |
| **W4** | Case management + observability | A reviewer can mark a case, Grafana dashboard shows live metrics |

After W4: benchmark at 10M / 100M, ML optional.

---

## 4. Cross-Cutting Concerns

### 4.1 Testing
- **Unit** tests live next to each module; target > 70% coverage on `shared/`, `event_collector/contracts`, `detection_engine/risk`, `case_management/lifecycle`.
- **Data tests** (`pytest`) on Silver and Gold tables for every DQ check.
- **Integration tests** with Docker Compose (Kafka, MinIO, Postgres) for end-to-end smoke.
- **Detection tests**: known anomalous cohort ranks above normal; high-skill not flagged; system-fault doesn't look player-specific.

### 4.2 Documentation
- `docs/architecture.md` — keep updated when topology changes
- `docs/data_dictionary.md` — keep updated when Silver/Gold schemas change
- `docs/runbook.md` — add ops procedures as they are discovered
- `docs/benchmark.md` — fill in after each benchmark run
- `CHANGELOG.md` — record every change

### 4.3 Security & Governance
- Synthetic data only — never load real player data.
- Secrets via environment variables; `.env.example` checked in, `.env` ignored.
- Parameterized SQL only (no string concatenation).
- Detector + schema versions logged for every detection (auditability).

### 4.4 Cost Discipline
- Prefer local Docker for dev; only switch to cloud when benchmarks require it.
- Document every "vendor-neutral → vendor-specific" mapping (e.g., R2 → S3, ClickHouse Cloud).

---

## 5. Decision Log (high-impact choices)

See `CHANGELOG.md` for the chronological list. Architectural decisions:

| ID | Decision | Reason |
|---|---|---|
| ADR-001 | Use Kafka KRaft mode (no Zookeeper) | Single-node dev, simpler ops |
| ADR-002 | Use MinIO as R2-compatible stand-in for object storage | Cost-free dev, same S3 API |
| ADR-003 | Separate FastAPI services per bounded context (collector, case_mgmt, observability) | Independent deploy, clear contracts |
| ADR-004 | Service-based layout over layer-based | Better for portfolio storytelling; aligns with microservice architecture in proposal diagram |
| AD-005 | Use structlog with JSON output | Production-ready structured logging, easy Grafana/Loki parsing |
| AD-006 | In-memory dedup in collector (single instance); Redis for multi-instance | Acceptable for prototype, document upgrade path |
| AD-007 | ML detectors behind optional flag | Avoid TensorFlow dependency by default; baseline rules first |
| AD-008 | Append-only writes to PostgreSQL | Auditability; reproducibility |
| AD-009 | Match-sequence (not event-time) windows for rolling features | Consistent comparison across players with different cadences |

---

## 6. Risks & Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Docker Compose fails on macOS (resource limits) | Cannot run locally | Document minimum specs (8GB RAM, 4 cores); provide `make up-minimal` target |
| Spark startup is slow in Compose | Iteration cost | Pre-baked images; Airflow submits to long-running Spark |
| Kafka KRaft single-broker loses messages | Lost events in dev | Use replication=1 for dev only; document 3-node setup for prod |
| ML detectors introduce sklearn/TF deps | Image bloat | Keep ML behind `ENABLE_ML=true` env var |
| 100M events overwhelm local stack | Benchmark fail | P9 benchmark uses cloud; local dev path is 1M max |
| Synthetic anomalies look "too easy" | False confidence | Inject realistic distributions + version/spike noise |

---

## 7. Open Questions

- [ ] Should we add **Schema Registry** integration (Avro) for schema evolution? Or stay with JSON schema + Pydantic?
- [ ] Should the case-management UI be a small **React app** or stay API + Grafana drill-down?
- [ ] **Power BI** vs **Grafana only** for executive dashboards?
- [ ] Which **cloud target** for the 100M benchmark (Databricks Free Edition, AWS EMR, GCP Dataproc)?
- [ ] **dbt** for Gold layer transformation (instead of raw Spark)?

---

## 8. Definition of Done (overall project)

- [ ] `make up` boots a healthy 25-service platform on a fresh machine in < 4 minutes.
- [ ] `make gen-1m` → events reach Bronze → Silver → Gold → ClickHouse → Case mgmt.
- [ ] A reviewer can mark a synthetic case confirmed/false-positive and the label persists.
- [ ] Grafana pipeline-health dashboard shows live DQ score > 95%.
- [ ] Benchmark report for 1M / 10M / 100M published under `docs/benchmark.md`.
- [ ] All public docs updated; CV-ready summary in `README.md`.
- [ ] Zero `TODO` markers in code shipped as production-realistic.

---

> **Last edited:** 2026-10-07 — Phase A scaffold complete.