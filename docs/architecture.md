# GameGuard Data Platform — Architecture

## Overview

The GameGuard Data Platform is an event-driven, streaming-capable data engineering system for real-time game telemetry ingestion, behavioral anomaly detection, and investigation case management.

## System Architecture

```
┌─────────────────┐
│  Game Client /  │
│  Game Server    │
└────────┬────────┘
         │ Telemetry
         ▼
┌─────────────────┐    ┌────────────────────┐
│  Event Collector│───▶│  Kafka             │
│  (FastAPI)      │    │  ┌──────────────┐  │
└────────┬────────┘    │  │ game.events.raw│  │
         │              │  │ game.events.*  │  │
         ▼              │  └──────────────┘  │
┌─────────────────┐    └────────┬───────────┘
│  Synthetic Gen. │             │
│  (Generator)    │             │  ┌────────────────┐
└────────┬────────┘             ├──▶│  Bronze Ingest  │
         │                      │  │  (Spark)        │
         │                      │  └────────┬───────┘
         ▼                      │           │
    Kafka Topics               │           ▼
         │                  ┌───▼────────────────┐
         │                  │  S3/MinIO (R2)   │
         │                  │  ┌─────────────┐  │
         │                  │  │ Bronze      │  │
         │                  │  │ Silver      │  │
         │                  │  │ Gold        │  │
         │                  │  └─────────────┘  │
         │                  └──────────────────┘
         │                          │
         │                          ▼
         │                  ┌──────────────────┐
         ├─────────────────▶│  Silver Transform │
         │                  │  (Spark)          │
         │                  └────────┬──────────┘
         │                           │
         │                           ▼
         │                  ┌──────────────────┐
         │                  │  Gold Model       │
         │                  │  (Spark + PG)    │
         │                  └────────┬──────────┘
         │                           │
         │         ┌─────────────────┼─────────────────┐
         │         ▼                 ▼                 ▼
         │  ┌────────────┐   ┌──────────────┐  ┌───────────┐
         │  │ PostgreSQL │   │ ClickHouse   │  │ Detection  │
         │  │ Gold       │   │ OLAP         │  │ Engine     │
         │  └─────┬──────┘   └──────┬───────┘  └─────┬─────┘
         │        │                   │                 │
         │        ▼                   ▼                 ▼
         │  ┌───────────┐      ┌────────────┐   ┌──────────┐
         └─▶│ Case API  │      │ Grafana    │   │ Cases    │
             └───────────┘      └────────────┘   └──────────┘
```

## Data Flow

### 1. Ingestion Layer
- **Event Collector (FastAPI)**: REST API for event submission
- **Synthetic Generator**: Produces realistic test data
- **Kafka**: Message broker with topic-based routing
- Topics: `game.events.raw`, `game.events.combat`, `game.events.session`, `game.events.system`, `game.events.report`

### 2. Bronze Layer (Raw)
- **Path**: `s3://bucket/bronze/game_events/ingestion_date=YYYY-MM-DD/hour=HH/`
- **Format**: Parquet
- **Principles**: Immutable, raw, partitioned by ingestion time
- **Quarantine**: Invalid events stored separately for analysis

### 3. Silver Layer (Validated)
- **Tables**: `silver_game_events`, `silver_matches`, `silver_sessions`, `silver_combat_events`, `silver_reports`
- **Transformations**: Normalize, deduplicate, validate
- **Quality**: DQ checks on completeness, uniqueness, validity, consistency

### 4. Gold Layer (Analytical)
- **Fact Tables**: `fact_match_player`, `fact_player_daily`, `fact_player_rolling`
- **Dim Tables**: `dim_player`, `dim_match`, `dim_game_version`, `dim_server`
- **Output**: PostgreSQL warehouse + S3 backup

### 5. Detection & Investigation
- **Detection Engine**: Statistical + rule-based + optional ML
- **Risk Scoring**: Composite score from multiple signal types
- **Case Management**: API + PostgreSQL storage
- **Review Workflow**: DETECTED → TRIAGED → {FALSE_POSITIVE, NEEDS_REVIEW → {CONFIRMED_ABNORMAL, DISMISSED}}

## Key Design Decisions

1. **Medallion Architecture**: Bronze/Silver/Gold separation for data quality and auditability
2. **Event Time vs Ingestion Time**: Separate timestamps for late-event handling
3. **Immutable Bronze**: Raw data is never overwritten
4. **Idempotent Transformations**: All pipeline stages are designed for restarts
5. **Explainable Detection**: Risk scores include top signals and versions
6. **Synthetic Ground Truth**: Evaluation data is isolated from production detection
