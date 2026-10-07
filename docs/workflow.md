# GameGuard Data Platform — Workflow

## Daily Pipeline Workflow

```
┌─────────────────────────────────────────────────────────────────┐
│                    Daily Pipeline (Airflow DAG)                   │
└─────────────────────────────────────────────────────────────────┘

[02:00 UTC]
    │
    ▼
┌──────────────────┐
│ ingest_manifest │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ validate_bronze  │──▶ Quarantine invalid events
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ bronze_to_silver │──▶ Normalize, deduplicate, validate
└────────┬─────────┘
         │
         ▼
┌──────────────────────┐
│ silver_quality_checks │──▶ DQ scoring → dq_audit table
└────────┬─────────────┘
         │
    ┌────┴────────────────────┐
    ▼                         ▼
┌────────────────┐    ┌────────────────────┐
│build_daily_feat│    │build_rolling_feat   │
└────────┬───────┘    └─────────┬────────────┘
         │                      │
         └──────────┬───────────┘
                    ▼
         ┌──────────────────┐
         │ build_gold_tables│──▶ PostgreSQL warehouse
         └────────┬─────────┘
                   │
                   ▼
         ┌──────────────────────────┐
         │refresh_detection_training│
         └────────────┬────────────┘
                      │
                      ▼
         ┌─────────────────────┐
         │generate_daily_metrics│
         └──────────┬──────────┘
                    │
                    ▼
         ┌──────────────────┐
         │ publish_report   │
         └──────────────────┘

## Streaming Pipeline (Continuous)

Kafka → Bronze Ingest (Spark Streaming) → Silver → Detection → Cases

## Case Review Workflow

┌────────────┐
│  DETECTED │ (System creates case)
└─────┬──────┘
      │
      ▼
┌────────────┐
│  TRIAGED   │ (Analyst reviews queue priority)
└─────┬──────┘
      │
   ┌──┴───────────────────┐
   ▼                       ▼
┌────────────────┐    ┌─────────────┐
│ FALSE_POSITIVE│    │ NEEDS_REVIEW│ (Analyst reviews evidence)
└───────────────┘    └──────┬──────┘
                             │
                         ┌───┴───────┐
                         ▼           ▼
               ┌────────────────┐ ┌──────────┐
               │CONFIRMED_ABNORMAL│ │ DISMISSED │
               └────────────────┘ └──────────┘

Feedback: Labels → Detection Training → Improved Rules
