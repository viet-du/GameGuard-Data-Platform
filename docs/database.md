# GameGuard Data Platform — Database Schema

## PostgreSQL (Gold Warehouse)

See `infra/postgres/init.sql` for the complete schema definition.

### Dimension Tables
- `dim_player` — Synthetic player attributes
- `dim_match` — Match metadata
- `dim_game_version` — Version release information
- `dim_server` — Server/region infrastructure

### Fact Tables
- `fact_match_player` — Per-match player statistics
- `fact_player_daily` — Daily player aggregates
- `fact_player_rolling` — Rolling window features (5/10/20 matches)
- `fact_anomaly` — Detection results
- `fact_case` — Investigation cases

### Audit Tables
- `dq_audit` — Data quality check results
- `pipeline_run` — Pipeline execution metadata

## ClickHouse (OLAP)

See `infra/clickhouse/init.sql` for the complete schema definition.

### MergeTree Tables
- `olap_combat_events` — Real-time combat analytics
- `olap_player_sessions` — Session analytics
- `olap_anomalies` — Detection results
- `olap_cases` — Case analytics
- `olap_pipeline_metrics` — Pipeline health metrics
- `olap_data_quality` — DQ scores over time
- `olap_detection_signals` — Individual signals

### SummingMergeTree
- `olap_hourly_stats` — Pre-aggregated hourly statistics
