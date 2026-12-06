# Kafka Topics — GameGuard Data Platform

## Overview

This document describes the Kafka topics used in the GameGuard event streaming pipeline.
All topics use `PLAINTEXT` security protocol in the local development environment.

---

## Topic Specifications

### `game.events.raw`

| Property | Value |
|---|---|
| Partitions | 12 |
| Replication Factor | 1 (dev) / 3 (prod) |
| Retention | 7 days |
| Segment Bytes | 1 GB |
| Cleanup Policy | delete |

**Purpose:** Single canonical ingestion topic for all raw game telemetry events.
Every event that passes schema validation enters here first.

**Partition Key:** `player_id` — ensures events for the same player are co-located.

**Producer:** `event_collector` (FastAPI service)
**Consumers:** `bronze_ingest`, `schema-registry-validator`

**Event Schema:** See `schemas/event_v2.json`

---

### `game.events.combat`

| Property | Value |
|---|---|
| Partitions | 12 |
| Replication Factor | 1 |
| Retention | 7 days |
| Cleanup Policy | delete |

**Purpose:** Combat-domain events only. Consumed by the detection engine for
real-time behavioral analysis.

**Partition Key:** `match_id` — groups combat events within the same match.

**Event Types:** `weapon_fire`, `hit`, `damage`, `kill`, `death`

---

### `game.events.session`

| Property | Value |
|---|---|
| Partitions | 12 |
| Replication Factor | 1 |
| Retention | 7 days |
| Cleanup Policy | delete |

**Purpose:** Session lifecycle events. Used for sessionization and engagement metrics.

**Partition Key:** `player_id`

**Event Types:** `login`, `logout`, `session_start`, `session_end`

---

### `game.events.system`

| Property | Value |
|---|---|
| Partitions | 6 |
| Replication Factor | 1 |
| Retention | 3 days |
| Cleanup Policy | delete |

**Purpose:** Technical telemetry — crashes, latency, server errors, version changes.
Used for infrastructure monitoring and context enrichment.

**Partition Key:** `server_id`

**Event Types:** `crash`, `latency`, `server_error`, `game_version`

---

### `game.events.report`

| Property | Value |
|---|---|
| Partitions | 6 |
| Replication Factor | 1 |
| Retention | 14 days |
| Cleanup Policy | delete |

**Purpose:** Player-submitted reports. Used for case enrichment and investigation context.

**Partition Key:** `reported_player_id` — routes reports to the same partition as the
reported player for efficient joining in the detection engine.

**Event Types:** `player_report`

---

### `game.alerts`

| Property | Value |
|---|---|
| Partitions | 6 |
| Replication Factor | 1 |
| Retention | 14 days |
| Cleanup Policy | delete |

**Purpose:** Alert notifications pushed by the detection engine. Every player
at or above the `REVIEW` risk threshold produces one message here, so
downstream systems (notification services, live-ops dashboards, external
integrations) can subscribe without polling the warehouse.

**Partition Key:** `player_id` — all alerts for one player stay ordered.

**Producer:** `detection_engine` (batch detection, via `AlertService`)
**Consumers:** _(none yet — this is the push channel for downstream systems)_

**Message Shape:**

```json
{
  "alert_id": "alert_a1b2c3d4e5f6",
  "case_id": "case_9f8e7d6c5b4a",
  "player_id": "P004",
  "match_id": "M1001",
  "alert_type": "cheating_suspect",
  "severity": "HIGH_RISK",
  "risk_score": 0.9123,
  "model_name": "isolation_forest",
  "anomaly_score": 0.8745,
  "action_taken": "case_created",
  "detected_at": "2026-11-29T08:41:02.123456",
  "top_signals": [{"type": "ml", "contribution": 0.131}],
  "ml_signal": {"model_name": "isolation_forest", "anomaly_score": 0.8745}
}
```

> The same alert is also persisted in the `fact_alert` table (Postgres gold
> warehouse) and linked to the investigation case in `fact_case`. Kafka is the
> real-time push channel; Postgres is the durable record.

---

## Topic Routing Logic

The `event_collector` service routes events to specialized topics based on `event_type`:

```
event_type            → topic
─────────────────────────────────
session_start         → game.events.session
session_end           → game.events.session
login                 → game.events.session
logout                → game.events.session
match_start           → game.events.raw
match_end             → game.events.raw
player_joined         → game.events.raw
disconnect            → game.events.raw
weapon_fire           → game.events.combat
hit                   → game.events.combat
damage                → game.events.combat
kill                  → game.events.combat
death                 → game.events.combat
position_update       → game.events.raw
vehicle_enter         → game.events.raw
vehicle_exit          → game.events.raw
reward                → game.events.raw
purchase              → game.events.raw
currency_change       → game.events.raw
crash                 → game.events.system
latency               → game.events.system
server_error          → game.events.system
game_version          → game.events.system
player_report         → game.events.report
```

**All events** are simultaneously written to `game.events.raw` as the system-of-record.

---

## Schema Versioning

Both `game.events.raw` and specialized topics carry `schema_version` in the event payload.
The Schema Registry enforces compatibility:

- **Backward compatibility:** Consumers reading older schema versions continue to work.
- **Forward compatibility:** Producers using newer schemas are accepted if no breaking changes.
- **Breaking changes:** Require a new topic or major version bump.

---

## Consumer Groups

| Consumer Group | Topic | Purpose |
|---|---|---|
| `gg-bronze-consumer` | `game.events.raw` | Bronze layer archival |
| `gg-combat-detector` | `game.events.combat` | Real-time anomaly detection |
| `gg-session-tracker` | `game.events.session` | Sessionization |
| `gg-system-monitor` | `game.events.system` | Technical monitoring |
| `gg-case-enricher` | `game.events.report` | Case evidence enrichment |
| _(none yet)_ | `game.alerts` | Alert notification channel |

---

## Monitoring

Key metrics to track per topic:
- **Consumer lag** (records behind)
- **Throughput** (messages/sec)
- **Error rate** (produce failures)
- **Retention usage** (% of retention used)

See `infra/grafana/dashboards/pipeline-health.json` for dashboards.
