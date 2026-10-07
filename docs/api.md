# GameGuard Data Platform — API Reference

## Event Collector API

### POST /api/v1/events

Submit a single game telemetry event.

**Request Body**:
```json
{
  "event_id": "evt_abc123",
  "event_type": "combat",
  "schema_version": 2,
  "player_id": "P001",
  "match_id": "M1001",
  "event_time": "2026-10-07T08:00:01Z",
  "game_version": "1.4.2",
  "server_id": "SEA-17",
  "payload": {
    "weapon": "rifle",
    "damage": 32,
    "headshot": false
  }
}
```

**Response**: `202 Accepted`
```json
{
  "status": "accepted",
  "event_id": "evt_abc123",
  "topic": "game.events.combat"
}
```

### POST /api/v1/events/batch

Submit a batch of events.

**Request Body**:
```json
{
  "events": [
    { ... event 1 ... },
    { ... event 2 ... }
  ]
}
```

**Response**: `202 Accepted`
```json
{
  "total": 100,
  "accepted": 100,
  "rejected": 0,
  "topics": {"game.events.raw": 100}
}
```

## Case Management API

### GET /api/v1/cases

List cases with optional filters.

**Query Parameters**:
- `review_status`: Filter by status (DETECTED, TRIAGED, etc.)
- `risk_level`: Filter by risk (NORMAL, REVIEW, HIGH_RISK)
- `limit`: Max results (default 50)
- `offset`: Pagination offset

### PATCH /api/v1/cases/{case_id}

Update case review status.

**Request Body**:
```json
{
  "review_status": "NEEDS_REVIEW",
  "reviewer_id": "R001",
  "reviewer_label": "Suspicious aim patterns"
}
```

## Observability API

### GET /api/v1/health/pipeline

Get pipeline health metrics.

### GET /api/v1/metrics/dq

Get DQ scores per table.
