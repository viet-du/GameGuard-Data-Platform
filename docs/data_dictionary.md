# GameGuard Data Platform — Data Dictionary

## Event Schema (v2)

### Canonical Fields
| Field | Type | Description |
|---|---|---|
| `event_id` | string | Unique identifier, format: `evt_<uuid>` |
| `event_type` | enum | session, match, combat, movement, economy, system, report |
| `schema_version` | int | Schema version (1 or 2) |
| `player_id` | string | Player identifier |
| `match_id` | string | Match session identifier |
| `event_time` | datetime | When the event occurred (UTC) |
| `ingestion_time` | datetime | When the platform received the event |
| `game_version` | string | Semantic version (e.g., "1.4.2") |
| `server_id` | string | Server identifier (e.g., "SEA-17") |
| `payload` | object | Event-specific data (varies by event_type) |

## Event Types

### Session Events
| Subtype | Description |
|---|---|
| `login` | Player logged in |
| `logout` | Player logged out |
| `session_start` | Game session began |
| `session_end` | Game session ended |

### Match Events
| Subtype | Description |
|---|---|
| `match_start` | Match began |
| `player_joined` | Player joined a match |
| `match_end` | Match ended |
| `disconnect` | Player disconnected |

### Combat Events
| Subtype | Description |
|---|---|
| `weapon_fire` | Player fired a weapon |
| `hit` | Hit registered on target |
| `damage` | Damage dealt |
| `kill` | Kill confirmed |
| `death` | Player died |

### Movement Events
| Subtype | Description |
|---|---|
| `position_update` | Position telemetry |
| `vehicle_enter` | Entered a vehicle |
| `vehicle_exit` | Exited a vehicle |

### Economy Events
| Subtype | Description |
|---|---|
| `reward` | In-game reward received |
| `purchase` | Item purchased |
| `currency_change` | Currency balance changed |

### System Events
| Subtype | Description |
|---|---|
| `crash` | Client/server crash |
| `latency` | Latency report |
| `server_error` | Server error |
| `game_version` | Version change event |

### Report Events
| Subtype | Description |
|---|---|
| `player_report` | Player-submitted report |

## Gold Tables

### fact_match_player
| Column | Type | Description |
|---|---|---|
| `match_player_id` | string | Composite key: `match_id__player_id` |
| `match_id` | string | Match identifier |
| `player_id` | string | Player identifier |
| `kills` | int | Kills in match |
| `deaths` | int | Deaths in match |
| `assists` | int | Assists in match |
| `damage_dealt` | numeric | Total damage dealt |
| `headshots` | int | Headshot kills |
| `accuracy` | numeric | Shots hit / shots fired |
| `headshot_rate` | numeric | Headshots / kills |

### fact_player_daily
| Column | Type | Description |
|---|---|---|
| `player_id` | string | Player identifier |
| `stat_date` | date | Aggregation date |
| `matches_played` | int | Matches played |
| `total_kills` | int | Total kills |
| `total_deaths` | int | Total deaths |
| `kd_ratio` | numeric | Kills / Deaths |

### fact_anomaly
| Column | Type | Description |
|---|---|---|
| `anomaly_id` | string | Unique identifier |
| `player_id` | string | Player under investigation |
| `detected_at` | timestamp | When detected |
| `detector_version` | string | Detection pipeline version |
| `feature_version` | string | Feature pipeline version |
| `risk_score` | numeric | Composite risk score (0-1) |
| `risk_level` | enum | NORMAL, REVIEW, HIGH_RISK |
| `top_signals` | jsonb | Contributing signals |

### fact_case
| Column | Type | Description |
|---|---|---|
| `case_id` | string | Unique case identifier |
| `review_status` | enum | DETECTED, TRIAGED, FALSE_POSITIVE, NEEDS_REVIEW, CONFIRMED_ABNORMAL, DISMISSED |
| `reviewer_label` | string | Reviewer's disposition |
| `reviewed_at` | timestamp | When reviewed |
