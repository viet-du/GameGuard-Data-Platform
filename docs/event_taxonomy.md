# GameGuard Data Platform — Event Taxonomy

## Event Domains

The platform classifies events into 7 high-level domains:

### 1. Session (`session`)
**Purpose**: Sessionization and player engagement tracking

Session events track the player's login/logout lifecycle. They enable:
- Session duration analysis
- Login frequency tracking
- Platform and region distribution
- Disconnect rate monitoring

**Key Fields**: `session_id`, `platform`, `region`, `disconnect_reason`

---

### 2. Match (`match`)
**Purpose**: Match lifecycle and completion tracking

Match events track individual game sessions. They enable:
- Match duration analysis
- Completion vs abandonment rates
- Map and mode popularity
- Server performance correlation

**Key Fields**: `match_subtype`, `mode`, `map`, `max_players`, `winner_team`

---

### 3. Combat (`combat`)
**Purpose**: Behavioral features and anomaly detection

Combat events are the primary source for detection signals. They enable:
- Kill/death statistics
- Accuracy and headshot rate
- Weapon preference analysis
- Target selection patterns

**Key Fields**: `weapon`, `distance`, `damage`, `headshot`, `outcome`, `attacker_id`, `victim_id`

---

### 4. Movement (`movement`)
**Purpose**: Movement consistency and physics violation detection

Movement events enable:
- Teleportation detection
- Speed hack detection
- Vehicle usage patterns
- Spatial clustering analysis

**Key Fields**: `x`, `y`, `z`, `velocity`, `in_vehicle`

---

### 5. Economy (`economy`)
**Purpose**: Economy integrity monitoring

Economy events enable:
- Exploit detection
- Currency anomaly
- Reward manipulation detection

**Key Fields**: `currency_type`, `amount`, `balance_before`, `balance_after`

---

### 6. System (`system`)
**Purpose**: Technical context and infrastructure monitoring

System events enable:
- Version effect correlation
- Latency monitoring
- Crash rate analysis
- Server error detection

**Key Fields**: `severity`, `error_code`, `latency_ms`, `game_version`

---

### 7. Report (`report`)
**Purpose**: Human feedback and investigation context

Report events enable:
- Player-to-player investigation
- Report rate analysis
- False positive calibration

**Key Fields**: `reporter_id`, `reported_player_id`, `reason`, `evidence`

---

## Kafka Topic Routing

```
Event Type          → Kafka Topic              → Consumer
─────────────────────────────────────────────────────────
session_*           → game.events.session     → Session tracker
match_*             → game.events.raw          → Bronze ingest
combat_*           → game.events.combat       → Detection engine
movement_*         → game.events.raw          → Bronze ingest
economy_*          → game.events.raw          → Bronze ingest
system_*            → game.events.system      → System monitor
player_report       → game.events.report      → Case enricher
```
