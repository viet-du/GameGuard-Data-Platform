# 🛡️ GameGuard Dashboard

Streamlit multi-page dashboard for the GameGuard Data Platform, packaged as a
Docker service and exposed at **http://localhost:8501**.

## Pages

| Page | URL | What's inside |
|---|---|---|
| 🏠 Home | `http://localhost:8501` | Landing page with navigation |
| 📊 Overview | `http://localhost:8501/Overview` | System health, layer counts, Kafka offsets, container health, DQ metrics |
| 🚨 Detection | `http://localhost:8501/Detection` | Detection funnel, risk score distribution, signal contribution, anomaly table, cheater drill-down |
| 🚦 Alerts | `http://localhost:8501/Alerts` | Alert timeline, alert feed, acknowledgement, review queue, model feedback loop |

## Alerting & review loop

The detection engine runs an Isolation Forest (scikit-learn) over the player
population and feeds the anomaly score into the composite risk score. Every
player at or above the `REVIEW` threshold triggers a **soft action**:

1. A row is written to `fact_alert` (Postgres gold warehouse)
2. An investigation case is created via `POST /api/v1/cases` (case-management)
3. The alert is published on the Kafka topic `game.alerts`
4. A structured `alert_emitted` log line is written

Nothing is auto-banned — the platform never locks a player on its own. A
reviewer closes the case as `CONFIRMED_ABNORMAL` (positive label) or
`FALSE_POSITIVE` (negative label); the feedback service distils those
decisions into `ml_feedback`, and the next training run reuses them.

Useful commands:

```bash
make migrate       # apply the alerting-layer schema (existing databases only)
make alerts        # recent alerts straight from Postgres
make alert-stats   # alerts by severity + Kafka topic peek
make feedback      # labelled feedback pool
make ml-retrain    # sync reviewer decisions into ml_feedback
```

> On a fresh environment `init.sql` creates `fact_alert` and `ml_feedback`
> automatically. On an existing database run `make migrate` once.

## Architecture

```
services/dashboard/
├── app.py                          # Home page (Streamlit entrypoint)
├── _dashboard_lib.py               # Cached data loaders (PG, CH, Docker, Kafka, MinIO)
├── pages/
│   ├── 1_📊_Overview.py            # Page 1 — system health
│   ├── 2_🚨_Detection.py           # Page 2 — detection analytics
│   └── 3_🚦_Alerts.py              # Page 3 — alerting & review workflow
├── pyproject.toml                  # Python deps
├── Dockerfile                      # Container image
└── README.md                       # This file
```

Streamlit uses the **file-based multi-page** convention: files in `pages/`
are auto-discovered, the file prefix number controls the order, and the
emoji becomes the page icon in the sidebar.

## Running

### Via docker-compose (recommended — same network as services)

```bash
docker compose up -d --build dashboard
# open http://localhost:8501
```

The service is bound to the `gameguard-net` network and reaches Postgres,
ClickHouse, Kafka, and MinIO via their service names (e.g. `postgres:5432`).

### Local development

```bash
cd services/dashboard
pip install -e .
# override env vars to use localhost instead of docker service names
export PG_HOST=localhost CH_HOST=localhost
streamlit run app.py
```

Then open http://localhost:8501.

## Caching

All data loaders use `@st.cache_data` with TTLs:

| Function | TTL | Source |
|---|---|---|
| `query()` | 30s | Postgres |
| `load_fact_anomaly()` | 30s | Postgres |
| `load_fact_match_player()` | 30s | Postgres |
| `load_alerts()` | 30s | Postgres (`fact_alert`) |
| `load_cases()` | 30s | Postgres (`fact_case`) |
| `get_alert_summary()` | 30s | Postgres (aggregates) |
| `query_feedback()` | 30s | Postgres (`ml_feedback`) |
| `load_streaming_anomalies()` | 10s | ClickHouse |
| `get_container_health()` | 15s | `docker ps` |
| `get_kafka_offsets()` | 30s | Kafka shell tool |
| `get_minio_sizes()` | 60s | `mc du` |

`@st.cache_resource` is used for the SQLAlchemy engine and ClickHouse
client (singleton per process).

## Custom theme

Set in `Dockerfile` via `/root/.streamlit/config.toml`:

- Primary color: `#EF553B` (red — matches Plotly risk palette)
- Background: `#0E1117` (Streamlit default dark)
- Secondary: `#1E1E2E` (matches notebook theme)

## Configuration

All connection settings can be overridden via env vars (set in
`docker-compose.yml` defaults to docker service names):

| Var | Default | Purpose |
|---|---|---|
| `PG_HOST` | `postgres` | Postgres host |
| `PG_PORT` | `5432` | Postgres port |
| `PG_DB` | `gameguard_gold` | Database |
| `PG_USER` / `PG_PW` | `gameguard` / `gameguard123` | Credentials |
| `CH_HOST` | `clickhouse` | ClickHouse host |
| `CH_PORT` | `8123` | ClickHouse HTTP port |
| `CH_DB` | `gameguard_olap` | ClickHouse database |
| `CH_USER` / `CH_PW` | `gameguard` / `gameguard123` | Credentials |

## Health check

```bash
curl http://localhost:8501/_stcore/health
# → "ok"
```

The Dockerfile includes a `HEALTHCHECK` directive that pings this endpoint
every 30s.

## Known limitations

- **Container health widget** in Overview page uses `docker ps` from inside
  the container, which only sees itself (no Docker socket mount). To get
  real cross-container health, mount `/var/run/docker.sock` in
  `docker-compose.yml`:
  ```yaml
  dashboard:
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
  ```
- **No authentication.** Suitable for internal dev only. For production,
  put behind a reverse proxy with auth (nginx, traefik, oauth2-proxy).
- **No HTTPS.** Plain HTTP on port 8501. Use a reverse proxy for TLS.
- **Pages depend on services being up.** If Postgres/ClickHouse is down,
  the page will show a connection error (not a graceful fallback).

## Development tips

- **Hot reload:** Streamlit watches `app.py` and `pages/` for changes.
  Edit a file and it will auto-reload (no rebuild needed during dev).
- **Clear cache:** click ☰ menu → "Clear cache" or use the sidebar
  Refresh button.
- **Add a new page:** create `pages/N_🎯_MyPage.py` (any emoji works as icon).
  Streamlit will auto-discover it.
- **Custom widgets:** import helpers from `_dashboard_lib.py`.

## Authors

Built by Main Agent (Cursor) — Oct 2026.
