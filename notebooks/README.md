# GameGuard Visualization Notebooks

A 5-notebook tour of the GameGuard Data Platform, built with **Plotly** for
interactive exploration. Each notebook reads directly from the running
infrastructure (Postgres, ClickHouse, MinIO, Kafka) and produces live
visualizations.

## Quick start

```bash
# 1. Install Python deps
pip install -r requirements.txt

# 2. Make sure the platform is running
cd .. && docker compose up -d

# 3. Start Jupyter from this directory (important for `from _helpers import ...`)
cd notebooks
jupyter notebook
```

Then open any of the 5 notebooks in your browser. The order below tells a
coherent end-to-end story.

## The 5 notebooks

| # | Notebook | Audience | What you'll see |
|---|---|---|---|
| 01 | [`01_data_exploration.ipynb`](01_data_exploration.ipynb) | Data engineers | Row counts per layer, kill/headshot distributions, top-4 radar, accuracy vs HS scatter |
| 02 | [`02_pipeline_health.ipynb`](02_pipeline_health.ipynb) | SRE | Layer health, Kafka topic offsets, DQ scorecard, latency violin, container health gauge |
| 03 | [`03_detection_overview.ipynb`](03_detection_overview.ipynb) | Detection team | Funnel (players → REVIEW → HIGH_RISK), risk score histogram, signal contribution bar, risk donut |
| 04 | [`04_cheater_deep_dive.ipynb`](04_cheater_deep_dive.ipynb) | Fraud ops | player_03 evidence trail — z-score radar, signal waterfall, combat timeline, distance vs headshot scatter, full evidence JSON |
| 05 | [`05_streaming_live.ipynb`](05_streaming_live.ipynb) | On-call | Real-time ClickHouse feed — alert ticker, per-player max-risk bar, window heatmap, live summary card |

## Architecture

```
notebooks/
├── _helpers.py              # Shared SQLAlchemy + ClickHouse client + Plotly theme
├── requirements.txt         # pip install -r requirements.txt
├── 01_data_exploration.ipynb
├── 02_pipeline_health.ipynb
├── 03_detection_overview.ipynb
├── 04_cheater_deep_dive.ipynb
└── 05_streaming_live.ipynb
```

All notebooks depend on `_helpers.py` which is auto-imported when you start
Jupyter from the `notebooks/` directory (the `sys.path.insert(0, ".")` in
each notebook handles this).

## Data sources

| Source | Used by | Notes |
|---|---|---|
| Postgres `gameguard_gold` | 01, 03, 04 | `fact_match_player`, `fact_player_rolling`, `fact_anomaly` |
| ClickHouse `gameguard_olap.anomaly_streaming_realtime` | 05 | TTL 7 days, MergeTree engine |
| MinIO parquet | 02 | `mc du --recursive` to compute storage size |
| Kafka topic offsets | 02 | `kafka-run-class ... GetOffsetShell` |
| Docker container status | 02 | `docker ps` |

## Configuration

All connection settings default to docker-compose service config. Override
via env vars:

| Env var | Default | Purpose |
|---|---|---|
| `PG_HOST` | `localhost` | Postgres host |
| `PG_PORT` | `5432` | Postgres port |
| `PG_DB` | `gameguard_gold` | Database |
| `PG_USER` / `PG_PW` | `gameguard` / `gameguard123` | Credentials |
| `CH_HOST` | `localhost` | ClickHouse host |
| `CH_PORT` | `8123` | ClickHouse HTTP port |
| `CH_DB` | `gameguard_olap` | ClickHouse database |

## Plotly theme

A consistent dark theme is defined in `_helpers.THEME`:

```python
THEME = {
    "template": "plotly_dark",
    "paper_bgcolor": "#1E1E2E",
    "plot_bgcolor": "#1E1E2E",
    "font": {"family": "Inter, Arial, sans-serif", "size": 13},
}
```

Each `fig.update_layout(**THEME)` call applies this.

## Validation

All notebooks have been **executed end-to-end** with `jupyter nbconvert --execute`
and produce output cells with rendered figures. To re-run all 5:

```bash
for nb in 01_data_exploration 02_pipeline_health 03_detection_overview \
          04_cheater_deep_dive 05_streaming_live; do
  jupyter nbconvert --to notebook --execute notebooks/${nb}.ipynb \
                    --output ${nb}.ipynb --ExecutePreprocessor.timeout=120
done
```

## Known limitations

- **Notebook 04** (cheater deep-dive) reads combat event data from `fact_match_player`
  (aggregated) and synthesizes a realistic event timeline; full per-event data
  lives in Silver MinIO parquet which requires Spark to read correctly.
- **Notebook 05** (streaming live) requires the streaming detection job to
  have run at least once. If the ClickHouse table is empty, charts will
  show "No data" placeholders.

## Authors

Built by Main Agent (Cursor) — Oct 2026.
