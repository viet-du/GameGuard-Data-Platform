#!/usr/bin/env python3
"""
Sinh sơ đồ kiến trúc end-to-end của GameGuard Data Platform.

Xuất ra SVG thuần (không phụ thuộc graphviz/matplotlib) để:
  - sắc nét ở mọi kích thước
  - chỉnh sửa được bằng text editor
  - hiển thị tốt trên GitHub README

Usage:
  python3 scripts/generate_architecture_diagram.py
  python3 scripts/generate_architecture_diagram.py --png   # cần cai cai cai
"""

from __future__ import annotations

import argparse
from pathlib import Path

# ── Palette ────────────────────────────────────────────────────────────────────
C_BG = "#0f172a"
C_PANEL = "#1e293b"
C_PANEL_ALT = "#172033"
C_BORDER = "#334155"
C_TEXT = "#e2e8f0"
C_MUTED = "#94a3b8"
C_TITLE = "#f8fafc"

C_SOURCE = "#38bdf8"      # xanh dương — nguồn
C_INGEST = "#22d3ee"      # cyan — thu thập
C_STREAM = "#f59e0b"      # cam — streaming
C_LAKE = "#a78bfa"        # tím — data lake
C_WAREHOUSE = "#34d399"   # xanh lá — warehouse
C_DETECT = "#fb7185"      # hồng — phát hiện
C_ALERT = "#f472b6"       # hồng tím — cảnh báo
C_OBS = "#facc15"         # vàng — quan sát
C_EDGE = "#64748b"

W = 1680
H = 1180


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def box(x, y, w, h, title, subtitle="", accent=C_TEXT, fill=C_PANEL, radius=10, extra=""):
    """Vẽ một hộp có tiêu đề + phụ đề, viền màu theo accent."""
    lines = [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{radius}" '
        f'fill="{fill}" stroke="{accent}" stroke-width="1.6"/>',
    ]
    if extra:
        lines.append(extra)
    # thanh accent bên trái
    lines.append(
        f'<rect x="{x}" y="{y}" width="4" height="{h}" rx="2" fill="{accent}"/>'
    )
    ty = y + 27
    lines.append(
        f'<text x="{x + 16}" y="{ty}" font-family="Helvetica,Arial,sans-serif" '
        f'font-size="16" font-weight="600" fill="{C_TEXT}">{esc(title)}</text>'
    )
    if subtitle:
        for i, sl in enumerate(subtitle.split("\n")):
            lines.append(
                f'<text x="{x + 16}" y="{ty + 20 + i * 16}" '
                f'font-family="Helvetica,Arial,sans-serif" font-size="12.5" '
                f'fill="{C_MUTED}">{esc(sl)}</text>'
            )
    return "\n".join(lines)


def arrow(x1, y1, x2, y2, label="", color=C_EDGE, dash=False, curve=False, lx=None, ly=None):
    """Mũi tên nối hai điểm."""
    d = f' stroke-dasharray="6 4"' if dash else ""
    if curve:
        # cung vòng sang phải
        cx = max(x1, x2) + 60
        path = f"M {x1} {y1} C {cx} {y1}, {cx} {y2}, {x2} {y2}"
    else:
        path = f"M {x1} {y1} L {x2} {y2}"
    marker = "arrowhead"
    s = [
        f'<path d="{path}" fill="none" stroke="{color}" stroke-width="1.8" {d} '
        f'marker-end="url(#{marker})"/>'
    ]
    if label:
        px = lx if lx is not None else (x1 + x2) / 2
        py = ly if ly is not None else (y1 + y2) / 2 - 7
        # nền cho chữ để dễ đọc
        w = len(label) * 6.6 + 10
        s.append(f'<rect x="{px - w/2}" y="{py - 11}" width="{w}" height="16" rx="4" '
                 f'fill="{C_BG}" opacity="0.92"/>')
        s.append(
            f'<text x="{px}" y="{py}" text-anchor="middle" '
            f'font-family="Helvetica,Arial,sans-serif" font-size="11.5" '
            f'fill="{color}">{esc(label)}</text>'
        )
    return "\n".join(s)


def badge(x, y, w, text, color):
    """Nhãn nhỏ (ví dụ tên topic, tên bảng)."""
    return (
        f'<rect x="{x}" y="{y}" width="{w}" height="19" rx="9.5" '
        f'fill="{C_BG}" stroke="{color}" stroke-width="1" opacity="0.95"/>'
        f'<text x="{x + w/2}" y="{y + 13.5}" text-anchor="middle" '
        f'font-family="Helvetica,Arial,sans-serif" font-size="11" '
        f'fill="{color}">{esc(text)}</text>'
    )


def build_svg() -> str:
    p: list[str] = []
    p.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" '
        f'viewBox="0 0 {W} {H}" font-family="Helvetica,Arial,sans-serif">'
    )
    p.append('<defs>')
    p.append(
        f'<marker id="arrowhead" markerWidth="10" markerHeight="8" '
        f'refX="9" refY="4" orient="auto">'
        f'<path d="M 0 0 L 10 4 L 0 8 z" fill="{C_EDGE}"/></marker>'
    )
    p.append(
        f'<marker id="arrowhead-amber" markerWidth="10" markerHeight="8" '
        f'refX="9" refY="4" orient="auto">'
        f'<path d="M 0 0 L 10 4 L 0 8 z" fill="{C_STREAM}"/></marker>'
    )
    p.append(
        f'<marker id="arrowhead-green" markerWidth="10" markerHeight="8" '
        f'refX="9" refY="4" orient="auto">'
        f'<path d="M 0 0 L 10 4 L 0 8 z" fill="{C_WAREHOUSE}"/></marker>'
    )
    p.append(
        f'<marker id="arrowhead-pink" markerWidth="10" markerHeight="8" '
        f'refX="9" refY="4" orient="auto">'
        f'<path d="M 0 0 L 10 4 L 0 8 z" fill="{C_ALERT}"/></marker>'
    )
    p.append('</defs>')

    # nền
    p.append(f'<rect width="{W}" height="{H}" fill="{C_BG}"/>')

    # tiêu đề
    p.append(
        f'<text x="40" y="46" font-size="27" font-weight="700" fill="{C_TITLE}">'
        f'GameGuard Data Platform — Kiến trúc End-to-End</text>'
    )
    p.append(
        f'<text x="40" y="72" font-size="14" fill="{C_MUTED}">'
        f'Event-driven ingestion · Medallion Data Lake (Bronze → Silver → Gold) · '
        f'Streaming + Batch detection · Human-in-the-loop investigation</text>'
    )

    # ── Tầng 0: nguồn ──
    p.append(box(560, 95, 340, 56,
                 "GAME CLIENT / GAME SERVER",
                 "Synthetic gameplay telemetry · 5 event domains",
                 accent=C_SOURCE))

    # ── Tầng 1: thu thập ──
    p.append(box(560, 180, 340, 62,
                 "event_collector (FastAPI)",
                 "JSON Schema validation · v1/v2 routing\nquarantine invalid · metrics",
                 accent=C_INGEST))

    # ── Tầng 2: Kafka ──
    p.append(box(430, 275, 600, 96,
                 "Apache Kafka",
                 "Buffer bù · partition theo match_id · consumer group",
                 accent=C_INGEST))
    p.append(badge(452, 330, 128, "game.events.raw", C_INGEST))
    p.append(badge(590, 330, 142, "game.events.combat", C_INGEST))
    p.append(badge(742, 330, 140, "game.events.session", C_INGEST))
    p.append(badge(892, 330, 122, "game.alerts", C_ALERT))

    # ── Tầng 3: hai nhánh ──
    # nhánh trái: streaming
    p.append(box(60, 410, 420, 78,
                 "Spark Structured Streaming",
                 "readStream · watermark · foreachBatch\nnear-real-time detection",
                 accent=C_STREAM))
    # nhánh phải: data lake
    p.append(box(560, 410, 560, 78,
                 "bronze_ingest (Spark Structured Streaming)",
                 "Kafka → MinIO/S3 Parquet · append-only\npartition: ingestion_date / ingestion_hour",
                 accent=C_LAKE))

    # nhánh dưới data lake: silver + gold
    p.append(box(560, 525, 560, 74,
                 "silver_transform (Spark Batch)",
                 "validate · dedup by event_id · normalize\ndrop raw_json + fault padding",
                 accent=C_LAKE))
    p.append(box(560, 636, 560, 74,
                 "gold_model (Spark Batch → PostgreSQL)",
                 "match / daily / rolling features · dim tables\nidempotent write (overwrite theo ngày)",
                 accent=C_WAREHOUSE))

    # nhánh streaming: detection engine
    p.append(box(60, 525, 420, 96,
                 "detection_engine — Streaming",
                 "rules · statistical · peer-group baseline\nadvanced (MAD/percentile) · IsolationForest",
                 accent=C_DETECT))

    # risk scorer + alert service
    p.append(box(60, 658, 420, 74,
                 "RiskScorer + AlertService",
                 "risk_score 0–1 có giải thích · top_signals\npublish → Kafka game.alerts",
                 accent=C_ALERT))

    # case management
    p.append(box(60, 770, 420, 80,
                 "case_management (FastAPI + PostgreSQL)",
                 "evidence package tái lập được\nvòng đời: DETECTED → TRIAGED → CONFIRMED/FALSE_POSITIVE",
                 accent=C_ALERT))

    # feedback loop
    p.append(box(60, 886, 420, 74,
                 "FeedbackService → retrain_model.py",
                 "ml_feedback: positive / negative\nIsolationForest học lại từ nhãn reviewer",
                 accent=C_ALERT))

    # ── Cột phải: warehouse + observability ──
    p.append(box(1200, 410, 420, 96,
                 "PostgreSQL — Gold Warehouse",
                 "fact_match_player · fact_player_daily\nfact_player_rolling · fact_alert · fact_case\ndim_player · dim_match · dim_server · dim_game_version",
                 accent=C_WAREHOUSE))

    p.append(box(1200, 545, 420, 88,
                 "ClickHouse — Real-time OLAP",
                 "olap_combat_events · olap_anomalies\nolap_cases · olap_detection_signals\nolap_pipeline_metrics · olap_data_quality",
                 accent=C_WAREHOUSE))

    p.append(box(1200, 672, 420, 80,
                 "Prometheus + Grafana",
                 "Kafka lag · Spark runtime · Airflow task\nquery latency · storage growth",
                 accent=C_OBS))

    p.append(box(1200, 790, 420, 80,
                 "Streamlit Dashboard",
                 "📊 Overview · 🚨 Detection · 🚦 Alerts\nobservability_service · FastAPI :8002",
                 accent=C_OBS))

    p.append(box(1200, 908, 420, 66,
                 "Apache Airflow",
                 "daily_gameguard_pipeline — 9 task\nhourly_streaming_health",
                 accent=C_OBS))

    # ── Arrows ──
    p.append(arrow(730, 151, 730, 180, color=C_SOURCE))
    p.append(arrow(730, 242, 730, 275, color=C_INGEST))

    # Kafka → streaming (chéo sang trái)
    p.append(arrow(470, 340, 300, 410, "stream", color=C_STREAM, lx=330, ly=368))
    # Kafka → bronze
    p.append(arrow(990, 340, 840, 410, "batch", color=C_LAKE, lx=960, ly=368))

    # streaming → detection engine
    p.append(arrow(270, 488, 270, 525, color=C_STREAM))
    # detection engine → risk scorer
    p.append(arrow(270, 621, 270, 658, color=C_DETECT))
    # risk scorer → case management
    p.append(arrow(270, 732, 270, 770, color=C_ALERT))
    # case management → feedback
    p.append(arrow(270, 850, 270, 886, color=C_ALERT))

    # bronze → silver
    p.append(arrow(840, 488, 840, 525, color=C_LAKE))
    # silver → gold
    p.append(arrow(840, 599, 840, 636, color=C_LAKE))
    # gold → postgres
    p.append(arrow(1120, 673, 1200, 458, color=C_WAREHOUSE))

    # postgres → clickhouse
    p.append(arrow(1410, 506, 1410, 545, color=C_WAREHOUSE))
    # clickhouse → grafana
    p.append(arrow(1200, 589, 1180, 700, curve=True, color=C_OBS))
    # postgres → dashboard (cạnh phải)
    p.append(arrow(1632, 458, 1632, 790, color=C_OBS, dash=True))

    # feedback → risk scorer (vòng lặp khép kín, cung vòng)
    p.append(arrow(480, 923, 480, 695, "nhãn → retrain", color=C_ALERT, curve=True,
                   lx=560, ly=800))

    # ── Chú thích tầng ──
    legend_y = 1010
    p.append(
        f'<text x="40" y="{legend_y - 18}" font-size="13" font-weight="600" '
        f'fill="{C_MUTED}">Tầng kiến trúc</text>'
    )
    items = [
        ("Thu thập", C_INGEST), ("Streaming", C_STREAM), ("Data Lake", C_LAKE),
        ("Warehouse / OLAP", C_WAREHOUSE), ("Phát hiện & Cảnh báo", C_ALERT),
        ("Quan sát", C_OBS),
    ]
    x = 40
    for label, color in items:
        p.append(
            f'<rect x="{x}" y="{legend_y}" width="13" height="13" rx="3" fill="{color}"/>'
        )
        p.append(
            f'<text x="{x + 19}" y="{legend_y + 11}" font-size="12" '
            f'fill="{C_MUTED}">{esc(label)}</text>'
        )
        x += 22 + len(label) * 6.6

    # ranh giới chú thích
    p.append(
        f'<text x="40" y="{legend_y + 42}" font-size="12.5" fill="{C_MUTED}">'
        f'Luồng chính: Game Server → Collector → Kafka → (Streaming | Bronze→Silver→Gold) '
        f'→ Detection → Alert → Case → Feedback → Retrain</text>'
    )
    p.append(
        f'<text x="40" y="{legend_y + 62}" font-size="12.5" fill="{C_MUTED}">'
        f'Ranh giới: nền tảng chỉ phát hiện bất thường & tạo case điều tra — '
        f'không triển khai/phân phối phần mềm gian lận. Toàn bộ telemetry là synthetic.</text>'
    )

    p.append('</svg>')
    return "\n".join(p)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sinh sơ đồ end-to-end GameGuard (bản dự phòng, layout lưới 4 cột)"
    )
    parser.add_argument(
        "--out",
        default="image-end-end/gameguard_end_to_end_flow.svg",
        help=(
            "Đường dẫn file SVG đầu ra. Mặc định ghi vào bản vector của sơ đồ "
            "chính. Dùng --out để tạo bản riêng mà không ghi đè."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ghi đè cả khi file đích đã tồn tại",
    )
    args = parser.parse_args()

    out = Path(__file__).resolve().parent.parent / args.out
    out.parent.mkdir(parents=True, exist_ok=True)

    if out.exists() and not args.force:
        print(f"⚠  Đã tồn tại: {out}")
        print(f"   Dùng --force để ghi đè, hoặc --out <đường dẫn khác>.")
        print(f"   (Sơ đồ chính trong README: image-end-end/end-to-end(artrituech).png)")
        return

    out.write_text(build_svg(), encoding="utf-8")
    print(f"✓ Đã tạo: {out}  ({out.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
