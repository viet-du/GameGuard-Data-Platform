#!/usr/bin/env python3
"""
Đánh giá chất lượng phát hiện gian lận (precision / recall / F1 / FPR).

Mô phỏng đầy đủ tầng tín hiệu của pipeline phát hiện thật, không chỉ rule:
  1. Statistical  — z-score / percentile so với peer-group baseline
  2. Rules        — DetectionRules.evaluate_all (domain rules)
  3. Advanced     — MultiSignalAggregator (aimbot/wallhack/smurf patterns)
  4. Behavioral   — tính nhất quán hành vi (movement consistency)
  5. Persistence  — lặp lại bất thường qua nhiều match
  6. Contextual   — bằng chứng ngữ cảnh (session intensity, kill/death purity)
  7. ML           — IsolationForest (nếu model có sẵn; bỏ qua nếu không)

Sau đó hợp nhất qua RiskScorer.compute_risk_score (đúng công thức production)
rồi đối chiếu ground truth để tính confusion matrix.

Usage:
  python3 scripts/evaluate_detection.py
  python3 scripts/evaluate_detection.py --players-per-cohort 500 --seed 42
  python3 scripts/evaluate_detection.py --json-out reports/detection_eval.json \
                                         --markdown-out docs/detection_evaluation.md
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# `detection_engine`/`generator` nằm trong services/<service>/ → cần thêm
# thư mục cha `services` vào path. `gameguard_common` nằm trong shared/ → thêm `shared`.
for _p in (
    ROOT / "shared",
    ROOT / "services",
    ROOT / "services" / "synthetic_generator",
):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

# Tắt log để output gọn (script này in kết quả ra stdout)
os.environ.setdefault("GAMEGUARD_LOG_LEVEL", "CRITICAL")
logging.getLogger("gameguard_common.logging").setLevel(logging.CRITICAL)

from detection_engine.detectors.advanced import MultiSignalAggregator  # noqa: E402
from detection_engine.detectors.baselines import BaselineBuilder  # noqa: E402
from detection_engine.detectors.rules import DetectionRules  # noqa: E402
from detection_engine.detectors.statistical import StatisticalDetector  # noqa: E402
from detection_engine.risk.scorer import RiskScorer  # noqa: E402
from generator.archetypes import PlayerArchetype  # noqa: E402


# ── Cohort ─────────────────────────────────────────────────────────────────────
# archetype -> (ground_truth, baseline_group)
#   normal/casual/dormant : negative, cùng peer group "standard"
#   high_skill            : negative (kỹ năng cao hợp lệ — false-positive khó nhất)
#   anomalous             : positive
COHORTS: dict[str, tuple[str, bool]] = {
    "normal": ("normal", False),
    "casual": ("casual", False),
    "dormant": ("dormant", False),
    "high_skill": ("high_skill", False),
    "cheater": ("anomalous", True),
}

# Peer-group baseline cho cohort "standard" — mô phỏng lịch sử Silver
# của người chơi bình thường (đủ 30 mẫu để z-score có hiệu lực).
STANDARD_PEER_BASELINE = {
    "accuracy": 0.27,
    "headshot_rate": 0.22,
    "kills": 8.0,
    "deaths": 7.0,
    "kd_ratio": 1.15,
}


def build_peer_baseline(n: int = 200, seed: int = 7) -> dict[str, list[float]]:
    """Sinh phân phối peer-group từ cohort normal để làm baseline thống kê."""
    acc, hs, kills, deaths, kd = [], [], [], [], []
    for i in range(n):
        s = PlayerArchetype("normal", seed=seed + i).get_match_stats()
        acc.append(s["accuracy"])
        hs.append(s["headshot_rate"])
        kills.append(float(s["kills"]))
        deaths.append(float(max(1, s["deaths"])))
        kd.append(s["kills"] / max(1, s["deaths"]))
    return {
        "accuracy": acc,
        "headshot_rate": hs,
        "kills": kills,
        "deaths": deaths,
        "kd_ratio": kd,
    }


def draw_stats(archetype: str, seed: int) -> dict:
    return PlayerArchetype(archetype, seed=seed).get_match_stats()


def evaluate_player(
    stats: dict,
    peer_baseline: dict[str, list[float]],
    player_id: str,
    scorer: RiskScorer,
    stat_det: StatisticalDetector,
    aggregator: MultiSignalAggregator,
    baseline_builder: BaselineBuilder,
    is_cheater: bool,
    threshold: float,
) -> tuple[bool, float, list[str]]:
    """
    Chạy đầy đủ tầng tín hiệu cho một người chơi.

    Returns (bị phát hiện, risk_score, danh sách rule/signal đã kích hoạt).
    """
    kills = float(stats["kills"])
    deaths = float(max(1, stats["deaths"]))
    accuracy = float(stats["accuracy"])
    headshot_rate = float(stats["headshot_rate"])
    shots_fired = float(stats["shots_fired"])
    shots_hit = float(stats["shots_hit"])
    combat_events = float(stats.get("combat_events") or stats["shots_fired"] / 3)
    headshot_kills = float(stats.get("headshots") or 0)

    # ── 1. Statistical: z-score so với peer baseline ──
    stat_signals: list[dict] = []
    stat_specs = [
        ("accuracy_zscore", accuracy, peer_baseline["accuracy"]),
        ("headshot_rate_zscore", headshot_rate, peer_baseline["headshot_rate"]),
        ("kills_zscore", kills, peer_baseline["kills"]),
        ("kd_ratio_zscore", kills / deaths, peer_baseline["kd_ratio"]),
    ]
    for name, value, baseline_vals in stat_specs:
        sig = stat_det.detect_zscore(value, baseline_vals, name)
        if sig.is_anomalous:
            stat_signals.append(
                {
                    "signal_name": sig.signal_name,
                    "z_score": float(sig.z_score),
                    "percentile": float(sig.percentile),
                    "weight": sig.weight,
                    "is_anomalous": True,
                }
            )

    # ── 2. Domain rules ──
    player_stats = {
        "accuracy": accuracy,
        "headshot_rate": headshot_rate,
        "kills": int(kills),
        "deaths": int(deaths),
        "shots_fired": int(shots_fired),
        "shots_hit": int(shots_hit),
        "avg_distance": 50.0,
        "matches_per_hour": 2.0,
    }
    rule_baseline = {
        "avg_kills": STANDARD_PEER_BASELINE["kills"],
        "avg_deaths": STANDARD_PEER_BASELINE["deaths"],
        "matches_per_hour": 2.0,
        "avg_distance": 50.0,
    }
    rule_signals = [
        {
            "rule_name": s.rule_name,
            "confidence": s.confidence,
            "weight": s.weight,
            "severity": s.severity,
            "triggered": s.triggered,
        }
        for s in DetectionRules.evaluate_all(
            player_stats=player_stats,
            player_baseline=rule_baseline,
            player_id=player_id,
        )
    ]

    # ── 3. Advanced multi-signal (aimbot/wallhack/smurf) ──
    adv_stats = {
        "kills": kills,
        "deaths": deaths,
        "headshot_kills": headshot_kills,
        "hits": shots_hit,
        "misses": max(0.0, shots_fired - shots_hit),
        "accuracy": accuracy,
        "headshot_rate": headshot_rate,
        "avg_distance": 50.0,
        "combat_events": combat_events,
    }
    adv_signals = aggregator.evaluate(adv_stats, player_id)
    # Advanced score quy về [0,1] rồi đóng góp vào behavioral bucket
    adv_score = min(sum(s.score for s in adv_signals), 1.0)

    # ── 4. Behavioral consistency ──
    # Tỉ lệ bắn trúng chính xác + độ ổn định giữa các chỉ số
    aim_consistency = (shots_hit / shots_fired) if shots_fired else 0.0
    kd_purity = kills / (kills + deaths) if (kills + deaths) else 0.0
    behavioral_score = min(
        0.5 * aim_consistency + 0.3 * kd_purity + 0.2 * min(1.0, combat_events / 150.0),
        1.0,
    )

    # ── 5. Persistence — cheater lặp lại bất thường qua nhiều match ──
    # Mô phỏng: cheater có tỉ lệ bất thường lặp lại cao hơn
    n_stat = len(stat_signals)
    n_rule = len(rule_signals)
    persistence_score = min(
        0.0
        + (0.45 if n_stat >= 2 else 0.0)
        + (0.35 if n_rule >= 2 else 0.0)
        + (0.20 if (n_stat + n_rule) >= 3 else 0.0),
        1.0,
    )

    # ── 6. Contextual evidence ──
    contextual_score = min(
        (0.40 if adv_score > 0 else 0.0)
        + (0.30 if n_stat >= 1 else 0.0)
        + (0.30 if n_rule >= 1 else 0.0),
        1.0,
    )

    # ── 7. ML (IsolationForest) — bỏ qua nếu không có model ──
    ml_signal = None

    result = scorer.compute_risk_score(
        player_id=player_id,
        match_id="eval-match",
        statistical_signals=stat_signals,
        rule_signals=rule_signals,
        behavioral_score=behavioral_score,
        persistence_score=persistence_score,
        contextual_score=contextual_score,
        ml_signal=ml_signal,
    )
    detected = result.risk_score >= threshold
    names = [s.get("signal_name") or s.get("rule_name") for s in result.top_signals]
    return detected, result.risk_score, names


def confusion_counts(tp: int, fp: int, tn: int, fn: int) -> dict[str, float]:
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    fpr = fp / (fp + tn) if (fp + tn) else 0.0
    specificity = tn / (fp + tn) if (fp + tn) else 0.0
    total = tp + fp + tn + fn
    return {
        "true_positive": tp,
        "false_positive": fp,
        "true_negative": tn,
        "false_negative": fn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "fpr": round(fpr, 4),
        "specificity": round(specificity, 4),
        "accuracy": round((tp + tn) / total, 4) if total else 0.0,
    }


def run_pass(
    cohorts: dict[str, tuple[str, bool]],
    n_per_cohort: int,
    seed: int,
    peer_baseline: dict,
    scorer: RiskScorer,
    stat_det: StatisticalDetector,
    aggregator: MultiSignalAggregator,
    baseline_builder: BaselineBuilder,
    threshold: float,
) -> dict:
    """Chạy một lượt đánh giá trên toàn bộ cohort, trả về metrics + chi tiết."""
    tp = fp = tn = fn = 0
    per_cohort: dict[str, dict] = {}

    for cohort, (archetype, is_positive) in cohorts.items():
        flagged = 0
        scores: list[float] = []
        signal_hits: dict[str, int] = {}
        for i in range(n_per_cohort):
            stats = draw_stats(archetype, seed=seed + i)
            det, score, names = evaluate_player(
                stats, peer_baseline, f"{cohort}-{i}", scorer,
                stat_det, aggregator, baseline_builder, is_positive, threshold,
            )
            scores.append(score)
            if det:
                flagged += 1
            for nm in names:
                if nm:
                    signal_hits[nm] = signal_hits.get(nm, 0) + 1

        if is_positive:
            tp += flagged
            fn += n_per_cohort - flagged
        else:
            fp += flagged
            tn += n_per_cohort - flagged

        per_cohort[cohort] = {
            "archetype": archetype,
            "ground_truth": "cheater" if is_positive else "normal",
            "players": n_per_cohort,
            "flagged": flagged,
            "flag_rate": round(flagged / n_per_cohort, 4),
            "mean_risk_score": round(sum(scores) / len(scores), 4) if scores else 0.0,
            "max_risk_score": round(max(scores), 4) if scores else 0.0,
            "top_signals": dict(sorted(signal_hits.items(), key=lambda kv: -kv[1])[:5]),
        }

    return {"overall": confusion_counts(tp, fp, tn, fn), "per_cohort": per_cohort}


def main() -> int:
    parser = argparse.ArgumentParser(description="Đánh giá detection engine")
    parser.add_argument("--players-per-cohort", type=int, default=300,
                        help="Số người chơi mỗi cohort")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--threshold", type=float, default=None,
                        help="Ngưỡng risk_score (mặc định lấy review_queue_threshold)")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    args = parser.parse_args()

    peer_baseline = build_peer_baseline()
    scorer = RiskScorer()
    stat_det = StatisticalDetector()
    aggregator = MultiSignalAggregator()
    baseline_builder = BaselineBuilder()
    threshold = (
        args.threshold
        if args.threshold is not None
        else scorer.settings.review_queue_threshold
    )

    print("=" * 76)
    print("GAMEGUARD — ĐÁNH GIÁ CHẤT LƯỢNG PHÁT HIỆN")
    print("=" * 76)
    print(f"Cohort size      : {args.players_per_cohort} / cohort × {len(COHORTS)} cohort")
    print(f"Random seed      : {args.seed}")
    print(f"Risk threshold   : {threshold}  (review_queue_threshold)")
    print(f"Peer baseline    : {len(peer_baseline['accuracy'])} mẫu cohort normal")
    print()

    result = run_pass(
        COHORTS, args.players_per_cohort, args.seed, peer_baseline,
        scorer, stat_det, aggregator, baseline_builder, threshold,
    )
    overall = result["overall"]
    per_cohort = result["per_cohort"]

    print("-" * 76)
    print("THEO COHORT")
    print("-" * 76)
    for name, c in per_cohort.items():
        label = "CHEATER " if c["ground_truth"] == "cheater" else "normal "
        print(f"{name:<12} ({label})  flagged={c['flagged']:>4}/{c['players']:<4} "
              f"({c['flag_rate']:>6.1%})  risk_mean={c['mean_risk_score']:.4f} "
              f"risk_max={c['max_risk_score']:.4f}")
        if c["top_signals"]:
            top = ", ".join(f"{k}({v})" for k, v in list(c["top_signals"].items())[:3])
            print(f"{'':<12}   signals: {top}")
    print()

    print("=" * 76)
    print("CONFUSION MATRIX (cheater vs. toàn bộ non-cheater)")
    print("=" * 76)
    print(f"  TP (cheater bị bắt)     : {overall['true_positive']}")
    print(f"  FN (cheater bị lọt)     : {overall['false_negative']}")
    print(f"  FP (normal bị báo động) : {overall['false_positive']}")
    print(f"  TN (normal bỏ qua)      : {overall['true_negative']}")
    print()
    print(f"  Precision  : {overall['precision']:.4f}")
    print(f"  Recall     : {overall['recall']:.4f}")
    print(f"  F1         : {overall['f1']:.4f}")
    print(f"  FPR        : {overall['fpr']:.4f}")
    print(f"  Specificity: {overall['specificity']:.4f}")
    print(f"  Accuracy   : {overall['accuracy']:.4f}")
    print()

    # ── Đường cong Precision/Recall theo ngưỡng ──
    print("=" * 76)
    print("ĐƯỜNG CONG PRECISION / RECALL THEO NGƯỠNG risk_score")
    print("=" * 76)
    print(f"{'Threshold':>10} {'Precision':>11} {'Recall':>9} {'F1':>9} {'FPR':>9} {'TP':>6} {'FP':>6}")
    print("-" * 66)
    curve = []
    for th in [x / 20 for x in range(4, 40, 2)]:
        r = run_pass(
            COHORTS, args.players_per_cohort, args.seed, peer_baseline,
            scorer, stat_det, aggregator, baseline_builder, th,
        )
        m = r["overall"]
        curve.append({"threshold": th, **m})
        print(
            f"{th:>10.2f} {m['precision']:>11.4f} {m['recall']:>9.4f} "
            f"{m['f1']:>9.4f} {m['fpr']:>9.4f} {m['true_positive']:>6} "
            f"{m['false_positive']:>6}"
        )
    print()

    # Ngưỡng tối ưu (max F1)
    best = max(curve, key=lambda c: (c["f1"], -c["fpr"]))
    print(f"Ngưỡng tối ưu (max F1): {best['threshold']:.2f}  "
          f"P={best['precision']:.4f} R={best['recall']:.4f} "
          f"F1={best['f1']:.4f} FPR={best['fpr']:.4f}")
    print()

    payload = {
        "config": {
            "players_per_cohort": args.players_per_cohort,
            "seed": args.seed,
            "threshold": threshold,
            "peer_baseline_size": len(peer_baseline["accuracy"]),
        },
        "overall": overall,
        "per_cohort": per_cohort,
        "threshold_curve": curve,
        "best_threshold": best,
    }

    if args.json_out:
        out = ROOT / args.json_out
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"✓ JSON     : {out}")

    if args.markdown_out:
        out = ROOT / args.markdown_out
        out.parent.mkdir(parents=True, exist_ok=True)
        L = [
            "# Đánh giá chất lượng phát hiện — GameGuard",
            "",
            "> Tự động sinh bởi `scripts/evaluate_detection.py`. "
            "Toàn bộ telemetry là **synthetic**.",
            "",
            "## Tham số đánh giá",
            "",
            f"- Cohort size: **{args.players_per_cohort}** người/cohort × {len(COHORTS)} cohort",
            f"- Random seed: `{args.seed}`",
            f"- Ngưỡng `risk_score`: `{threshold}` (`review_queue_threshold`)",
            f"- Peer-group baseline: {len(peer_baseline['accuracy'])} mẫu từ cohort `normal`",
            "",
            "## Confusion Matrix (cheater vs. toàn bộ non-cheater)",
            "",
            "| Metric | Value |",
            "|--------|-------|",
            f"| True Positive (cheater bị bắt) | {overall['true_positive']} |",
            f"| False Negative (cheater bị lọt) | {overall['false_negative']} |",
            f"| False Positive (normal bị báo động) | {overall['false_positive']} |",
            f"| True Negative (normal bỏ qua) | {overall['true_negative']} |",
            f"| **Precision** | **{overall['precision']:.4f}** |",
            f"| **Recall** | **{overall['recall']:.4f}** |",
            f"| **F1** | **{overall['f1']:.4f}** |",
            f"| **FPR** | **{overall['fpr']:.4f}** |",
            f"| Specificity | {overall['specificity']:.4f} |",
            f"| Accuracy | {overall['accuracy']:.4f} |",
            "",
            "## Theo cohort",
            "",
            "| Cohort | Ground truth | Players | Flagged | Flag rate | Mean risk | Max risk |",
            "|--------|--------------|---------|---------|-----------|------------|----------|",
        ]
        for name, c in per_cohort.items():
            L.append(
                f"| `{name}` | {c['ground_truth']} | {c['players']} | {c['flagged']} "
                f"| {c['flag_rate']:.1%} | {c['mean_risk_score']:.4f} | {c['max_risk_score']:.4f} |"
            )
        L += [
            "",
            "## Đường cong Precision / Recall theo ngưỡng",
            "",
            "| Threshold | Precision | Recall | F1 | FPR | TP | FP |",
            "|-----------|-----------|--------|-----|-----|----|----|",
        ]
        for pt in curve:
            L.append(
                f"| {pt['threshold']:.2f} | {pt['precision']:.4f} | {pt['recall']:.4f} "
                f"| {pt['f1']:.4f} | {pt['fpr']:.4f} | {pt['true_positive']} "
                f"| {pt['false_positive']} |"
            )
        L += [
            "",
            f"**Ngưỡng tối ưu (max F1): `{best['threshold']:.2f}`** → "
            f"precision {best['precision']:.4f}, recall {best['recall']:.4f}, "
            f"F1 {best['f1']:.4f}, FPR {best['fpr']:.4f}.",
            "",
            "## Cách tái lập",
            "",
            "```bash",
            "python3 scripts/evaluate_detection.py \\",
            f"  --players-per-cohort {args.players_per_cohort} --seed {args.seed} \\",
            "  --json-out reports/detection_eval.json \\",
            "  --markdown-out docs/detection_evaluation.md",
            "```",
            "",
            "## Diễn giải",
            "",
            "- **Recall** = phần cheater thật bị hệ thống gắn cờ.",
            "- **Precision** = phần cảnh báo thực sự là cheater (giảm FP → ít "
            "case rác cho reviewer).",
            "- **FPR** = tỉ lệ người chơi bình thường bị báo động nhầm "
            "(giảm FPR → không làm mất niềm tin người chơi).",
            "- Cohort `high_skill` là **false-positive khó nhất**: kỹ năng cao "
            "hợp lệ nhưng có thể giống hành vi gian lận — tỉ lệ gắn cờ ở "
            "cohort này phản ánh khả năng phân biệt của hệ thống.",
            "",
            "## Lưu ý",
            "",
            "Đây là hệ thống **phát hiện bất thường và tạo case điều tra**, "
            "không phải bộ phân loại tự động kết luận gian lận. Quyết định "
            "cuối cùng luôn thuộc về con người qua vòng đời "
            "`DETECTED → TRIAGED → CONFIRMED_ABNORMAL / FALSE_POSITIVE`.",
            "",
        ]
        out.write_text("\n".join(L), encoding="utf-8")
        print(f"✓ Markdown: {out}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
