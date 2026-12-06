"""
Advanced anomaly detection algorithms (Phase 2).

Bổ sung 3 thuật toán để giảm false-negative cho demo data:
  1. MADDetector      — Median Absolute Deviation, robust với outlier cực trị
  2. PercentileBoost  — Tín hiệu percentile-rank cao không phụ thuộc baseline size
  3. MultiSignalAggregator — Kết hợp nhiều tín hiệu yếu thành tín hiệu mạnh
                             (killed_to_death_ratio, headshot_kill_purity, accuracy_volume)

Lý do cần thiết:
- Demo chỉ có 10 player → z-score/IQR baseline rất nhỏ, std dễ = 0 hoặc bị che bởi cheater
- StatisticalDetector hiện tại early-return khi len(baseline) < 30 → miss hoàn toàn
- Cần detector hoạt động với sample size 5-20 (real-world small match)
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass
class AdvancedSignal:
    """Tín hiệu từ detector nâng cao."""
    signal_name: str
    value: float
    score: float  # 0.0 - 1.0, contribution to risk
    triggered: bool
    severity: str  # LOW, MEDIUM, HIGH, CRITICAL
    details: dict[str, Any] = field(default_factory=dict)
    algorithm: str = ""


class MADDetector:
    """
    Median Absolute Deviation (MAD) detector.

    Robust hơn z-score khi baseline có outlier cực trị (vì dùng median
    thay vì mean, dùng MAD thay vì std). Công thức:

        MAD = median(|x_i - median(x)|)
        modified_z = 0.6745 * (x - median) / MAD

    modified_z > 3.5 ⇒ outlier (Iglewicz & Hoaglin recommendation).
    Hoạt động tốt ngay cả với sample size 5-10.
    """

    THRESHOLD = 3.5

    def detect(self, value: float, baseline: list[float], signal_name: str,
               weight: float = 0.25) -> AdvancedSignal:
        baseline_clean = [float(x or 0) for x in baseline]
        if not baseline_clean or len(baseline_clean) < 3:
            return AdvancedSignal(signal_name, value, 0.0, False, "LOW",
                                  {"reason": "insufficient_baseline"}, "mad")

        med = statistics.median(baseline_clean)
        deviations = [abs(x - med) for x in baseline_clean]
        mad = statistics.median(deviations) or 1e-6
        modified_z = 0.6745 * (value - med) / mad

        triggered = abs(modified_z) > self.THRESHOLD
        # Map modified_z to 0-1 score: 3.5 -> 0.5, 5.0 -> 0.75, 7.0+ -> 1.0
        score = min(1.0, max(0.0, (abs(modified_z) - self.THRESHOLD) / 3.5)) * weight

        return AdvancedSignal(
            signal_name=signal_name, value=value, score=score, triggered=triggered,
            severity="HIGH" if abs(modified_z) > 5 else "MEDIUM" if triggered else "LOW",
            details={"modified_z": round(modified_z, 3), "median": med, "mad": round(mad, 4),
                     "baseline_size": len(baseline)},
            algorithm="mad",
        )


class PercentileBoostDetector:
    """
    Percentile-rank detector với dynamic threshold.

    Ý tưởng: trong một match nhỏ, một player vượt trội sẽ ở percentile
    90-100%. Tín hiệu này không cần baseline lớn — chỉ cần xếp hạng.
    """

    def detect(self, value: float, baseline: list[float], signal_name: str,
               top_percentile: float = 90.0, weight: float = 0.20) -> AdvancedSignal:
        baseline_clean = [float(x or 0) for x in baseline]
        if not baseline_clean:
            return AdvancedSignal(signal_name, value, 0.0, False, "LOW",
                                  {"reason": "empty_baseline"}, "percentile")

        all_vals = sorted(baseline_clean + [value])
        rank = all_vals.index(value) / len(all_vals) * 100
        # Adjust for ties at top
        same_value_count = all_vals.count(value)
        rank = (rank + same_value_count * 100 / len(all_vals)) / 1.0
        # If value is the max and unique → rank 100
        triggered = rank >= top_percentile
        score = min(1.0, rank / 100.0) * weight if triggered else 0.0

        return AdvancedSignal(
            signal_name=signal_name, value=value, score=score, triggered=triggered,
            severity="CRITICAL" if rank >= 99 else "HIGH" if rank >= 95 else "MEDIUM",
            details={"percentile": round(rank, 1), "top_threshold": top_percentile,
                     "baseline_size": len(baseline)},
            algorithm="percentile_boost",
        )


class MultiSignalAggregator:
    """
    Kết hợp nhiều tín hiệu yếu thành một tín hiệu mạnh.

    Domain-specific patterns cho aimbot / wallhack / smurf:
      - kill_death_purity: kills / (kills + deaths) → cheater thường 0.9+
      - headshot_kill_purity: headshot_kills / kills → aimbot 0.8+
      - accuracy_volume: shots_hit / shots_fired ở distance cao
      - kill_rate_z: kills cao bất thường so với thời gian match
      - kd_outlier: kd_ratio > median(peer) * threshold
    """

    # Thresholds tuned for aimbot detection
    PURITY_CRITICAL = 0.90
    PURITY_HIGH = 0.70
    HEADSHOT_PURITY_AIMBOT = 0.80
    DISTANCE_ABSURD = 80.0  # meter

    def evaluate(self, player_stats: dict[str, Any], player_id: str) -> list[AdvancedSignal]:
        signals = []

        kills = float(player_stats.get("kills") or 0)
        deaths = float(player_stats.get("deaths") or 0)
        headshot_kills = float(player_stats.get("headshot_kills", 0) or 0)
        hits = float(player_stats.get("hits") or 0)
        misses = float(player_stats.get("misses") or 0)
        accuracy = float(player_stats.get("accuracy") or 0)
        headshot_rate = float(player_stats.get("headshot_rate") or 0)
        avg_distance = float(player_stats.get("avg_distance") or 0)
        combat_events = float(player_stats.get("combat_events") or 0)

        # 1. Kill/Death purity — cheater giết nhiều, không chết
        if kills + deaths > 0:
            purity = kills / (kills + deaths)
            if purity >= self.PURITY_CRITICAL and kills >= 5:
                signals.append(AdvancedSignal(
                    signal_name="kd_purity_critical", value=purity,
                    score=0.40, triggered=True, severity="CRITICAL",
                    details={"purity": round(purity, 3), "kills": int(kills), "deaths": int(deaths)},
                    algorithm="multi_signal",
                ))
            elif purity >= self.PURITY_HIGH and kills >= 3:
                signals.append(AdvancedSignal(
                    signal_name="kd_purity_high", value=purity,
                    score=0.20, triggered=True, severity="HIGH",
                    details={"purity": round(purity, 3)},
                    algorithm="multi_signal",
                ))

        # 2. Headshot-kill purity — aimbot bắn headshot >80% trên tổng kill
        # Chỉ tính headshot gắn với kill; đếm headshot trên mọi event sẽ ra
        # tỉ lệ > 1 và báo động sai.
        if kills > 0:
            hs_purity = headshot_kills / kills
            if hs_purity >= self.HEADSHOT_PURITY_AIMBOT and kills >= 5:
                signals.append(AdvancedSignal(
                    signal_name="headshot_purity_aimbot", value=hs_purity,
                    score=0.35, triggered=True, severity="CRITICAL",
                    details={"hs_purity": round(hs_purity, 3),
                             "headshot_kills": int(headshot_kills),
                             "kills": int(kills)},
                    algorithm="multi_signal",
                ))

        # 3. Long-range impossible accuracy — kills ở distance > 80m
        avg_distance = float(player_stats.get("avg_distance") or 0)
        if avg_distance > self.DISTANCE_ABSURD and kills >= 3 and headshot_rate > 0.7:
            signals.append(AdvancedSignal(
                signal_name="long_range_aimbot", value=avg_distance,
                score=0.30, triggered=True, severity="CRITICAL",
                details={"avg_distance_m": round(avg_distance, 1),
                         "headshot_rate": round(headshot_rate, 3),
                         "kills": int(kills)},
                algorithm="multi_signal",
            ))

        # 4. Volume anomaly — số combat events bất thường cao (macro/farming)
        if combat_events >= 50 and kills >= 30:
            signals.append(AdvancedSignal(
                signal_name="volume_farming", value=combat_events,
                score=0.20, triggered=True, severity="HIGH",
                details={"combat_events": int(combat_events), "kills": int(kills)},
                algorithm="multi_signal",
            ))

        # 5. Combined "smoking gun" — kill_count extreme outlier
        # If a single player has > 5x the second-highest killer, that's aimbot
        signals.append(AdvancedSignal(
            signal_name="solo_dominator", value=kills, score=0.0,
            triggered=False, severity="LOW",
            details={"kills": int(kills)},
            algorithm="multi_signal",
        ))

        return signals

    def rank_against_peers(self, player_stats: dict, all_player_stats: list[dict]) -> list[AdvancedSignal]:
        """
        Cross-player ranking: nếu player này có kills > 3x player đứng thứ 2,
        trigger solo_dominator.
        """
        if len(all_player_stats) < 3:
            return []

        kills_sorted = sorted([float(p.get("kills") or 0) for p in all_player_stats], reverse=True)
        top1, top2 = kills_sorted[0], kills_sorted[1] if len(kills_sorted) > 1 else 0
        if top2 == 0:
            top2 = 1.0  # avoid div-by-zero
        ratio = top1 / top2

        signals = []
        if ratio >= 5.0 and top1 >= 10:
            signals.append(AdvancedSignal(
                signal_name="solo_dominator", value=top1,
                score=0.45, triggered=True, severity="CRITICAL",
                details={"top1_kills": int(top1), "top2_kills": int(top2), "ratio": round(ratio, 2)},
                algorithm="multi_signal",
            ))
        elif ratio >= 3.0 and top1 >= 5:
            signals.append(AdvancedSignal(
                signal_name="outlier_killer", value=top1,
                score=0.25, triggered=True, severity="HIGH",
                details={"top1_kills": int(top1), "top2_kills": int(top2), "ratio": round(ratio, 2)},
                algorithm="multi_signal",
            ))
        return signals
