#!/usr/bin/env python3
"""
GameGuard Live Simulator — interactive end-to-end demo.

Mô phỏng một trận đấu multiplayer FPS thu nhỏ với 10 người chơi,
trong đó có 1 cheater sử dụng aimbot + wallhack. Chương trình:

  1. Tạo session, match và event real-time theo đúng contract v2.
  2. In ra terminal một "battle log" trực quan, dễ đọc.
  3. Gửi events tới Kafka topic `game.events.raw` (nếu Kafka sẵn sàng).
  4. Ở cuối match, in bảng xếp hạng + flag cheater (dựa trên ground truth).
  5. Tạo báo cáo ngắn cho thấy hành vi cheater khác biệt thế nào
     so với normal players (KD, headshot%, accuracy, tốc độ di chuyển...).

Mục đích: demo end-to-end để dễ chứng minh pipeline hoạt động
mà không cần generate 1M events.

Usage:
    # 1 match, gửi vào Kafka nếu có, nếu không thì in stdout
    python scripts/live_game_simulator.py

    # 3 match liên tiếp, output JSON to file
    python scripts/live_game_simulator.py --matches 3 --output file

    # chỉ in ra terminal, không cần Kafka
    python scripts/live_game_simulator.py --no-kafka
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

# ── Pretty printing ────────────────────────────────────────────────────────────

class C:
    """ANSI color codes."""
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    WHITE = "\033[37m"
    BG_RED = "\033[41m"


def clear_screen() -> None:
    os.system("cls" if os.name == "nt" else "clear")


def banner(title: str, color: str = C.CYAN) -> None:
    bar = "═" * 60
    print(f"{color}{bar}{C.RESET}")
    print(f"{color}{C.BOLD}  {title}{C.RESET}")
    print(f"{color}{bar}{C.RESET}")


def status_line(label: str, value: str, color: str = C.WHITE) -> None:
    print(f"  {C.DIM}{label:<22}{C.RESET} {color}{value}{C.RESET}")


# ── Domain models (mirror doc §4.2) ──────────────────────────────────────────

@dataclass
class GamePlayer:
    """Một người chơi trong trận."""
    player_id: str
    name: str
    team: str  # "A" hoặc "B"
    is_cheater: bool = False
    skill: float = 0.5  # 0..1
    # runtime stats
    kills: int = 0
    deaths: int = 0
    shots_fired: int = 0
    shots_hit: int = 0
    headshots: int = 0
    damage_dealt: float = 0.0
    distance_moved: float = 0.0
    speed_samples: list[float] = field(default_factory=list)
    reaction_times_ms: list[int] = field(default_factory=list)
    # cheat-specific
    instant_kills: int = 0  # kills có reaction time < 50ms
    perfect_aim_shots: int = 0  # shots có headshot mà không có miss


@dataclass
class Match:
    match_id: str
    map_name: str
    mode: str
    server_id: str
    game_version: str
    started_at: datetime
    ended_at: datetime | None = None
    players: list[GamePlayer] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)


# ── Cheat behaviors ──────────────────────────────────────────────────────────

class CheatController:
    """
    Mô phỏng 3 loại gian lận phổ biến:

      - AIMBOT:     bắn headshot cực chính xác, reaction time gần như bằng 0.
      - WALLHACK:   bắn qua tường, kill khi đối thủ ở xa và sau vật cản.
      - SPEEDHACK:  di chuyển nhanh hơn người bình thường 2-3 lần.
    """

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng

    def aimbot_engaged(self) -> bool:
        """Tỉ lệ 90% shot là headshot khi bật aimbot."""
        return self.rng.random() < 0.90

    def wallhack_active(self) -> bool:
        return self.rng.random() < 0.40

    def speedhack_multiplier(self) -> float:
        return 2.5


# ── Event factories (theo contract v2) ───────────────────────────────────────

class EventFactory:
    """
    Sinh event đúng schema GameGuard event contract v2.
    """

    def __init__(self, match: Match) -> None:
        self.match = match
        self.rng = random.Random(42)

    def _base(self, event_type: str, player_id: str, payload: dict) -> dict:
        now = datetime.now(timezone.utc)
        return {
            "event_id": f"evt_{uuid.uuid4().hex[:12]}",
            "event_type": event_type,
            "schema_version": 2,
            "player_id": player_id,
            "match_id": self.match.match_id,
            "event_time": now.isoformat(),
            "ingestion_time": now.isoformat(),
            "game_version": self.match.game_version,
            "server_id": self.match.server_id,
            "payload": payload,
        }

    def session_login(self, p: GamePlayer) -> dict:
        return self._base("session", p.player_id, {
            "subtype": "login",
            "session_id": f"sess_{uuid.uuid4().hex[:8]}",
        })

    def match_start(self) -> dict:
        return self._base("match", self.match.players[0].player_id, {
            "subtype": "match_start",
            "map": self.match.map_name,
            "mode": self.match.mode,
            "max_players": 10,
        })

    def match_end(self) -> dict:
        return self._base("match", self.match.players[0].player_id, {
            "subtype": "match_end",
            "duration_seconds": int(
                (datetime.now(timezone.utc) - self.match.started_at).total_seconds()
            ),
        })

    def combat_shot(self, p: GamePlayer, headshot: bool) -> dict:
        return self._base("combat", p.player_id, {
            "subtype": "weapon_fire",
            "weapon": "rifle",
            "headshot": headshot,
            "outcome": "hit" if headshot else "miss",
            "distance": round(self.rng.uniform(20, 200), 1),
            "damage": 32 if headshot else 12,
        })

    def combat_kill(
        self, killer: GamePlayer, victim: GamePlayer, headshot: bool
    ) -> dict:
        return self._base("combat", killer.player_id, {
            "subtype": "kill",
            "weapon": "rifle",
            "attacker_id": killer.player_id,
            "victim_id": victim.player_id,
            "headshot": headshot,
            "outcome": "kill",
            "distance": round(self.rng.uniform(20, 200), 1),
            "damage": 100,
        })

    def combat_death(self, victim: GamePlayer, killer: GamePlayer) -> dict:
        return self._base("combat", victim.player_id, {
            "subtype": "death",
            "weapon": "rifle",
            "attacker_id": killer.player_id,
            "victim_id": victim.player_id,
            "outcome": "death",
            "damage": 100,
        })

    def movement_update(self, p: GamePlayer, speed_mps: float) -> dict:
        return self._base("movement", p.player_id, {
            "subtype": "position_update",
            "speed_mps": round(speed_mps, 2),
            "position": {"x": self.rng.uniform(0, 1000), "y": self.rng.uniform(0, 1000)},
        })

    def system_lag(self) -> dict:
        return self._base("system", self.match.players[0].player_id, {
            "subtype": "latency",
            "rtt_ms": self.rng.randint(20, 80),
        })

    def report(self, reporter: GamePlayer, reported: GamePlayer) -> dict:
        return self._base("report", reporter.player_id, {
            "subtype": "player_report",
            "report_id": f"rpt_{uuid.uuid4().hex[:8]}",
            "reporter_id": reporter.player_id,
            "reported_player_id": reported.player_id,
            "reason": "suspicious_aim",
            "match_id": self.match.match_id,
        })


# ── Live match engine ────────────────────────────────────────────────────────

class LiveMatchEngine:
    """
    Chạy 1 match 10 người trong ~30 giây thực (mỗi tick ~0.5s).
    """

    def __init__(
        self,
        match: Match,
        emit: Callable[[dict], None],
        on_tick: Callable[[Match], None] | None = None,
        tick_seconds: float = 0.4,
    ) -> None:
        self.match = match
        self.emit = emit
        self.on_tick = on_tick
        self.tick_seconds = tick_seconds
        self.rng = random.Random(42)
        self.cheat = CheatController(self.rng)
        self.fac = EventFactory(match)
        self.alive = {p.player_id: True for p in match.players}

    # ── Helpers ──────────────────────────────────────────────────────────

    def _pick_target(self, attacker: GamePlayer) -> GamePlayer | None:
        enemies = [
            p for p in self.match.players
            if p.team != attacker.team and self.alive[p.player_id]
        ]
        if not enemies:
            return None
        # Cheater với wallhack: chọn đối thủ bất kỳ (kể cả xa)
        if attacker.is_cheater and self.cheat.wallhack_active():
            return self.rng.choice(enemies)
        # Bình thường: chỉ chọn trong tầm gần
        return self.rng.choice(enemies[:3])

    def _speed(self, p: GamePlayer) -> float:
        base = self.rng.uniform(3.0, 5.0)  # m/s, bình thường
        if p.is_cheater:
            base *= self.cheat.speedhack_multiplier()
        return base

    def _reaction_time(self, p: GamePlayer) -> int:
        if p.is_cheater:
            return self.rng.randint(10, 60)  # 10-60ms (cheater cực nhanh)
        # normal: 200-500ms
        return self.rng.randint(200, 500)

    # ── Main loop ────────────────────────────────────────────────────────

    def run(self) -> None:
        # 1. login tất cả players
        for p in self.match.players:
            self.emit(self.fac.session_login(p))
            self._maybe_announce_player(p)

        # 2. match_start
        self.emit(self.fac.match_start())
        print(f"\n  {C.BOLD}▶ MATCH STARTED{C.RESET} "
              f"on {self.match.map_name} ({self.match.mode})\n")

        tick = 0
        while any(self.alive.values()) and tick < 200:
            tick += 1
            self._tick()
            time.sleep(self.tick_seconds)

        # 3. match_end
        self.match.ended_at = datetime.now(timezone.utc)
        self.emit(self.fac.match_end())

    def _tick(self) -> None:
        # chọn 1-2 actions ngẫu nhiên
        alive_players = [p for p in self.match.players if self.alive[p.player_id]]
        if not alive_players:
            return

        for actor in alive_players:
            action = self.rng.choices(
                ["move", "shoot", "reload", "report"],
                weights=[5, 8, 2, 1],
            )[0]
            if action == "move":
                speed = self._speed(actor)
                actor.speed_samples.append(speed)
                actor.distance_moved += speed * self.tick_seconds
                self.emit(self.fac.movement_update(actor, speed))
            elif action == "shoot":
                self._shoot(actor)
            elif action == "reload":
                pass  # không emit event
            elif action == "report":
                # thỉnh thoảng normal player báo cáo cheater
                cheater = next(
                    (p for p in self.match.players if p.is_cheater), None
                )
                if cheater and actor is not cheater:
                    self.emit(self.fac.report(actor, cheater))
                    self._log(
                        f"{actor.name} {C.YELLOW}REPORTED{C.RESET} "
                        f"{cheater.name} for suspicious aim",
                        C.YELLOW,
                    )

        # system latency event thỉnh thoảng
        if self.rng.random() < 0.05:
            self.emit(self.fac.system_lag())

        if self.on_tick:
            self.on_tick(self.match)

    def _shoot(self, attacker: GamePlayer) -> None:
        target = self._pick_target(attacker)
        if not target:
            return
        reaction = self._reaction_time(attacker)
        attacker.reaction_times_ms.append(reaction)

        # xác định headshot?
        if attacker.is_cheater and self.cheat.aimbot_engaged():
            headshot = True
            attacker.perfect_aim_shots += 1
        else:
            headshot = self.rng.random() < attacker.skill * 0.3  # skill-based

        attacker.shots_fired += 1
        self.emit(self.fac.combat_shot(attacker, headshot))

        # hit chance dựa trên skill
        hit_chance = attacker.skill
        if attacker.is_cheater:
            hit_chance = 0.95  # cheater luôn trúng

        if self.rng.random() < hit_chance:
            attacker.shots_hit += 1
            attacker.damage_dealt += 100 if headshot else 32
            if headshot:
                attacker.headshots += 1
            # kill?
            if headshot or self.rng.random() < 0.3:
                attacker.kills += 1
                target.deaths += 1
                self.alive[target.player_id] = False
                self.emit(self.fac.combat_kill(attacker, target, headshot))
                self.emit(self.fac.combat_death(target, attacker))
                if reaction < 80:
                    attacker.instant_kills += 1
                self._log_kill(attacker, target, headshot, reaction)
        else:
            # miss event đã được emit ở combat_shot với outcome=miss
            pass

    # ── Logging ──────────────────────────────────────────────────────────

    def _log(self, msg: str, color: str = C.WHITE) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        print(f"  {C.DIM}[{ts}]{C.RESET} {msg}")

    def _log_kill(
        self, killer: GamePlayer, victim: GamePlayer, headshot: bool, rt: int
    ) -> None:
        hs_tag = f" {C.RED}HEADSHOT{C.RESET}" if headshot else ""
        rt_tag = ""
        if rt < 80:
            rt_tag = f" {C.BG_RED}{C.WHITE} RT={rt}ms! {C.RESET}"
        elif rt < 150:
            rt_tag = f" {C.YELLOW}RT={rt}ms{C.RESET}"
        cheat_tag = f" {C.RED}{C.BOLD}⚠ CHEATER{C.RESET}" if killer.is_cheater else ""
        self._log(
            f"{killer.name}{cheat_tag} {C.MAGENTA}☠{C.RESET} "
            f"{victim.name}{hs_tag}{rt_tag}"
        )

    def _maybe_announce_player(self, p: GamePlayer) -> None:
        tag = f" {C.RED}{C.BOLD}⚠ CHEATER ⚠{C.RESET}" if p.is_cheater else ""
        if p.is_cheater:
            print(f"  {C.DIM}player joined:{C.RESET} "
                  f"{C.BOLD}{p.name}{C.RESET} (team {p.team}){tag}")


# ── Output sink: Kafka (optional) hoặc stdout/file ───────────────────────────

class EventSink:
    def __init__(self, mode: str = "auto", filepath: str | None = None) -> None:
        self.mode = mode
        self.filepath = filepath
        self.producer = None
        self.file_handle = None
        self._file_events: list[dict] = []
        self.sent_count = 0
        self._init()

    def _init(self) -> None:
        if self.mode in ("auto", "kafka"):
            try:
                # Try to import and create producer
                from confluent_kafka import Producer
                bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
                self.producer = Producer({
                    "bootstrap.servers": bootstrap,
                    "linger.ms": 50,
                })
                self.mode = "kafka"
                print(f"  {C.GREEN}✓ Kafka producer ready{C.RESET} "
                      f"(bootstrap={bootstrap})")
            except Exception as e:
                if self.mode == "kafka":
                    raise
                self.producer = None
                self.mode = "stdout"
                print(f"  {C.YELLOW}⚠ Kafka unavailable ({e.__class__.__name__}); "
                      f"falling back to stdout{C.RESET}")

        if self.mode == "file":
            assert self.filepath, "filepath required for file mode"
            self.file_handle = open(self.filepath, "w", encoding="utf-8")
            print(f"  {C.GREEN}✓ Writing events to {self.filepath}{C.RESET}")

    def emit(self, event: dict) -> None:
        self.sent_count += 1
        if self.producer is not None:
            try:
                self.producer.produce(
                    "game.events.raw",
                    key=event["player_id"].encode("utf-8"),
                    value=json.dumps(event).encode("utf-8"),
                )
                self.producer.poll(0)
            except Exception as e:
                # Silent fallback for one event
                self.producer = None
                print(f"  {C.RED}Kafka produce failed: {e}{C.RESET}")
        if self.file_handle is not None:
            self.file_handle.write(json.dumps(event) + "\n")
            self.file_handle.flush()
        if self.mode == "stdout":
            self._file_events.append(event)

    def flush(self) -> None:
        if self.producer is not None:
            self.producer.flush(10)
        if self.file_handle is not None:
            self.file_handle.close()
        if self.mode == "stdout":
            print(f"\n  {C.DIM}(Captured {len(self._file_events)} events in memory){C.RESET}")


# ── Match setup ─────────────────────────────────────────────────────────────

MAPS = ["Bastion", "Dustfield", "Harbor", "Skyline", "Nexus"]
MODES = ["team_deathmatch", "search_and_destroy", "domination"]


def make_match(seed: int = 42, cheater_id: str = "P004") -> Match:
    rng = random.Random(seed)
    team_a = []
    team_b = []
    for i in range(10):
        player = GamePlayer(
            player_id=f"P{i+1:03d}",
            name=f"Player_{i+1:02d}",
            team="A" if i < 5 else "B",
            skill=rng.uniform(0.3, 0.7),
        )
        if player.player_id == cheater_id:
            player.is_cheater = True
            player.skill = 0.95  # cheater giỏi
        if player.team == "A":
            team_a.append(player)
        else:
            team_b.append(player)
    return Match(
        match_id=f"M{uuid.uuid4().hex[:8].upper()}",
        map_name=rng.choice(MAPS),
        mode=rng.choice(MODES),
        server_id="SEA-17",
        game_version="1.4.2",
        started_at=datetime.now(timezone.utc),
        players=team_a + team_b,
    )


# ── Post-match report ────────────────────────────────────────────────────────

def print_scoreboard(match: Match) -> None:
    print()
    banner("FINAL SCOREBOARD", C.CYAN)
    print(f"  {C.DIM}match_id:{C.RESET} {match.match_id}")
    print(f"  {C.DIM}map/mode:{C.RESET} {match.map_name} / {match.mode}")
    print()

    rows = []
    for p in match.players:
        kd = p.kills / max(1, p.deaths)
        acc = (p.shots_hit / max(1, p.shots_fired)) * 100
        hs_pct = (p.headshots / max(1, p.kills)) * 100
        avg_speed = sum(p.speed_samples) / max(1, len(p.speed_samples))
        max_speed = max(p.speed_samples) if p.speed_samples else 0
        rt_avg = (sum(p.reaction_times_ms) / max(1, len(p.reaction_times_ms)))
        cheat_marker = (
            f"{C.RED}{C.BOLD} ⚠ CHEATER{C.RESET}" if p.is_cheater else ""
        )
        rows.append(
            (p.name, p.team, p.kills, p.deaths, f"{kd:.2f}",
             f"{acc:.1f}%", f"{hs_pct:.0f}%",
             f"{avg_speed:.1f}/{max_speed:.1f} m/s",
             f"{rt_avg:.0f}ms", cheat_marker)
        )
    # sort by kills desc
    rows.sort(key=lambda r: -r[2])
    headers = ["Player", "T", "K", "D", "K/D", "ACC", "HS%",
               "SPEED (avg/max)", "RT (avg)", ""]
    print(f"  {C.BOLD}{' | '.join(h.ljust(14) for h in headers)}{C.RESET}")
    print(f"  {C.DIM}{'-' * 130}{C.RESET}")
    for r in rows:
        cells = [str(c).ljust(14) for c in r]
        print(f"  {' | '.join(cells)}")


def print_detection_signals(match: Match) -> None:
    """
    In ra các tín hiệu mà detection engine sẽ dùng để flag cheater.

    So sánh cheater vs nhóm normal để thấy sự khác biệt.
    """
    print()
    banner("DETECTION SIGNALS (cheater vs normal)", C.YELLOW)
    cheater = next((p for p in match.players if p.is_cheater), None)
    if not cheater:
        print(f"  {C.DIM}(no cheater in this match){C.RESET}")
        return
    normals = [p for p in match.players if not p.is_cheater]

    def avg(lst: list[float]) -> float:
        return sum(lst) / len(lst) if lst else 0.0

    normal_rt = avg([rt for p in normals for rt in p.reaction_times_ms])
    cheater_rt = avg(cheater.reaction_times_ms) if cheater.reaction_times_ms else 0
    normal_acc = avg([p.shots_hit / max(1, p.shots_fired) for p in normals]) * 100
    cheater_acc = (cheater.shots_hit / max(1, cheater.shots_fired)) * 100
    normal_hs = avg([
        (p.headshots / max(1, p.kills)) * 100
        for p in normals if p.kills > 0
    ])
    cheater_hs = (cheater.headshots / max(1, cheater.kills)) * 100
    normal_speed = avg([avg(p.speed_samples) for p in normals if p.speed_samples])
    cheater_speed = avg(cheater.speed_samples) if cheater.speed_samples else 0

    signals = [
        ("Avg reaction time",   f"{normal_rt:.0f} ms",  f"{cheater_rt:.0f} ms",
         "cheater < 100ms" if cheater_rt < 100 else "ok"),
        ("Accuracy",            f"{normal_acc:.1f}%",   f"{cheater_acc:.1f}%",
         "cheater > 80%" if cheater_acc > 80 else "ok"),
        ("Headshot %",          f"{normal_hs:.0f}%",    f"{cheater_hs:.0f}%",
         "cheater > 60%" if cheater_hs > 60 else "ok"),
        ("Avg move speed",      f"{normal_speed:.1f} m/s",
         f"{cheater_speed:.1f} m/s",
         "cheater > 2x normal" if cheater_speed > 2 * max(1, normal_speed) else "ok"),
        ("Instant kills (RT<80ms)", "0", f"{cheater.instant_kills}",
         "flag" if cheater.instant_kills > 0 else "ok"),
        ("Perfect-aim shots",   "0", f"{cheater.perfect_aim_shots}",
         "flag" if cheater.perfect_aim_shots > 0 else "ok"),
    ]
    for name, n, c, verdict in signals:
        v_color = C.RED if verdict != "ok" else C.GREEN
        v_text = f"⚠ {verdict}" if verdict != "ok" else "✓ normal"
        print(f"  {C.DIM}{name:<24}{C.RESET}  "
              f"normal={C.WHITE}{n:<10}{C.RESET}  "
              f"cheater={C.YELLOW}{c:<10}{C.RESET}  "
              f"{v_color}{v_text}{C.RESET}")

    print()
    print(f"  {C.BOLD}Expected risk score (cheater): "
          f"{C.RED}HIGH_RISK{C.RESET}")
    print(f"  {C.BOLD}Expected queue:               "
          f"{C.RED}REVIEW / HIGH_RISK{C.RESET}")


# ── Main ────────────────────────────────────────────────────────────────────

def main() -> int:
    parser = argparse.ArgumentParser(
        description="GameGuard Live Simulator — 1 match với 1 cheater",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--matches", type=int, default=1,
                        help="Số match liên tiếp (default: 1)")
    parser.add_argument("--seed", type=int, default=42,
                        help="Random seed")
    parser.add_argument("--cheater-id", default="P004",
                        help="Player ID nào là cheater (default: P004)")
    parser.add_argument("--tick", type=float, default=0.3,
                        help="Giây giữa các tick (default: 0.3)")
    parser.add_argument("--no-kafka", action="store_true",
                        help="Không kết nối Kafka, chỉ in stdout")
    parser.add_argument("--output", choices=["auto", "stdout", "kafka", "file"],
                        default="auto")
    parser.add_argument("--file", help="Path file JSONL output (khi --output=file)")
    args = parser.parse_args()

    if args.no_kafka:
        args.output = "stdout"

    clear_screen()
    banner("GAMEGUARD LIVE SIMULATOR", C.CYAN)
    print(f"  {C.DIM}A live multiplayer FPS match with a hidden cheater.{C.RESET}")
    print(f"  {C.DIM}Watch the battle log; then see how obvious the cheating "
          f"is in the post-match report.{C.RESET}\n")

    sink = EventSink(
        mode=args.output,
        filepath=args.file,
    )

    for m_idx in range(args.matches):
        print()
        banner(f"MATCH {m_idx + 1}/{args.matches}", C.MAGENTA)
        match = make_match(seed=args.seed + m_idx, cheater_id=args.cheater_id)
        status_line("match_id", match.match_id)
        status_line("map", f"{match.map_name} ({match.mode})")
        status_line("server", match.server_id)
        status_line("game_version", match.game_version)
        status_line("players", str(len(match.players)))
        cheater = next(p for p in match.players if p.is_cheater)
        status_line("cheater", f"{cheater.name} (team {cheater.team})", C.RED)

        engine = LiveMatchEngine(
            match=match,
            emit=sink.emit,
            tick_seconds=args.tick,
        )
        engine.run()

        print_scoreboard(match)
        print_detection_signals(match)
        print()
        status_line("events emitted", str(sink.sent_count), C.GREEN)

    sink.flush()
    print()
    banner("SIMULATION COMPLETE", C.GREEN)
    if args.output != "stdout":
        print(f"  {C.DIM}Events are flowing into the data platform.{C.RESET}")
        print(f"  {C.DIM}Open Grafana → pipeline-health dashboard to see "
              f"the spike.{C.RESET}")
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
