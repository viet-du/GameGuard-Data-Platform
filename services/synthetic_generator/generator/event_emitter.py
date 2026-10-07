"""
Event emitter — generates game telemetry events for a match.

This is the core event generation engine. It produces all event types
(session, match, combat, movement, system) with realistic timing,
with fault injection support for DQ testing.
"""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta
from typing import Any, Optional

from generator.archetypes import PlayerArchetype, ARCHETYPES
from generator.sessionizer import Session, Sessionizer
from generator.matchmaker import Match, MatchMaker


WEAPONS = [
    "rifle", "smg", "shotgun", "sniper", "pistol",
    "lmg", "knife", "grenade", "smoke", "flash",
]

MATERIALS = ["metal", "concrete", "wood", "glass", "water"]


class EventEmitter:
    """
    Generates realistic game telemetry events.
    
    Produces:
    - Session events (login, logout, session_start, session_end)
    - Match events (match_start, player_joined, match_end)
    - Combat events (weapon_fire, hit, damage, kill, death)
    - Movement events (position_update, vehicle_enter, vehicle_exit)
    - System events (crash, latency, game_version)
    
    Supports fault injection for DQ testing.
    """

    def __init__(
        self,
        seed: int = 42,
        inject_dq_faults: bool = False,
        dq_fault_rate: float = 0.01,
    ):
        self.rng = random.Random(seed)
        self.inject_dq_faults = inject_dq_faults
        self.dq_fault_rate = dq_fault_rate
        self._event_counter = 0

    def _next_event_id(self) -> str:
        self._event_counter += 1
        return f"evt_{uuid.uuid4().hex[:12]}"

    def _should_inject_fault(self) -> bool:
        """Determine if a DQ fault should be injected."""
        return self.inject_dq_faults and self.rng.random() < self.dq_fault_rate

    def emit_combat_events(
        self,
        match: Match,
        player_id: str,
        archetype: PlayerArchetype,
        player_stats: dict[str, Any],
        base_time: datetime,
    ) -> list[dict[str, Any]]:
        """
        Generate combat events for a player in a match.
        
        Args:
            match: The match object
            player_id: Player identifier
            archetype: Player's archetype
            player_stats: Pre-computed match statistics
            base_time: Match start time
        
        Returns:
            List of combat event dictionaries
        """
        events = []
        kills = player_stats.get("kills", 0)
        deaths = player_stats.get("deaths", 0)
        shots_fired = player_stats.get("shots_fired", 50)
        headshots = player_stats.get("headshots", 0)

        # Generate weapon_fire events
        current_time = base_time
        remaining_shots = shots_fired
        remaining_headshots = headshots

        while remaining_shots > 0:
            shots_in_burst = self.rng.randint(1, min(5, remaining_shots))
            current_time += timedelta(milliseconds=self.rng.randint(50, 500))

            for i in range(shots_in_burst):
                weapon = self.rng.choice(WEAPONS)
                distance = abs(self.rng.gauss(50, 30))
                headshot = remaining_headshots > 0 and self.rng.random() < 0.5
                if headshot:
                    remaining_headshots -= 1

                event = self._build_event(
                    event_type="combat",
                    subtype="weapon_fire",
                    player_id=player_id,
                    match_id=match.match_id,
                    server_id=match.server_id,
                    game_version="1.4.2",
                    timestamp=current_time + timedelta(milliseconds=i * 20),
                    payload={
                        "weapon": weapon,
                        "distance": round(distance, 1),
                        "headshot": headshot,
                        "accuracy_component": self.rng.random(),
                    },
                )

                # Inject fault: missing player_id
                if self._should_inject_fault() and self.rng.random() < 0.3:
                    event = self._inject_null_field(event, "player_id")

                events.append(event)
                remaining_shots -= 1

            current_time += timedelta(milliseconds=self.rng.randint(200, 1000))

        # Generate hit/damage events proportional to shots_hit
        shots_hit = int(shots_fired * player_stats.get("accuracy", 0.3))
        for i in range(min(shots_hit, kills * 3 + deaths * 2)):
            current_time += timedelta(milliseconds=self.rng.randint(100, 800))
            weapon = self.rng.choice(WEAPONS)

            event = self._build_event(
                event_type="combat",
                subtype=self.rng.choice(["hit", "damage"]),
                player_id=player_id,
                match_id=match.match_id,
                server_id=match.server_id,
                game_version="1.4.2",
                timestamp=current_time,
                payload={
                    "weapon": weapon,
                    "distance": round(abs(self.rng.gauss(50, 30)), 1),
                    "damage": self.rng.randint(10, 100),
                    "headshot": self.rng.random() < player_stats.get("headshot_rate", 0.2),
                    "victim_id": self.rng.choice(match.player_ids),
                },
            )
            events.append(event)

        # Generate kill events
        for i in range(kills):
            current_time += timedelta(seconds=self.rng.randint(5, 60))
            victim_id = self.rng.choice([p for p in match.player_ids if p != player_id])

            event = self._build_event(
                event_type="combat",
                subtype="kill",
                player_id=player_id,
                match_id=match.match_id,
                server_id=match.server_id,
                game_version="1.4.2",
                timestamp=current_time,
                payload={
                    "weapon": self.rng.choice(WEAPONS),
                    "distance": round(abs(self.rng.gauss(60, 40)), 1),
                    "headshot": self.rng.random() < player_stats.get("headshot_rate", 0.2),
                    "victim_id": victim_id,
                    "damage": self.rng.randint(30, 120),
                },
            )
            events.append(event)

        # Generate death events
        for i in range(deaths):
            current_time += timedelta(seconds=self.rng.randint(3, 45))
            attacker_id = self.rng.choice([p for p in match.player_ids if p != player_id])

            event = self._build_event(
                event_type="combat",
                subtype="death",
                player_id=player_id,
                match_id=match.match_id,
                server_id=match.server_id,
                game_version="1.4.2",
                timestamp=current_time,
                payload={
                    "weapon": self.rng.choice(WEAPONS),
                    "attacker_id": attacker_id,
                    "damage_taken": self.rng.randint(30, 120),
                    "cause": "elimination",
                },
            )
            events.append(event)

        return events

    def emit_movement_events(
        self,
        match: Match,
        player_id: str,
        base_time: datetime,
        count: int = 100,
    ) -> list[dict[str, Any]]:
        """Generate movement events for a player."""
        events = []
        current_time = base_time
        x, y, z = self.rng.uniform(0, 1000), self.rng.uniform(0, 1000), self.rng.uniform(0, 100)

        for i in range(count):
            current_time += timedelta(milliseconds=self.rng.randint(100, 1000))
            dx = self.rng.uniform(-50, 50)
            dy = self.rng.uniform(-50, 50)
            dz = self.rng.uniform(-5, 5)
            x, y, z = x + dx, y + dy, z + dz

            event = self._build_event(
                event_type="movement",
                subtype="position_update",
                player_id=player_id,
                match_id=match.match_id,
                server_id=match.server_id,
                game_version="1.4.2",
                timestamp=current_time,
                payload={
                    "x": round(x, 2),
                    "y": round(y, 2),
                    "z": round(z, 2),
                    "velocity": round(abs(self.rng.gauss(200, 50)), 1),
                    "in_vehicle": False,
                },
            )

            # Inject fault: invalid coordinates
            if self._should_inject_fault() and self.rng.random() < 0.2:
                event["payload"]["x"] = None  # Null coordinate

            events.append(event)

        return events

    def emit_system_events(
        self,
        match: Match,
        base_time: datetime,
    ) -> list[dict[str, Any]]:
        """Generate system events for a match."""
        events = []

        # Version event at start
        events.append(self._build_event(
            event_type="system",
            subtype="game_version",
            player_id="SYSTEM",
            match_id=match.match_id,
            server_id=match.server_id,
            game_version="1.4.2",
            timestamp=base_time,
            payload={"version": "1.4.2", "build": "20261007"},
        ))

        # Latency events
        if self.rng.random() < 0.3:
            events.append(self._build_event(
                event_type="system",
                subtype="latency",
                player_id=self.rng.choice(match.player_ids),
                match_id=match.match_id,
                server_id=match.server_id,
                game_version="1.4.2",
                timestamp=base_time + timedelta(seconds=self.rng.randint(10, 60)),
                payload={"latency_ms": abs(self.rng.gauss(40, 20)), "server_region": match.region},
            ))

        return events

    def _build_event(
        self,
        event_type: str,
        subtype: str,
        player_id: str,
        match_id: str,
        server_id: str,
        game_version: str,
        timestamp: datetime,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Build a complete event dictionary.
        
        Args:
            event_type: High-level event type
            subtype: Specific event subtype
            player_id: Player identifier
            match_id: Match identifier
            server_id: Server identifier
            game_version: Game version
            timestamp: Event timestamp
            payload: Event payload
        
        Returns:
            Complete event dictionary
        """
        return {
            "event_id": self._next_event_id(),
            "event_type": event_type,
            "schema_version": 2,
            "player_id": player_id,
            "match_id": match_id,
            "event_time": timestamp.isoformat(),
            "ingestion_time": timestamp.isoformat(),  # Set by collector, placeholder here
            "game_version": game_version,
            "server_id": server_id,
            "payload": {
                **payload,
                f"{event_type}_subtype": subtype,
            },
        }

    def _inject_null_field(self, event: dict[str, Any], field: str) -> dict[str, Any]:
        """Inject a null field to simulate a data quality fault."""
        if field in event:
            event[field] = None
        return event
