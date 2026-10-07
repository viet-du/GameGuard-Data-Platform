"""
Match maker — creates realistic multiplayer matches with team compositions.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass
class Match:
    """A multiplayer game match."""
    match_id: str
    started_at: datetime
    ended_at: datetime
    duration_seconds: int
    map_name: str
    game_mode: str
    server_id: str
    region: str
    player_ids: list[str]
    teams: dict[str, list[str]]  # team_name -> player_ids
    max_players: int


class MatchMaker:
    """
    Creates realistic multiplayer matches.
    
    Matches have:
    - Balanced team compositions (skill-based where possible)
    - Realistic maps, modes, and durations
    - Server/region assignment
    """

    MAPS = [
        "Dust2", "Mirage", "Inferno", "Nuke", "Overpass",
        "Cache", "Train", "Cobblestone", "Vertigo", "Ancient",
        "Fracture", "District", "Rust", "Pipeline", "Suburban",
    ]

    MODES = ["tdm", "rank", "custom", "survival", "ffa"]

    SERVERS_BY_REGION = {
        "NA": ["NA-1", "NA-2", "NA-3", "NA-WEST-1", "NA-EAST-1"],
        "EU": ["EU-1", "EU-2", "EU-3", "EU-WEST-1", "EU-CENTRAL-1"],
        "SEA": ["SEA-1", "SEA-2", "SEA-3", "SEA-4", "SEA-5"],
        "LATAM": ["LATAM-1", "LATAM-2"],
        "OCE": ["OCE-1", "OCE-2"],
    }

    def __init__(self, seed: int = 42):
        self.rng = random.Random(seed)
        self._match_counter = 0

    def generate_match(
        self,
        player_ids: list[str],
        base_time: datetime,
        game_version: str,
    ) -> Match:
        """
        Generate a match with the given players.
        
        Args:
            player_ids: List of player IDs in the match
            base_time: When the match starts
            game_version: Game version string
        
        Returns:
            A Match object
        """
        self._match_counter += 1
        match_id = f"mat_{self._match_counter:08d}"

        # Assign teams (first half vs second half)
        mid = len(player_ids) // 2
        teams = {
            "alpha": player_ids[:mid],
            "bravo": player_ids[mid:],
        }

        # Map and mode
        game_mode = self.rng.choice(self.MODES)
        map_name = self.rng.choice(self.MAPS)

        # Duration: 10-30 minutes for most modes
        duration_seconds = self.rng.randint(600, 1800)
        if game_mode == "ffa":
            duration_seconds = self.rng.randint(300, 900)
        elif game_mode == "rank":
            duration_seconds = self.rng.randint(900, 2400)

        # Region from player regions
        region = self._infer_region(player_ids)
        server_id = self.rng.choice(self.SERVERS_BY_REGION.get(region, ["NA-1"]))

        return Match(
            match_id=match_id,
            started_at=base_time,
            ended_at=base_time,
            duration_seconds=duration_seconds,
            map_name=map_name,
            game_mode=game_mode,
            server_id=server_id,
            region=region,
            player_ids=player_ids,
            teams=teams,
            max_players=len(player_ids),
        )

    def _infer_region(self, player_ids: list[str]) -> str:
        """Infer the region from player IDs (simplified)."""
        return self.rng.choice(list(self.SERVERS_BY_REGION.keys()))

    def generate_match_start_event(self, match: Match) -> dict[str, Any]:
        """Generate the match_start event."""
        return {
            "event_id": f"evt_match_start_{match.match_id}",
            "event_type": "match",
            "match_subtype": "match_start",
            "match_id": match.match_id,
            "map": match.map_name,
            "mode": match.game_mode,
            "max_players": match.max_players,
            "server_id": match.server_id,
            "region": match.region,
        }

    def generate_match_end_event(self, match: Match) -> dict[str, Any]:
        """Generate the match_end event."""
        return {
            "event_id": f"evt_match_end_{match.match_id}",
            "event_type": "match",
            "match_subtype": "match_end",
            "match_id": match.match_id,
            "duration_seconds": match.duration_seconds,
            "winner_team": self.rng.choice(["alpha", "bravo"]),
            "server_id": match.server_id,
        }

    def generate_player_joined_events(self, match: Match) -> list[dict[str, Any]]:
        """Generate player_joined events for all players."""
        events = []
        for player_id in match.player_ids:
            events.append({
                "event_id": f"evt_joined_{match.match_id}_{player_id}",
                "event_type": "match",
                "match_subtype": "player_joined",
                "player_id": player_id,
                "match_id": match.match_id,
                "team": self._get_team_for_player(match, player_id),
                "server_id": match.server_id,
            })
        return events

    def _get_team_for_player(self, match: Match, player_id: str) -> str:
        """Get the team for a player."""
        for team_name, players in match.teams.items():
            if player_id in players:
                return team_name
        return "spectator"
