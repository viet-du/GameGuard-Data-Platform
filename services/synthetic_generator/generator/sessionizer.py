"""
Sessionizer — generates player sessions with realistic timing patterns.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any


@dataclass
class Session:
    """A player gaming session."""
    session_id: str
    player_id: str
    started_at: datetime
    ended_at: datetime
    duration_minutes: int
    events_generated: int
    match_ids: list[str]
    platform: str
    region: str


class Sessionizer:
    """
    Generates realistic player sessions.
    
    Sessions have:
    - Realistic duration distributions (bimodal: short and long sessions)
    - Inter-session gaps following power-law-like patterns
    - Multiple matches per session
    """

    def __init__(self, seed: int = 42):
        self.rng = random.Random(seed)
        self._session_counter = 0

    def generate_session(
        self,
        player_id: str,
        archetype_config: dict[str, Any],
        base_time: datetime,
    ) -> Session:
        """
        Generate a single session for a player.
        
        Args:
            player_id: Player identifier
            archetype_config: Player archetype config
            base_time: When the session starts
        
        Returns:
            A Session object
        """
        self._session_counter += 1
        session_id = f"ses_{self._session_counter:08d}"

        # Session duration: bimodal (short casual vs long competitive)
        if self.rng.random() < 0.3:
            # Short session: 5-30 minutes
            duration_minutes = self.rng.randint(5, 30)
        else:
            # Long session: 30-120 minutes
            duration_minutes = self.rng.randint(30, 120)

        # Number of matches per session
        matches_per_session = self.rng.randint(1, max(1, int(archetype_config.get("mean_sessions_per_day", 2))))

        # Generate match timing
        match_ids = [f"mat_{self._session_counter:08d}_{i}" for i in range(matches_per_session)]

        ended_at = base_time + timedelta(minutes=duration_minutes)

        # Platform and region
        platform = self.rng.choice(["PC", "PC", "PC", "console", "mobile"])
        region = self.rng.choice(["NA", "EU", "SEA", "LATAM", "OCE"])

        return Session(
            session_id=session_id,
            player_id=player_id,
            started_at=base_time,
            ended_at=ended_at,
            duration_minutes=duration_minutes,
            events_generated=0,
            match_ids=match_ids,
            platform=platform,
            region=region,
        )

    def generate_session_start_event(self, session: Session) -> dict[str, Any]:
        """Generate the session_start event for a session."""
        return {
            "event_id": f"evt_ses_start_{session.session_id}",
            "event_type": "session",
            "event_subtype": "session_start",
            "player_id": session.player_id,
            "match_id": session.match_ids[0] if session.match_ids else "N/A",
            "platform": session.platform,
            "region": session.region,
            "session_id": session.session_id,
        }

    def generate_session_end_event(self, session: Session) -> dict[str, Any]:
        """Generate the session_end event for a session."""
        return {
            "event_id": f"evt_ses_end_{session.session_id}",
            "event_type": "session",
            "event_subtype": "session_end",
            "player_id": session.player_id,
            "match_id": session.match_ids[-1] if session.match_ids else "N/A",
            "platform": session.platform,
            "region": session.region,
            "session_id": session.session_id,
            "duration_minutes": session.duration_minutes,
        }

    def generate_login_event(self, session: Session) -> dict[str, Any]:
        """Generate a login event."""
        return {
            "event_id": f"evt_login_{session.session_id}",
            "event_type": "session",
            "event_subtype": "login",
            "player_id": session.player_id,
            "match_id": session.match_ids[0] if session.match_ids else "N/A",
            "platform": session.platform,
            "region": session.region,
            "session_id": session.session_id,
        }

    def generate_logout_event(self, session: Session) -> dict[str, Any]:
        """Generate a logout event."""
        return {
            "event_id": f"evt_logout_{session.session_id}",
            "event_type": "session",
            "event_subtype": "logout",
            "player_id": session.player_id,
            "match_id": session.match_ids[-1] if session.match_ids else "N/A",
            "platform": session.platform,
            "region": session.region,
            "session_id": session.session_id,
        }
