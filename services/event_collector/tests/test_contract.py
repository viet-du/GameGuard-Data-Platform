"""
Tests for event contract validation.
"""

import pytest
from datetime import datetime

from gameguard_common.events import (
    GameEventV2,
    GameEventV1,
    EventParser,
    parse_event,
)


class TestGameEventV2:
    """Tests for GameEventV2 model."""

    def test_minimal_valid_event(self):
        """A minimal valid v2 event parses correctly."""
        event = GameEventV2(
            event_id="evt_test001",
            event_type="combat",
            schema_version=2,
            player_id="P001",
            match_id="M001",
            event_time=datetime.utcnow(),
            ingestion_time=datetime.utcnow(),
            game_version="1.4.0",
            server_id="SEA-1",
            payload={"weapon": "rifle"},
        )
        assert event.event_id == "evt_test001"
        assert event.event_type == "combat"

    def test_invalid_event_id_rejected(self):
        """event_id not matching pattern is rejected."""
        with pytest.raises(Exception):
            GameEventV2(
                event_id="bad-id",
                event_type="combat",
                schema_version=2,
                player_id="P001",
                match_id="M001",
                event_time=datetime.utcnow(),
                ingestion_time=datetime.utcnow(),
                game_version="1.4.0",
                server_id="SEA-1",
                payload={},
            )

    def test_all_event_types_accepted(self):
        """All documented event types are valid."""
        for event_type in ["session", "match", "combat", "movement", "economy", "system", "report"]:
            event = GameEventV2(
                event_id=f"evt_{event_type}",
                event_type=event_type,
                schema_version=2,
                player_id="P001",
                match_id="M001",
                event_time=datetime.utcnow(),
                ingestion_time=datetime.utcnow(),
                game_version="1.4.0",
                server_id="SEA-1",
                payload={},
            )
            assert event.event_type == event_type


class TestEventParser:
    """Tests for EventParser schema routing."""

    def test_v2_event_parsed_directly(self):
        """V2 events are parsed directly without conversion."""
        parser = EventParser()
        raw = {
            "event_id": "evt_v2test",
            "event_type": "session",
            "schema_version": 2,
            "player_id": "P002",
            "match_id": "M002",
            "event_time": "2026-10-07T08:00:00Z",
            "ingestion_time": "2026-10-07T08:00:02Z",
            "game_version": "1.4.2",
            "server_id": "NA-1",
            "payload": {"session_id": "S001"},
        }
        event = parser.parse(raw)
        assert event.schema_version == 2
        assert event.player_id == "P002"

    def test_v1_event_converted(self):
        """V1 events are converted to v2 format."""
        parser = EventParser()
        raw = {
            "event_id": "evt_v1test",
            "event_type": "combat",
            "player_id": "P003",
            "match_id": "M003",
            "timestamp": "2026-10-07T08:00:00Z",
            "game_version": "1.3.0",
            "server_id": "EU-1",
            "data": {"weapon": "pistol"},
        }
        event = parser.parse(raw)
        assert event.schema_version == 1
        assert event.game_version == "1.3.0"
        assert event.payload == {"weapon": "pistol"}
