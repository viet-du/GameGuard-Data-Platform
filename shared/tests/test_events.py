"""
Tests for event parsing and schema validation.
"""

import pytest
from datetime import datetime

from gameguard_common.events import (
    GameEventV2,
    GameEventV1,
    EventParser,
    parse_event,
    CombatPayload,
    SessionPayload,
)


class TestGameEventV2:
    """Tests for the GameEventV2 model."""

    def test_valid_event_parses(self):
        """A fully valid v2 event parses without errors."""
        event = GameEventV2(
            event_id="evt_abc123",
            event_type="combat",
            schema_version=2,
            player_id="P001",
            match_id="M1001",
            event_time="2026-10-07T08:00:01Z",
            ingestion_time="2026-10-07T08:00:03Z",
            game_version="1.4.2",
            server_id="SEA-17",
            payload={"weapon": "rifle", "damage": 32},
        )
        assert event.event_id == "evt_abc123"
        assert event.event_type == "combat"
        assert event.schema_version == 2

    def test_event_id_pattern_validation(self):
        """event_id must match the evt_<id> pattern."""
        with pytest.raises(Exception):  # pydantic ValidationError
            GameEventV2(
                event_id="invalid-id",
                event_type="combat",
                schema_version=2,
                player_id="P001",
                match_id="M1001",
                event_time=datetime.utcnow(),
                ingestion_time=datetime.utcnow(),
                game_version="1.4.2",
                server_id="SEA-17",
                payload={},
            )

    def test_game_version_pattern(self):
        """game_version must match semver pattern."""
        event = GameEventV2(
            event_id="evt_001",
            event_type="session",
            schema_version=2,
            player_id="P001",
            match_id="M1001",
            event_time=datetime.utcnow(),
            ingestion_time=datetime.utcnow(),
            game_version="1.4.2",
            server_id="SEA-17",
            payload={},
        )
        assert event.game_version == "1.4.2"

    def test_payload_extra_fields_allowed(self):
        """Payload can contain any extra fields."""
        event = GameEventV2(
            event_id="evt_002",
            event_type="combat",
            schema_version=2,
            player_id="P002",
            match_id="M1002",
            event_time=datetime.utcnow(),
            ingestion_time=datetime.utcnow(),
            game_version="1.4.2",
            server_id="NA-1",
            payload={"weapon": "sniper", "custom_field": "any_value"},
        )
        assert event.payload["custom_field"] == "any_value"

    def test_get_partition_key_combat(self):
        """Combat events use match_id as partition key."""
        event = GameEventV2(
            event_id="evt_003",
            event_type="combat",
            schema_version=2,
            player_id="P003",
            match_id="M1003",
            event_time=datetime.utcnow(),
            ingestion_time=datetime.utcnow(),
            game_version="1.4.2",
            server_id="EU-5",
            payload={},
        )
        assert event.get_partition_key() == "M1003"

    def test_get_partition_key_non_combat(self):
        """Non-combat events use player_id as partition key."""
        event = GameEventV2(
            event_id="evt_004",
            event_type="session",
            schema_version=2,
            player_id="P004",
            match_id="M1004",
            event_time=datetime.utcnow(),
            ingestion_time=datetime.utcnow(),
            game_version="1.4.2",
            server_id="EU-5",
            payload={},
        )
        assert event.get_partition_key() == "P004"

    def test_to_kafka_record(self):
        """Event serializes correctly for Kafka."""
        event = GameEventV2(
            event_id="evt_005",
            event_type="combat",
            schema_version=2,
            player_id="P005",
            match_id="M1005",
            event_time=datetime(2026, 10, 7, 8, 0, 1),
            ingestion_time=datetime(2026, 10, 7, 8, 0, 3),
            game_version="1.4.2",
            server_id="SEA-17",
            payload={"weapon": "shotgun"},
        )
        record = event.to_kafka_record()
        assert record["event_id"] == "evt_005"
        assert record["event_type"] == "combat"
        assert record["schema_version"] == 2
        assert record["payload"]["weapon"] == "shotgun"


class TestGameEventV1:
    """Tests for v1 to v2 conversion."""

    def test_v1_to_v2_conversion(self):
        """V1 events convert cleanly to v2."""
        v1_event = GameEventV1(
            event_id="evt_old001",
            event_type="session",
            player_id="P001",
            match_id="M001",
            timestamp=datetime(2026, 10, 7, 8, 0, 0),
            game_version="1.3.0",
            server_id="SEA-1",
            data={"session_id": "S001"},
        )
        v2_event = v1_event.to_v2()
        assert v2_event.schema_version == 1
        assert v2_event.player_id == "P001"
        assert v2_event.payload == {"session_id": "S001"}


class TestEventParser:
    """Tests for the EventParser class."""

    def test_parse_v2_event(self):
        """Parser correctly handles v2 events."""
        parser = EventParser()
        raw = {
            "event_id": "evt_100",
            "event_type": "combat",
            "schema_version": 2,
            "player_id": "P100",
            "match_id": "M100",
            "event_time": "2026-10-07T08:00:01Z",
            "ingestion_time": "2026-10-07T08:00:03Z",
            "game_version": "1.4.2",
            "server_id": "SEA-17",
            "payload": {"weapon": "rifle", "damage": 50},
        }
        event = parser.parse(raw)
        assert isinstance(event, GameEventV2)
        assert event.event_id == "evt_100"

    def test_parse_v1_event(self):
        """Parser routes v1 events correctly."""
        parser = EventParser()
        raw = {
            "event_id": "evt_legacy",
            "event_type": "match",
            "player_id": "P200",
            "match_id": "M200",
            "timestamp": "2026-10-07T08:00:00Z",
            "game_version": "1.3.0",
            "server_id": "NA-1",
            "data": {"mode": "tdm"},
        }
        event = parser.parse(raw)
        assert isinstance(event, GameEventV2)
        assert event.schema_version == 1
        assert event.game_version == "1.3.0"


class TestCombatPayload:
    """Tests for CombatPayload validation."""

    def test_valid_combat_payload(self):
        """Valid combat payload parses correctly."""
        payload = CombatPayload(
            weapon="rifle",
            distance=120.5,
            damage=32.0,
            headshot=True,
            outcome="hit",
        )
        assert payload.weapon == "rifle"
        assert payload.headshot is True
