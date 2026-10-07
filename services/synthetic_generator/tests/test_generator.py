"""
Tests for the synthetic generator.
"""

import pytest
from datetime import datetime

from generator.archetypes import PlayerArchetype, ARCHETYPES
from generator.sessionizer import Sessionizer
from generator.matchmaker import MatchMaker
from generator.event_emitter import EventEmitter
from generator.fault_injector import FaultInjector
from generator.ground_truth import GroundTruthTracker


class TestPlayerArchetype:
    """Tests for player archetype generation."""

    def test_archetypes_defined(self):
        """All archetypes are defined."""
        assert set(ARCHETYPES.keys()) == {"normal", "high_skill", "casual", "dormant", "anomalous"}

    def test_normal_archetype_stats(self):
        """Normal archetype generates reasonable stats."""
        arch = PlayerArchetype("normal", seed=42)
        stats = arch.get_match_stats()
        assert stats["kills"] >= 0
        assert 0 < stats["accuracy"] < 1
        assert 0 <= stats["headshot_rate"] <= 1

    def test_high_skill_higher_accuracy(self):
        """High-skill archetype has higher accuracy than normal."""
        normal = PlayerArchetype("normal", seed=42)
        high_skill = PlayerArchetype("high_skill", seed=42)

        normal_acc = normal.draw_accuracy()
        hs_acc = high_skill.draw_accuracy()
        assert hs_acc > normal_acc

    def test_anomalous_archetype_extreme_stats(self):
        """Anomalous archetype generates extreme stats."""
        arch = PlayerArchetype("anomalous", seed=42)
        stats = arch.get_match_stats()
        # Anomalous players have suspiciously high kills
        assert stats["kills"] >= 15
        assert stats["accuracy"] >= 0.6
        assert stats["headshot_rate"] >= 0.5

    def test_reproducibility(self):
        """Same seed produces same results."""
        arch1 = PlayerArchetype("normal", seed=123)
        arch2 = PlayerArchetype("normal", seed=123)
        assert arch1.draw_kills() == arch2.draw_kills()
        assert arch1.draw_accuracy() == arch2.draw_accuracy()


class TestSessionizer:
    """Tests for session generation."""

    def test_session_created(self):
        """Sessionizer creates valid sessions."""
        sessionizer = Sessionizer(seed=42)
        session = sessionizer.generate_session(
            player_id="P001",
            archetype_config={"mean_sessions_per_day": 2.0},
            base_time=datetime.utcnow(),
        )
        assert session.session_id.startswith("ses_")
        assert session.player_id == "P001"
        assert session.duration_minutes > 0
        assert len(session.match_ids) >= 1


class TestMatchMaker:
    """Tests for match generation."""

    def test_match_created(self):
        """MatchMaker creates valid matches."""
        maker = MatchMaker(seed=42)
        match = maker.generate_match(
            player_ids=[f"P{i}" for i in range(10)],
            base_time=datetime.utcnow(),
            game_version="1.4.2",
        )
        assert match.match_id.startswith("mat_")
        assert len(match.player_ids) == 10
        assert len(match.teams) == 2

    def test_player_joined_events(self):
        """Player joined events are generated for all players."""
        maker = MatchMaker(seed=42)
        match = maker.generate_match(
            player_ids=[f"P{i}" for i in range(4)],
            base_time=datetime.utcnow(),
            game_version="1.4.2",
        )
        events = maker.generate_player_joined_events(match)
        assert len(events) == 4


class TestEventEmitter:
    """Tests for event generation."""

    def test_combat_events_generated(self):
        """Combat events are generated with realistic properties."""
        maker = MatchMaker(seed=42)
        emitter = EventEmitter(seed=42)

        match = maker.generate_match(
            player_ids=["P001", "P002"],
            base_time=datetime.utcnow(),
            game_version="1.4.2",
        )
        arch = PlayerArchetype("normal", seed=42)
        stats = arch.get_match_stats()

        events = emitter.emit_combat_events(
            match, "P001", arch, stats, datetime.utcnow()
        )
        assert len(events) > 0
        for event in events:
            assert event["event_type"] == "combat"
            assert "event_id" in event
            assert "player_id" in event

    def test_movement_events_generated(self):
        """Movement events are generated."""
        maker = MatchMaker(seed=42)
        emitter = EventEmitter(seed=42)

        match = maker.generate_match(
            player_ids=["P001"],
            base_time=datetime.utcnow(),
            game_version="1.4.2",
        )

        events = emitter.emit_movement_events(match, "P001", datetime.utcnow(), count=10)
        assert len(events) == 10
        assert all(e["event_type"] == "movement" for e in events)


class TestFaultInjector:
    """Tests for DQ fault injection."""

    def test_no_fault_when_rate_zero(self):
        """No faults injected when rate is 0."""
        injector = FaultInjector(seed=42, fault_rate=0.0)
        event = {"event_id": "evt_001", "player_id": "P001", "match_id": "M001"}
        result = injector.inject(event)
        assert result == event

    def test_null_field_injection(self):
        """Null field fault can be injected."""
        injector = FaultInjector(seed=42, fault_rate=1.0)
        event = {"event_id": "evt_001", "player_id": "P001", "match_id": "M001"}
        # Force null field by patching the method
        injector.rng = __import__("random").Random(42)
        result = injector._inject_null_field(event)
        assert any(v is None for v in result.values())

    def test_duplicate_id_injection(self):
        """Duplicate event_id can be injected after tracking."""
        injector = FaultInjector(seed=42, fault_rate=1.0)
        injector.track_event_id("evt_original")
        event = {"event_id": "evt_001", "player_id": "P001"}
        result = injector._inject_duplicate_id(event)
        assert result["event_id"] == "evt_original"


class TestGroundTruthTracker:
    """Tests for ground truth tracking."""

    def test_label_added(self):
        """Labels can be added and retrieved."""
        tracker = GroundTruthTracker(seed=42)
        tracker.add_label("P001", "M001", is_anomalous=True, anomaly_type="aimbot")

        label = tracker.get_player_label("P001", "M001")
        assert label is not None
        assert label.is_anomalous is True
        assert label.anomaly_type == "aimbot"

    def test_count(self):
        """Count returns correct statistics."""
        tracker = GroundTruthTracker(seed=42)
        tracker.add_label("P001", is_anomalous=False)
        tracker.add_label("P002", is_anomalous=True)
        tracker.add_label("P003", is_anomalous=True)

        counts = tracker.count()
        assert counts["total"] == 3
        assert counts["normal"] == 1
        assert counts["anomalous"] == 2

    def test_to_records(self):
        """Labels can be exported as records."""
        tracker = GroundTruthTracker(seed=42)
        tracker.add_label("P001", is_anomalous=True)
        records = tracker.to_records()
        assert len(records) == 1
        assert records[0]["player_id"] == "P001"
        assert records[0]["is_anomalous"] is True
