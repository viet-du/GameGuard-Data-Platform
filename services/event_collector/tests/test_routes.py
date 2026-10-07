"""
Tests for API routes.
"""

import pytest
from datetime import datetime
from unittest.mock import patch, MagicMock

from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture
def client():
    """Create a test client for the FastAPI app."""
    return TestClient(app)


@pytest.fixture
def valid_event():
    """A minimal valid event payload."""
    return {
        "event_id": "evt_test001",
        "event_type": "combat",
        "schema_version": 2,
        "player_id": "P001",
        "match_id": "M001",
        "event_time": datetime.utcnow().isoformat(),
        "game_version": "1.4.2",
        "server_id": "SEA-1",
        "payload": {"weapon": "rifle", "damage": 32},
    }


class TestHealthEndpoints:
    """Tests for health check endpoints."""

    def test_health_returns_200(self, client):
        """GET /health returns healthy status."""
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "healthy"


class TestEventSubmission:
    """Tests for event submission endpoint."""

    @patch("app.api.routes.get_producer")
    @patch("app.api.routes.KafkaClient")
    def test_valid_event_accepted(self, mock_kafka_cls, mock_producer, client, valid_event):
        """A valid event returns 202 Accepted."""
        mock_kafka_cls.return_value.send_event = MagicMock()

        response = client.post("/api/v1/events", json=valid_event)

        assert response.status_code == 202
        data = response.json()
        assert data["status"] == "accepted"
        assert data["event_id"] == "evt_test001"

    def test_invalid_event_id_rejected(self, client, valid_event):
        """Event with invalid event_id is rejected at the API level."""
        valid_event["event_id"] = "bad-id"
        response = client.post("/api/v1/events", json=valid_event)
        assert response.status_code == 422  # Validation error

    def test_missing_required_field_rejected(self, client, valid_event):
        """Event missing a required field is rejected."""
        del valid_event["player_id"]
        response = client.post("/api/v1/events", json=valid_event)
        assert response.status_code == 422

    def test_future_event_time_rejected(self, client, valid_event):
        """Event with event_time more than 1 hour in future is rejected."""
        from datetime import timedelta
        valid_event["event_time"] = (datetime.utcnow() + timedelta(hours=2)).isoformat()
        response = client.post("/api/v1/events", json=valid_event)
        assert response.status_code == 422

    @patch("app.api.routes.get_producer")
    @patch("app.api.routes.KafkaClient")
    def test_batch_events_accepted(self, mock_kafka_cls, mock_producer, client, valid_event):
        """Batch endpoint accepts a list of valid events."""
        mock_kafka_cls.return_value.send_event = MagicMock()

        batch = {"events": [valid_event, {**valid_event, "event_id": "evt_test002"}]}
        response = client.post("/api/v1/events/batch", json=batch)

        assert response.status_code == 202
        data = response.json()
        assert data["total"] == 2
        assert data["accepted"] == 2
        assert data["rejected"] == 0
