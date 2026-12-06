"""
Alert service — the bridge between detection and the review workflow.

When a player crosses the alert threshold the service:

  1. Records the alert in the ``fact_alert`` table (Postgres gold warehouse)
  2. Creates an investigation case via the case-management REST API
  3. Publishes the alert on a Kafka topic so downstream systems can consume it
  4. Emits a structured log line

The service is deliberately *soft-action* oriented: it never bans or locks a
player. Auto-action flags are recorded so a future policy engine can act on
them once governance is in place.

All failures are non-fatal — an alerting problem must never abort a
detection run.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from typing import Any, Optional

from gameguard_common.config import AlertSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


# Severity ordering — higher rank = more urgent
RISK_LEVEL_RANK = {
    "NORMAL": 0,
    "REVIEW": 1,
    "HIGH_RISK": 2,
}


class AlertService:
    """
    Emits, records and distributes detection alerts.

    Args:
        settings: Alert configuration. Defaults to ``get_settings().alert``.
    """

    def __init__(self, settings: Optional[AlertSettings] = None):
        self.settings = settings or get_settings().alert

    # ── Decision ─────────────────────────────────────────────────────────────

    def should_alert(self, risk_result: Any) -> bool:
        """
        Decide whether a risk result warrants an alert.

        Args:
            risk_result: A ``RiskScoreResult`` (or any object exposing
                ``risk_level`` and ``risk_score``).

        Returns:
            True if the risk level is at or above the configured threshold.
        """
        if not self.settings.enabled:
            return False

        risk_level = getattr(risk_result, "risk_level", "NORMAL")
        threshold = self.settings.alert_min_risk_level.upper()

        current = RISK_LEVEL_RANK.get(str(risk_level).upper(), 0)
        minimum = RISK_LEVEL_RANK.get(threshold, 1)
        return current >= minimum

    # ── Case creation ────────────────────────────────────────────────────────

    def _create_case(self, risk_result: Any, ml_signal: Optional[Any]) -> Optional[str]:
        """
        Create an investigation case via the case-management API.

        Returns:
            The new ``case_id``, or None if creation failed.
        """
        if not self.settings.auto_create_case:
            return None

        payload = {
            "player_id": risk_result.player_id,
            "match_id": risk_result.match_id,
            "risk_score": float(risk_result.risk_score),
            "risk_level": risk_result.risk_level,
            "detector_version": risk_result.detector_version,
            "feature_version": risk_result.feature_version,
            "top_signals": list(getattr(risk_result, "top_signals", []) or []),
            "historical_context": {
                "is_new_case": getattr(risk_result, "is_new_case", True),
                "ml_signal": ml_signal.to_dict() if ml_signal is not None else None,
            },
            "related_reports": [],
        }

        url = f"{self.settings.case_api_url.rstrip('/')}/api/v1/cases"
        body = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        try:
            with urllib.request.urlopen(
                request, timeout=self.settings.case_api_timeout_sec
            ) as response:
                created = json.loads(response.read().decode("utf-8"))
                case_id = created.get("case_id")
                logger.info(
                    "alert_case_created",
                    case_id=case_id,
                    player_id=risk_result.player_id,
                    risk_level=risk_result.risk_level,
                )
                return case_id
        except urllib.error.HTTPError as e:
            logger.warning(
                "alert_case_create_http_error",
                status=e.code,
                url=url,
                error=str(e),
            )
        except Exception as e:
            logger.warning(
                "alert_case_create_failed",
                url=url,
                error=str(e),
            )
        return None

    # ── Persistence ──────────────────────────────────────────────────────────

    def _persist_alert(
        self,
        risk_result: Any,
        case_id: Optional[str],
        ml_signal: Optional[Any],
        feature_snapshot: Optional[dict[str, Any]],
    ) -> Optional[str]:
        """
        Write the alert row into ``fact_alert``.

        Returns:
            The ``alert_id``, or None if the write failed.
        """
        settings = get_settings()
        alert_id = f"alert_{uuid.uuid4().hex[:12]}"

        ml_dict = ml_signal.to_dict() if ml_signal is not None else None
        details = {
            "statistical_signals": list(
                getattr(risk_result, "statistical_signals", []) or []
            ),
            "rule_signals": list(getattr(risk_result, "rule_signals", []) or []),
            "behavioral_score": getattr(risk_result, "behavioral_score", 0.0),
            "persistence_score": getattr(risk_result, "persistence_score", 0.0),
            "contextual_score": getattr(risk_result, "contextual_score", 0.0),
            "ml_signal": ml_dict,
            "feature_snapshot": feature_snapshot or {},
        }

        try:
            import psycopg2

            conn = psycopg2.connect(
                host=settings.postgres.host,
                port=settings.postgres.port,
                dbname=settings.postgres.database,
                user=settings.postgres.user,
                password=settings.postgres.password,
            )
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT INTO fact_alert (
                        alert_id, case_id, player_id, match_id,
                        alert_type, severity, risk_score,
                        model_name, model_version, anomaly_score,
                        is_auto_actioned, action_taken,
                        created_at, details
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING alert_id
                    """,
                    (
                        alert_id,
                        case_id,
                        risk_result.player_id,
                        risk_result.match_id,
                        "cheating_suspect",
                        risk_result.risk_level,
                        float(risk_result.risk_score),
                        ml_signal.model_name if ml_signal else None,
                        ml_signal.model_version if ml_signal else None,
                        float(ml_signal.anomaly_score) if ml_signal else None,
                        False,
                        "case_created" if case_id else "alert_only",
                        datetime.utcnow(),
                        json.dumps(details, default=str),
                    ),
                )
                conn.commit()
                cur.close()
            finally:
                conn.close()

            logger.info(
                "alert_persisted",
                alert_id=alert_id,
                case_id=case_id,
                player_id=risk_result.player_id,
                severity=risk_result.risk_level,
            )
            return alert_id
        except Exception as e:
            logger.warning("alert_persist_failed", error=str(e))
            return None

    # ── Kafka publication ────────────────────────────────────────────────────

    def _publish(self, alert: dict[str, Any]) -> None:
        """Publish the alert on the configured Kafka topic."""
        if not self.settings.kafka_enabled:
            return

        try:
            from gameguard_common.kafka import KafkaClient

            kafka = KafkaClient()
            kafka.send_event(
                topic=self.settings.alert_topic,
                event=alert,
                key=alert.get("player_id"),
            )
            logger.info(
                "alert_published",
                topic=self.settings.alert_topic,
                alert_id=alert.get("alert_id"),
            )
        except Exception as e:
            logger.warning(
                "alert_publish_failed",
                topic=self.settings.alert_topic,
                error=str(e),
            )

    # ── Public API ───────────────────────────────────────────────────────────

    def emit(
        self,
        risk_result: Any,
        ml_signal: Optional[Any] = None,
        feature_snapshot: Optional[dict[str, Any]] = None,
    ) -> Optional[dict[str, Any]]:
        """
        Emit an alert for a risk result, if it crosses the threshold.

        Args:
            risk_result: The ``RiskScoreResult`` to alert on.
            ml_signal: Optional ML detection signal that contributed to the
                score. When present it is recorded on the alert row.
            feature_snapshot: Optional snapshot of the player's features at
                detection time. Stored in the alert details so the model can
                later retrain on reviewer-confirmed cases.

        Returns:
            The alert payload as written, or None if no alert was emitted.
        """
        if not self.should_alert(risk_result):
            return None

        case_id = self._create_case(risk_result, ml_signal)
        alert_id = self._persist_alert(risk_result, case_id, ml_signal, feature_snapshot)

        ml_dict = ml_signal.to_dict() if ml_signal is not None else None
        alert = {
            "alert_id": alert_id or f"alert_{uuid.uuid4().hex[:12]}",
            "case_id": case_id,
            "player_id": risk_result.player_id,
            "match_id": risk_result.match_id,
            "alert_type": "cheating_suspect",
            "severity": risk_result.risk_level,
            "risk_score": round(float(risk_result.risk_score), 4),
            "model_name": ml_signal.model_name if ml_signal else None,
            "anomaly_score": round(float(ml_signal.anomaly_score), 4) if ml_signal else None,
            "action_taken": "case_created" if case_id else "alert_only",
            "detected_at": datetime.utcnow().isoformat(),
            "top_signals": list(getattr(risk_result, "top_signals", []) or [])[:5],
            "ml_signal": ml_dict,
        }

        self._publish(alert)

        logger.info(
            "alert_emitted",
            alert_id=alert["alert_id"],
            case_id=case_id,
            player_id=risk_result.player_id,
            match_id=risk_result.match_id,
            severity=risk_result.risk_level,
            risk_score=round(float(risk_result.risk_score), 4),
            model_name=alert["model_name"],
            anomaly_score=alert["anomaly_score"],
        )

        return alert
