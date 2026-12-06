"""
Feedback service — closes the review loop.

Reviewers close cases in the case-management UI with one of:

    CONFIRMED_ABNORMAL  -> label = "positive"
    FALSE_POSITIVE      -> label = "negative"

This service distils those decisions into the ``ml_feedback`` table so the
Isolation Forest can retrain on reviewed cases instead of only on the raw
population. The feature snapshot captured when the alert was raised is
carried over, which is what makes supervised feedback possible without
re-deriving features later.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


# Review status -> training label
LABEL_BY_STATUS = {
    "CONFIRMED_ABNORMAL": "positive",
    "FALSE_POSITIVE": "negative",
    "DISMISSED": "negative",
}


class FeedbackService:
    """
    Reads reviewer decisions and persists them as labelled examples.
    """

    def __init__(self, settings=None):
        self.settings = settings or get_settings().postgres

    # ── Extraction ───────────────────────────────────────────────────────────

    def _connect(self):
        import psycopg2

        return psycopg2.connect(
            host=self.settings.host,
            port=self.settings.port,
            dbname=self.settings.database,
            user=self.settings.user,
            password=self.settings.password,
        )

    def fetch_reviewed_cases(self, limit: int = 1000) -> list[dict[str, Any]]:
        """
        Fetch cases that a reviewer has closed with a decidable outcome.

        Returns:
            List of dicts with player_id, match_id, label, review_status,
            reviewer_id and feature_snapshot.
        """
        try:
            conn = self._connect()
        except Exception as e:
            logger.warning("feedback_connect_failed", error=str(e))
            return []

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT c.player_id,
                           c.match_id,
                           c.review_status,
                           c.reviewer_id,
                           a.details
                    FROM fact_case c
                    LEFT JOIN fact_alert a
                           ON a.case_id = c.case_id
                    WHERE c.review_status IN (%s, %s, %s)
                      AND c.reviewed_at IS NOT NULL
                    ORDER BY c.reviewed_at DESC
                    LIMIT %s
                    """,
                    (
                        "CONFIRMED_ABNORMAL",
                        "FALSE_POSITIVE",
                        "DISMISSED",
                        limit,
                    ),
                )
                rows = cur.fetchall()
        except Exception as e:
            logger.warning("feedback_query_failed", error=str(e))
            return []
        finally:
            try:
                conn.close()
            except Exception:
                pass

        results: list[dict[str, Any]] = []
        for player_id, match_id, review_status, reviewer_id, details in rows:
            label = LABEL_BY_STATUS.get(review_status)
            if not label:
                continue
            snapshot = {}
            if details:
                try:
                    parsed = details if isinstance(details, dict) else json.loads(details)
                    snapshot = parsed.get("feature_snapshot") or {}
                except (json.JSONDecodeError, TypeError, AttributeError):
                    snapshot = {}
            results.append(
                {
                    "player_id": player_id,
                    "match_id": match_id,
                    "label": label,
                    "review_status": review_status,
                    "reviewer_id": reviewer_id,
                    "feature_snapshot": snapshot,
                }
            )
        return results

    # ── Persistence ──────────────────────────────────────────────────────────

    def persist(self, cases: list[dict[str, Any]]) -> int:
        """
        Persist labelled examples into ``ml_feedback``.

        Uses a de-dup key of (player_id, match_id, review_status) so running
        the feedback sync repeatedly does not create duplicate rows.

        Args:
            cases: Cases as returned by ``fetch_reviewed_cases``.

        Returns:
            Number of rows written.
        """
        if not cases:
            return 0

        try:
            conn = self._connect()
        except Exception as e:
            logger.warning("feedback_persist_connect_failed", error=str(e))
            return 0

        written = 0
        try:
            with conn.cursor() as cur:
                for case in cases:
                    cur.execute(
                        """
                        INSERT INTO ml_feedback (
                            feedback_id, player_id, match_id, label,
                            review_status, reviewer_id, feature_snapshot, created_at
                        )
                        SELECT %s, %s, %s, %s, %s, %s, %s, %s
                        WHERE NOT EXISTS (
                            SELECT 1 FROM ml_feedback
                            WHERE player_id = %s
                              AND match_id IS NOT DISTINCT FROM %s
                              AND review_status = %s
                        )
                        """,
                        (
                            f"fb_{case['player_id']}_{case.get('match_id') or 'na'}"
                            f"_{case['review_status']}",
                            case["player_id"],
                            case.get("match_id"),
                            case["label"],
                            case["review_status"],
                            case.get("reviewer_id"),
                            json.dumps(case.get("feature_snapshot") or {}),
                            datetime.utcnow(),
                            case["player_id"],
                            case.get("match_id"),
                            case["review_status"],
                        ),
                    )
                    written += cur.rowcount
            conn.commit()
        except Exception as e:
            logger.warning("feedback_persist_failed", error=str(e))
            try:
                conn.rollback()
            except Exception:
                pass
            return 0
        finally:
            try:
                conn.close()
            except Exception:
                pass

        logger.info("feedback_persisted", rows=written)
        return written

    # ── Combined ─────────────────────────────────────────────────────────────

    def sync(self, limit: int = 1000) -> tuple[int, list[dict[str, Any]]]:
        """
        Fetch reviewed cases and persist them as labelled examples.

        Returns:
            Tuple of (rows_written, labelled_cases).
        """
        cases = self.fetch_reviewed_cases(limit=limit)
        written = self.persist(cases)
        logger.info(
            "feedback_sync_complete",
            fetched=len(cases),
            written=written,
            positives=sum(1 for c in cases if c["label"] == "positive"),
            negatives=sum(1 for c in cases if c["label"] == "negative"),
        )
        return written, cases

    def load_training_examples(self, limit: int = 1000) -> list[dict[str, Any]]:
        """
        Load labelled examples from ``ml_feedback`` for model training.

        Returns:
            List of dicts with player_id, match_id, label and feature_snapshot.
        """
        try:
            conn = self._connect()
        except Exception as e:
            logger.warning("feedback_load_failed", error=str(e))
            return []

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT player_id, match_id, label, feature_snapshot
                    FROM ml_feedback
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
        except Exception as e:
            logger.warning("feedback_load_query_failed", error=str(e))
            return []
        finally:
            try:
                conn.close()
            except Exception:
                pass

        examples: list[dict[str, Any]] = []
        for player_id, match_id, label, snapshot in rows:
            if isinstance(snapshot, str):
                try:
                    snapshot = json.loads(snapshot)
                except json.JSONDecodeError:
                    snapshot = {}
            examples.append(
                {
                    "player_id": player_id,
                    "match_id": match_id,
                    "label": label,
                    "feature_snapshot": snapshot or {},
                }
            )
        return examples

    def stats(self) -> dict[str, int]:
        """Return simple counts of the labelled feedback pool."""
        try:
            conn = self._connect()
        except Exception as e:
            logger.warning("feedback_stats_failed", error=str(e))
            return {"total": 0, "positive": 0, "negative": 0}

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT label, COUNT(*)
                    FROM ml_feedback
                    GROUP BY label
                    """
                )
                rows = cur.fetchall()
        except Exception as e:
            logger.warning("feedback_stats_query_failed", error=str(e))
            return {"total": 0, "positive": 0, "negative": 0}
        finally:
            try:
                conn.close()
            except Exception:
                pass

        counts = {"positive": 0, "negative": 0}
        for label, count in rows:
            counts[label] = count
        counts["total"] = counts["positive"] + counts["negative"]
        return counts
