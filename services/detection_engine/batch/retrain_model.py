"""
ML retrain / feedback sync job.

Runs as a standalone step in the Airflow DAG (after batch detection) and
can also be triggered manually:

    python -m detection_engine.batch.retrain_model

What it does:

  1. Syncs reviewer decisions from ``fact_case`` into ``ml_feedback``
     (CONFIRMED_ABNORMAL -> positive, FALSE_POSITIVE -> negative)
  2. Reports the size of the labelled pool and the current model
     configuration, so operators can see whether the Isolation Forest has
     enough material to train

The model itself is (re)fitted inside the batch detection job — this step
only keeps the labelled feedback table up to date, which is the part that
requires the review workflow to have run.
"""

from __future__ import annotations

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from gameguard_common.config import get_settings
from gameguard_common.logging import configure_logging, get_logger

from detection_engine.alerting.feedback_service import FeedbackService

logger = get_logger(__name__)


def main() -> None:
    configure_logging()
    settings = get_settings()

    logger.info("ml_retrain_starting")

    feedback = FeedbackService(settings.postgres)
    written, cases = feedback.sync()

    stats = feedback.stats()

    logger.info(
        "ml_retrain_complete",
        feedback_rows_written=written,
        cases_reviewed=len(cases),
        labelled_total=stats.get("total", 0),
        labelled_positive=stats.get("positive", 0),
        labelled_negative=stats.get("negative", 0),
        model_name=settings.ml.model_name,
        contamination=settings.ml.contamination,
        min_training_samples=settings.ml.min_training_samples,
    )

    print("── ML retrain / feedback sync ──")
    print(f"  Reviewed cases synced : {len(cases)}")
    print(f"  Feedback rows written : {written}")
    print(f"  Labelled pool total   : {stats.get('total', 0)}")
    print(f"    positive            : {stats.get('positive', 0)}")
    print(f"    negative            : {stats.get('negative', 0)}")
    print(f"  Model                 : {settings.ml.model_name}")
    print(f"  Min training samples  : {settings.ml.min_training_samples}")
    if stats.get("total", 0) < settings.ml.min_training_samples:
        print(
            "  ⚠️  Not enough labelled examples yet — the model will keep "
            "training on the raw population until reviewers close cases."
        )


if __name__ == "__main__":
    main()
