"""
Main entry point for the synthetic data generator.

CLI usage:
    python -m generator.main --scale 1m --rate 500 --seed 42
    python -m generator.main --scale 10m --rate 1000 --output kafka
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime

from generator.archetypes import PlayerArchetype, ARCHETYPES
from generator.sessionizer import Sessionizer
from generator.matchmaker import MatchMaker
from generator.event_emitter import EventEmitter
from generator.fault_injector import FaultInjector
from generator.ground_truth import GroundTruthTracker
from gameguard_common.kafka import KafkaClient
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)


# ── Scale mapping ──────────────────────────────────────────────────────────────

SCALE_TOTAL_EVENTS = {
    "1m": 1_000_000,
    "10m": 10_000_000,
    "100m": 100_000_000,
    "500m": 500_000_000,
}

PLAYER_COUNTS = {
    "1m": 1000,
    "10m": 5000,
    "100m": 20000,
    "500m": 50000,
}

ARCHETYPE_DISTRIBUTION = {
    "normal": 0.70,
    "high_skill": 0.10,
    "casual": 0.12,
    "dormant": 0.05,
    "anomalous": 0.03,  # 3% intentionally anomalous for evaluation
}


def generate_players(count: int, seed: int) -> list[dict[str, str]]:
    """Generate player IDs with archetype assignments."""
    import random
    rng = random.Random(seed)

    players = []
    for i in range(count):
        # Assign archetype based on distribution
        r = rng.random()
        cumulative = 0.0
        archetype = "normal"
        for arch_name, prob in ARCHETYPE_DISTRIBUTION.items():
            cumulative += prob
            if r < cumulative:
                archetype = arch_name
                break

        players.append({
            "player_id": f"P{i+1:06d}",
            "archetype": archetype,
        })
    return players


def generate_dataset(
    scale: str,
    rate: int,
    seed: int,
    output: str,
    inject_dq_faults: bool,
    dq_fault_rate: float,
    kafka_topic: str,
) -> dict[str, Any]:
    """
    Generate the complete synthetic dataset.
    
    Args:
        scale: Scale tier (1m, 10m, 100m)
        rate: Target emit rate (events/sec)
        seed: Random seed
        output: Output target (kafka, stdout)
        inject_dq_faults: Whether to inject DQ faults
        dq_fault_rate: Rate of DQ fault injection
        kafka_topic: Target Kafka topic
    
    Returns:
        Generation statistics
    """
    total_target = SCALE_TOTAL_EVENTS.get(scale, 1_000_000)
    player_count = PLAYER_COUNTS.get(scale, 1000)

    logger.info(
        "generation_started",
        scale=scale,
        total_events=total_target,
        player_count=player_count,
        rate=rate,
    )

    # Initialize components
    sessionizer = Sessionizer(seed=seed)
    matchmaker = MatchMaker(seed=seed)
    emitter = EventEmitter(seed=seed, inject_dq_faults=inject_dq_faults, dq_fault_rate=dq_fault_rate)
    fault_injector = FaultInjector(seed=seed, fault_rate=dq_fault_rate)
    ground_truth = GroundTruthTracker(seed=seed)

    # Generate players
    players = generate_players(player_count, seed)
    logger.info("players_generated", count=len(players))

    # Statistics
    stats = {
        "events_generated": 0,
        "players_generated": player_count,
        "matches_generated": 0,
        "sessions_generated": 0,
        "dq_faults_injected": 0,
        "start_time": time.time(),
    }

    # Kafka output
    kafka_client = KafkaClient() if output == "kafka" else None
    if kafka_client:
        try:
            producer = kafka_client.get_producer()
            logger.info("kafka_producer_ready")
        except Exception as e:
            logger.warning("kafka_not_available", error=str(e))
            kafka_client = None

    # Generate events
    events_this_second = 0
    seconds_elapsed = 0
    base_time = datetime.utcnow()
    event_idx = 0

    while stats["events_generated"] < total_target:
        # Pick a random player
        player_info = players[event_idx % len(players)]
        player_id = player_info["player_id"]
        archetype_name = player_info["archetype"]

        # Create session and match
        session = sessionizer.generate_session(
            player_id=player_id,
            archetype_config=ARCHETYPES[archetype_name].__dict__,
            base_time=base_time,
        )

        # Select match players
        match_players = [player_id]
        for _ in range(9):  # 10 players per match
            other = players[(event_idx + len(match_players)) % len(players)]
            if other["player_id"] != player_id:
                match_players.append(other["player_id"])

        match = matchmaker.generate_match(match_players, base_time, "1.4.2")

        # Track ground truth for anomalous players
        if archetype_name == "anomalous":
            ground_truth.add_label(
                player_id=player_id,
                match_id=match.match_id,
                is_anomalous=True,
                anomaly_type=ARCHETYPES[archetype_name].name,
                metadata={"archetype": archetype_name},
            )

        # Emit events
        archetype = PlayerArchetype(archetype_name, seed=seed + event_idx)
        match_stats = archetype.get_match_stats()

        # Session events
        for event in [
            sessionizer.generate_login_event(session),
            sessionizer.generate_session_start_event(session),
        ]:
            event = _finalize_event(event, base_time, "1.4.2", match.server_id)
            event = fault_injector.inject(event)
            _emit_event(event, kafka_client, kafka_topic)
            stats["events_generated"] += 1
            events_this_second += 1
            # A MISSING_FIELD fault may have removed event_id — that is exactly the
            # kind of defect the downstream pipeline has to survive.
            event_id = event.get("event_id")
            if event_id:
                fault_injector.track_event_id(event_id)

        # Match events
        for evt in [
            matchmaker.generate_match_start_event(match),
            *matchmaker.generate_player_joined_events(match),
        ]:
            event = _finalize_event(evt, base_time, "1.4.2", match.server_id)
            event = fault_injector.inject(event)
            _emit_event(event, kafka_client, kafka_topic)
            stats["events_generated"] += 1
            events_this_second += 1
            # A MISSING_FIELD fault may have removed event_id — that is exactly the
            # kind of defect the downstream pipeline has to survive.
            event_id = event.get("event_id")
            if event_id:
                fault_injector.track_event_id(event_id)

        # Combat events for the main player
        combat_events = emitter.emit_combat_events(
            match, player_id, archetype, match_stats, base_time
        )
        for event in combat_events:
            event = _finalize_event(event, base_time, "1.4.2", match.server_id)
            event = fault_injector.inject(event)
            _emit_event(event, kafka_client, kafka_topic)
            stats["events_generated"] += 1
            events_this_second += 1
            # A MISSING_FIELD fault may have removed event_id — that is exactly the
            # kind of defect the downstream pipeline has to survive.
            event_id = event.get("event_id")
            if event_id:
                fault_injector.track_event_id(event_id)

        # Movement events (subset)
        movement_events = emitter.emit_movement_events(match, player_id, base_time, count=50)
        for event in movement_events:
            event = _finalize_event(event, base_time, "1.4.2", match.server_id)
            event = fault_injector.inject(event)
            _emit_event(event, kafka_client, kafka_topic)
            stats["events_generated"] += 1
            events_this_second += 1
            # A MISSING_FIELD fault may have removed event_id — that is exactly the
            # kind of defect the downstream pipeline has to survive.
            event_id = event.get("event_id")
            if event_id:
                fault_injector.track_event_id(event_id)

        # End events
        for evt in [
            matchmaker.generate_match_end_event(match),
            sessionizer.generate_session_end_event(session),
            sessionizer.generate_logout_event(session),
        ]:
            event = _finalize_event(evt, base_time, "1.4.2", match.server_id)
            event = fault_injector.inject(event)
            _emit_event(event, kafka_client, kafka_topic)
            stats["events_generated"] += 1
            events_this_second += 1
            # A MISSING_FIELD fault may have removed event_id — that is exactly the
            # kind of defect the downstream pipeline has to survive.
            event_id = event.get("event_id")
            if event_id:
                fault_injector.track_event_id(event_id)

        stats["matches_generated"] += 1
        stats["sessions_generated"] += 1

        # Rate limiting
        if events_this_second >= rate:
            time.sleep(1)
            seconds_elapsed += 1
            events_this_second = 0

            if seconds_elapsed % 10 == 0:
                elapsed = time.time() - stats["start_time"]
                rate_actual = stats["events_generated"] / elapsed if elapsed > 0 else 0
                logger.info(
                    "generation_progress",
                    events=stats["events_generated"],
                    target=total_target,
                    pct=round(100 * stats["events_generated"] / total_target, 2),
                    rate_actual=round(rate_actual, 1),
                )

        event_idx += 1

        if stats["events_generated"] >= total_target:
            break

    stats["end_time"] = time.time()
    stats["duration_seconds"] = stats["end_time"] - stats["start_time"]
    stats["ground_truth_summary"] = ground_truth.count()
    stats["ground_truth"] = ground_truth.to_records()

    if kafka_client:
        kafka_client.close()

    logger.info("generation_complete", stats={k: v for k, v in stats.items() if k != "ground_truth"})
    return stats


def _finalize_event(
    event: dict[str, Any],
    timestamp: datetime,
    game_version: str,
    server_id: str,
) -> dict[str, Any]:
    """Add required fields to an event."""
    event.setdefault("event_id", f"evt_{hash(str(event)) % 10**12}")
    event.setdefault("schema_version", 2)
    event.setdefault("player_id", event.get("player_id", "UNKNOWN"))
    event.setdefault("match_id", event.get("match_id", "UNKNOWN"))
    event.setdefault("event_time", timestamp.isoformat())
    event.setdefault("ingestion_time", timestamp.isoformat())
    event.setdefault("game_version", game_version)
    event.setdefault("server_id", server_id)
    event.setdefault("event_type", event.get("event_type", "unknown"))
    return event


def _emit_event(
    event: dict[str, Any],
    kafka_client: KafkaClient | None,
    topic: str,
) -> None:
    """Emit a single event to the output target."""
    if kafka_client:
        kafka_client.send_event(topic, event, key=event.get("player_id"))


def main():
    """CLI entry point."""
    configure_logging()

    parser = argparse.ArgumentParser(description="GameGuard Synthetic Data Generator")
    parser.add_argument(
        "--scale", "-s",
        default="1m",
        choices=["1m", "10m", "100m", "500m"],
        help="Scale tier (number of events to generate)",
    )
    parser.add_argument(
        "--rate", "-r",
        type=int,
        default=500,
        help="Target emit rate (events/sec)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducibility",
    )
    parser.add_argument(
        "--output",
        default="kafka",
        choices=["kafka", "stdout"],
        help="Output target",
    )
    parser.add_argument(
        "--inject-dq-faults",
        action="store_true",
        help="Inject DQ faults into events",
    )
    parser.add_argument(
        "--dq-fault-rate",
        type=float,
        default=0.01,
        help="Rate of DQ fault injection (0.0 - 1.0)",
    )
    parser.add_argument(
        "--kafka-topic",
        default="game.events.raw",
        help="Kafka topic to publish to",
    )

    args = parser.parse_args()

    stats = generate_dataset(
        scale=args.scale,
        rate=args.rate,
        seed=args.seed,
        output=args.output,
        inject_dq_faults=args.inject_dq_faults,
        dq_fault_rate=args.dq_fault_rate,
        kafka_topic=args.kafka_topic,
    )

    print(f"\n✓ Generation complete:")
    print(f"  Events: {stats['events_generated']:,}")
    print(f"  Matches: {stats['matches_generated']:,}")
    print(f"  Sessions: {stats['sessions_generated']:,}")
    print(f"  Duration: {stats['duration_seconds']:.1f}s")
    print(f"  Avg rate: {stats['events_generated'] / stats['duration_seconds']:.1f} events/sec")
    print(f"  Ground truth: {stats['ground_truth_summary']}")

    sys.exit(0)


if __name__ == "__main__":
    main()
