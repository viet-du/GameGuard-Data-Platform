#!/bin/bash
# Generate 1M synthetic events

set -e

cd "$(dirname "$0")/.."

echo "=== Generating 1M events ==="
docker compose run --rm synthetic-generator \
    python -m generator.main \
    --scale 1m \
    --rate 500 \
    --seed 42 \
    --inject-dq-faults \
    --dq-fault-rate 0.01 \
    --output kafka

echo "✓ 1M events generated"
