#!/bin/bash
# Generate 10M synthetic events

set -e

cd "$(dirname "$0")/.."

echo "=== Generating 10M events ==="
docker compose run --rm synthetic-generator \
    python -m generator.main \
    --scale 10m \
    --rate 1000 \
    --seed 42 \
    --inject-dq-faults \
    --dq-fault-rate 0.01 \
    --output kafka

echo "✓ 10M events generated"
