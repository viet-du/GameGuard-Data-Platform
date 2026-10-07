#!/bin/bash
# Generate 100M synthetic events

set -e

cd "$(dirname "$0")/.."

echo "=== Generating 100M events (this will take a while) ==="
docker compose run --rm synthetic-generator \
    python -m generator.main \
    --scale 100m \
    --rate 2000 \
    --seed 42 \
    --inject-dq-faults \
    --dq-fault-rate 0.01 \
    --output kafka

echo "✓ 100M events generated"
