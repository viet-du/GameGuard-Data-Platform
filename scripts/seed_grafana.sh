#!/bin/bash
# Seed Grafana with initial dashboards and datasources

set -e

GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
GRAFANA_USER="${GRAFANA_USER:-admin}"
GRAFANA_PASSWORD="${GRAFANA_PASSWORD:-admin123}"

echo "=== Seeding Grafana ==="

# Wait for Grafana to be ready
echo "Waiting for Grafana..."
for i in {1..30}; do
    if curl -s -u "$GRAFANA_USER:$GRAFANA_PASSWORD" "$GRAFANA_URL/api/health" | grep -q "ok"; then
        echo "✓ Grafana is ready"
        break
    fi
    echo "  Waiting... ($i/30)"
    sleep 2
done

# Create API key for datasources
echo ""
echo "Creating Grafana API key..."
API_KEY=$(curl -s -X POST \
    -u "$GRAFANA_USER:$GRAFANA_PASSWORD" \
    -H "Content-Type: application/json" \
    "$GRAFANA_URL/api/auth/keys" \
    -d '{"name":"gameguard-api","role":"Admin"}' \
    | grep -o '"key":"[^"]*"' | cut -d'"' -f4)

if [ -z "$API_KEY" ]; then
    echo "WARNING: Could not create API key. Skipping datasource provisioning."
    echo "Please create datasources manually in Grafana UI."
    exit 0
fi

echo "✓ API key created"

# Provision Prometheus datasource
echo ""
echo "Creating Prometheus datasource..."
curl -s -X POST \
    -H "Authorization: Bearer $API_KEY" \
    -H "Content-Type: application/json" \
    "$GRAFANA_URL/api/datasources" \
    -d '{
        "name": "Prometheus",
        "type": "prometheus",
        "url": "http://prometheus:9090",
        "access": "proxy",
        "isDefault": true
    }' || echo "Datasource may already exist"

# Provision ClickHouse datasource (if plugin installed)
echo ""
echo "Creating ClickHouse datasource..."
curl -s -X POST \
    -H "Authorization: Bearer $API_KEY" \
    -H "Content-Type: application/json" \
    "$GRAFANA_URL/api/datasources" \
    -d '{
        "name": "ClickHouse",
        "type": "grafana-clickhouse-datasource",
        "url": "http://clickhouse:8123",
        "access": "proxy",
        "jsonData": {
            "port": 8123,
            "database": "gameguard_olap",
            "username": "gameguard",
            "password": "gameguard123"
        }
    }' || echo "ClickHouse datasource skipped (plugin not installed)"

echo ""
echo "=== Grafana seeding complete ==="
echo "Login to Grafana at $GRAFANA_URL"
echo "User: $GRAFANA_USER"
echo "Password: $GRAFANA_PASSWORD"
echo ""
echo "Available dashboards:"
echo "  - GameGuard Pipeline Health"
echo ""
