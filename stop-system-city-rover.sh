#!/bin/bash

set -e

COMPOSE_FILE="docker/docker-compose.city-rover.yml"

echo "=== Stopping CityRover System ==="

docker compose -f "$COMPOSE_FILE" down

echo ""
echo "=== CityRover System stopped ==="

# ============================================================
# Stop PostGIS (lives in real_deal/analytics)
# ============================================================

echo ""
echo "=== Stopping PostGIS (real_deal/analytics) ==="

cd ~/Projects/real_deal/analytics
docker compose down postgis-real-deal
cd ~/Projects/spatio_temporal_stream_processing

echo ""
echo "=== PostGIS stopped ==="
echo ""
echo "=== All CityRover services stopped ==="
