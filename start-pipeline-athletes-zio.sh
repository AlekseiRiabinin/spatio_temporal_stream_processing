#!/bin/bash

# ============================================================
# End-to-end startup of the CityRover pipeline with athlete
# physiology — the top-level orchestrator:
#
#   0. PostGIS (real_deal/analytics)
#   1. Infrastructure  -> ./start-system-city-rover-zio.sh
#   2. Deploy the three Kafka Connect connectors:
#        - spatial-json-to-protobuf   (rover-simulator JSON -> protobuf)
#        - athlete-physio-source      (Postgres JDBC -> JSON)
#        - physio-json-to-protobuf    (physio JSON -> protobuf)
#   3. rover-simulator
#   4. feature-transform-zio + feature-writer-zio
#      -> ./run-feature-pipeline-zio.sh
#   5. Verify the spatial/physio protobuf topics and the session-ID keys
#
# Run from the repo root (spatio_temporal_stream_processing/).
# ============================================================

set -e

COMPOSE_FILE="docker/docker-compose.city-rover.yml"
NETWORK="city-rover-net"
CONNECT_URL="http://localhost:8083"

# Spatial connector: rover-simulator JSON -> Protobuf (NEW spatial-json-protobuf plugin).
# Replaces the old `json-to-protobuf-telemetry` (cityrover.connect.JsonToProtobufConnector).
# The new plugin maps the simulator's `rover-N` to one of the 19 Wrist PPG
# session IDs, so the spatial stream's athleteId matches the physio stream's.
SPATIAL_PROTOBUF_CONNECTOR_NAME="spatial-json-to-protobuf"
SPATIAL_PROTOBUF_CONNECTOR_CONFIG="spatial-json-to-protobuf.json"

# Wrist PPG JSON -> Protobuf (sink, our plugin)
PHYSIO_PROTOBUF_CONNECTOR_NAME="physio-json-to-protobuf"
PHYSIO_PROTOBUF_CONNECTOR_CONFIG="physio-json-to-protobuf.json"

# Wrist PPG (Postgres) -> JSON (JDBC Source)
PHYSIO_CONNECTOR_NAME="athlete-physio-source"
PHYSIO_CONNECTOR_CONFIG="athlete-physio-source.json"

# Topics
SPATIAL_RAW_TOPIC="rover-telemetry-raw"
SPATIAL_PROTOBUF_TOPIC="rover-telemetry-protobuf"
PHYSIO_RAW_TOPIC="athlete-physio-raw-athlete_telemetry"
PHYSIO_PROTOBUF_TOPIC="physio-telemetry-protobuf"
ENRICHED_TOPIC="athlete-telemetry-enriched"

echo "=== Starting CityRover ZIO pipeline with athlete physiology (full sequence) ==="
echo ""

# ============================================================
# Helper: wait for an HTTP endpoint to become ready
# ============================================================

wait_for_http() {
    local url="$1"
    local description="$2"
    local retries="${3:-60}"
    local sleep_seconds="${4:-2}"

    echo ""
    echo "Waiting for $description..."

    for i in $(seq 1 "$retries"); do
        if curl -sf "$url" >/dev/null 2>&1; then
            echo "$description is ready."
            return 0
        fi

        echo "$description not ready yet... retrying ($i/$retries)"
        sleep "$sleep_seconds"
    done

    echo "ERROR: $description did not become ready."
    return 1
}

# ============================================================
# Helper: deploy a Kafka Connect connector (idempotent)
# ============================================================

deploy_connector() {
    local name="$1"
    local config_file="$2"

    echo ""
    echo "Deploying Kafka Connect connector: $name..."

    if [ ! -f "$config_file" ]; then
        echo "ERROR: Connector config not found: $config_file"
        echo "  Run this script from the repo root (spatio_temporal_stream_processing/)."
        exit 1
    fi

    if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
        echo "Connector already exists: $name (skipping POST)"
    else
        local http_code
        http_code=$(curl -s -o /tmp/connector-create.json -w "%{http_code}" \
            -X POST "$CONNECT_URL/connectors" \
            -H 'Content-Type: application/json' \
            --data @"$config_file")

        if [ "$http_code" -ne 201 ]; then
            echo "ERROR: Failed to create connector $name (HTTP $http_code)."
            cat /tmp/connector-create.json | jq 2>/dev/null || cat /tmp/connector-create.json
            exit 1
        fi

        echo "Connector created (waiting for task to start)..."
    fi

    # Wait for RUNNING
    local max_retries=30
    local sleep_seconds=2
    local ready=false

    for i in $(seq 1 "$max_retries"); do
        local status_json
        status_json=$(curl -s "$CONNECT_URL/connectors/$name/status")

        local connector_state
        connector_state=$(echo "$status_json" | jq -r '.connector.state // "UNKNOWN"')
        local tasks_not_running
        tasks_not_running=$(echo "$status_json" | jq '[.tasks // [] | .[] | select(.state != "RUNNING")] | length')
        local task_count
        task_count=$(echo "$status_json" | jq '(.tasks // []) | length')

        echo "  connector=$connector_state, tasks=$task_count, not_running=$tasks_not_running (attempt $i/$max_retries)"

        if [ "$connector_state" = "RUNNING" ] && [ "$tasks_not_running" -eq 0 ] && [ "$task_count" -gt 0 ]; then
            ready=true
            break
        fi

        sleep "$sleep_seconds"
    done

    if [ "$ready" != "true" ]; then
        echo ""
        echo "ERROR: Connector $name did not reach RUNNING state."
        echo ""
        echo "Full connector status:"
        curl -s "$CONNECT_URL/connectors/$name/status" | jq
        echo ""
        echo "Task traces (if any):"
        curl -s "$CONNECT_URL/connectors/$name/status" \
            | jq -r '.tasks // [] | .[].trace // empty'
        echo ""
        echo "Kafka Connect logs (last 100 lines):"
        docker logs --tail 100 kafka-connect || true
        exit 1
    fi

    echo "Connector $name is RUNNING."
}

# ============================================================
# Helper: delete a connector if it exists (idempotent)
# ============================================================

delete_connector_if_exists() {
    local name="$1"

    if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
        echo ""
        echo "Deleting retired connector: $name..."
        curl -s -X DELETE "$CONNECT_URL/connectors/$name" >/dev/null || true
        echo "Retired connector $name deleted."
    else
        echo ""
        echo "Retired connector $name not present (nothing to delete)."
    fi
}

# ============================================================
# 0. Start PostGIS (dependency of graph-engine + athlete_telemetry)
# ============================================================

echo ""
echo "0. Starting PostGIS (real_deal/analytics)..."

cd ~/Projects/real_deal/analytics
docker compose up -d postgis-real-deal
cd ~/Projects/spatio_temporal_stream_processing

echo "PostGIS started."

# ============================================================
# 1. Start infrastructure + Kafka Connect + observability
#    start-system-city-rover-zio.sh already:
#      - builds/copies the CityRover connector JAR
#      - starts kafka-connect
#      - waits for the REST API
#      - verifies cityrover.connect.JsonToProtobufConnector
#
#    NOTE: it verifies the OLD spatial connector class
#    (cityrover.connect.JsonToProtobufConnector). The new spatial
#    plugin is verified in step 2 below.
# ============================================================

echo ""
echo "1. Starting infrastructure (start-system-city-rover-zio.sh)..."
./start-system-city-rover-zio.sh

# ============================================================
# 2. Verify plugin discovery and deploy connectors
# ============================================================

echo ""
echo "2. Verifying JDBC Source Connector, Physio, and Spatial plugin discovery..."

wait_for_http "$CONNECT_URL/connectors" "Kafka Connect REST API" 60 2

PLUGINS=$(curl -s "$CONNECT_URL/connector-plugins" | jq -r '.[].class')

# 2a. JDBC Source Connector (Postgres -> JSON)
if echo "$PLUGINS" | grep -q "io.confluent.connect.jdbc.JdbcSourceConnector"; then
    echo "  io.confluent.connect.jdbc.JdbcSourceConnector: found"
else
    echo "ERROR: JDBC Source Connector not found in Kafka Connect."
    echo "  Check that kafka-connect-jdbc-10.9.6.jar (and postgresql-42.7.x.jar)"
    echo "  are inside connect-plugins/kafka-connect-jdbc/ and that kafka-connect"
    echo "  was restarted."
    echo ""
    echo "  Available plugins:"
    echo "$PLUGINS" | sed 's/^/    /'
    exit 1
fi

# 2b. Physio JSON->Protobuf Sink Connector (our physio-json-protobuf plugin)
if echo "$PLUGINS" | grep -q "cityrover.connect.PhysioJsonToProtobufConnector"; then
    echo "  cityrover.connect.PhysioJsonToProtobufConnector: found"
else
    echo "ERROR: Physio JSON->Protobuf Sink Connector not found in Kafka Connect."
    echo "  Check that physio-json-protobuf-connect-assembly-0.1.0.jar is inside"
    echo "  connect-plugins/physio-json-protobuf/ and that kafka-connect was"
    echo "  restarted. (sbt assembly -> copy JAR -> restart kafka-connect.)"
    echo ""
    echo "  Available plugins:"
    echo "$PLUGINS" | sed 's/^/    /'
    exit 1
fi

# 2c. Spatial JSON->Protobuf Sink Connector (our spatial-json-protobuf plugin)
if echo "$PLUGINS" | grep -q "cityrover.connect.SpatialJsonToProtobufConnector"; then
    echo "  cityrover.connect.SpatialJsonToProtobufConnector: found"
else
    echo "ERROR: Spatial JSON->Protobuf Sink Connector not found in Kafka Connect."
    echo "  Check that spatial-json-protobuf-connect-assembly-0.1.0.jar is inside"
    echo "  connect-plugins/spatial-json-protobuf/ and that kafka-connect was"
    echo "  restarted. (sbt assembly -> copy JAR -> restart kafka-connect.)"
    echo ""
    echo "  Available plugins:"
    echo "$PLUGINS" | sed 's/^/    /'
    exit 1
fi

echo ""
echo "2d. Retiring legacy spatial connector (json-to-protobuf-telemetry)..."

delete_connector_if_exists "json-to-protobuf-telemetry"

# Time-base anchor (T0) and physio replay schedule
#   default:    new T0, replay_at is rewritten (clean run)
#   KEEP_T0=1:  reuse the saved T0 (recovery test)
T0_FILE=".alignment_t0"

if [ "${KEEP_T0:-0}" != "1" ] || [ ! -s "$T0_FILE" ]; then
    T0_MS=$(( $(date +%s%3N) + 180000 ))   # 3 minutes ahead

    echo "Scheduling physio replay (this updates 1.7M rows)..."
    docker exec -i postgis-real-deal \
        psql -U cre_user -d cre_db -v ON_ERROR_STOP=1 <<SQL
UPDATE public.athlete_telemetry
SET replay_at = date_trunc('milliseconds',
    to_timestamp($T0_MS / 1000.0) + time_sec * interval '1 second');
VACUUM ANALYZE public.athlete_telemetry;
SQL

    if [ "$(date +%s%3N)" -ge "$T0_MS" ]; then
        echo "ERROR: the update took over 3 minutes; increase the lead time."
        exit 1
    fi

    echo "$T0_MS" > "$T0_FILE"
fi

export ALIGNMENT_T0_MS="$(cat "$T0_FILE")"
echo "ALIGNMENT_T0_MS=$ALIGNMENT_T0_MS"

echo ""
echo "2e. Deploying Kafka Connect connectors..."

deploy_connector "$SPATIAL_PROTOBUF_CONNECTOR_NAME" "$SPATIAL_PROTOBUF_CONNECTOR_CONFIG"
deploy_connector "$PHYSIO_CONNECTOR_NAME" "$PHYSIO_CONNECTOR_CONFIG"
deploy_connector "$PHYSIO_PROTOBUF_CONNECTOR_NAME" "$PHYSIO_PROTOBUF_CONNECTOR_CONFIG"

# ============================================================
# 3. Start the rover simulator (spatial data generator)
# ============================================================

echo ""
echo "3. Starting rover-simulator..."
./run-rover-simulator.sh

# ============================================================
# 4. Start the ZIO pipeline (transform + writer)
#    feature-transform-zio will consume BOTH:
#      - rover-telemetry-protobuf    (Protobuf, spatial; key = session ID)
#      - physio-telemetry-protobuf   (Protobuf, physiological; key = session ID)
#    and perform the stream-stream join downstream.
# ============================================================

echo ""
echo "4. Starting ZIO pipeline (run-feature-pipeline-zio.sh)..."
./run-feature-pipeline-zio.sh

# ============================================================
# Verification: spatial protobuf messages flow, keyed by session ID
# ============================================================

echo ""
echo "Waiting 15s for the simulator to produce the first records..."
sleep 15

echo ""
echo "Checking that spatial protobuf messages are flowing into Kafka..."
echo "(and that the key is a session ID, e.g. s1_high_resistance_bike)"

SPATIAL_SAMPLE=$(docker exec -i kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic "$SPATIAL_PROTOBUF_TOPIC" \
    --property print.key=true \
    --max-messages 1 \
    --timeout-ms 5000 \
    2>/dev/null || true)

if [ -n "$SPATIAL_SAMPLE" ]; then
    SPATIAL_KEY=$(echo "$SPATIAL_SAMPLE" | awk -F'\t' '{print $1}')
    echo "Spatial protobuf message detected in $SPATIAL_PROTOBUF_TOPIC."
    echo "  key = $SPATIAL_KEY"
    if echo "$SPATIAL_KEY" | grep -qE '^s[0-9]+_(high_resistance_bike|low_resistance_bike|walk|run)$'; then
        echo "  key is a Wrist PPG session ID — matches the physio stream. ✅"
    else
        echo "  WARNING: key is NOT a session ID (expected s<N>_<activity>)."
        echo "  The spatial-json-protobuf plugin may not be mapping rover-N -> session ID."
        echo "  Check: curl -s $CONNECT_URL/connectors/$SPATIAL_PROTOBUF_CONNECTOR_NAME/status | jq"
    fi
else
    echo "WARNING: No spatial protobuf messages detected yet."
    echo "  This can be normal if the simulator is still warming up."
    echo "  Check manually with:"
    echo "    docker exec -i kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \\"
    echo "      --bootstrap-server kafka-1:19092 \\"
    echo "      --topic $SPATIAL_PROTOBUF_TOPIC \\"
    echo "      --property print.key=true --max-messages 1 --timeout-ms 10000"
fi

# ============================================================
# Verification: physiological JSON messages flow
# (JDBC Source Connector -> athlete-physio-raw-athlete_telemetry)
# ============================================================

echo ""
echo "Checking that physiological JSON messages are flowing into Kafka..."

PHYSIO_COUNT=$(docker exec -i kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic "$PHYSIO_RAW_TOPIC" \
    --partition 0 \
    --offset 0 \
    --max-messages 1 \
    --timeout-ms 5000 \
    2>/dev/null | wc -l || true)

if [ "$PHYSIO_COUNT" -gt 0 ]; then
    echo "Physiological JSON messages detected in $PHYSIO_RAW_TOPIC (partition 0)."
else
    echo "WARNING: No physiological JSON messages detected yet."
    echo "  If athlete_telemetry is already populated, the JDBC Source Connector"
    echo "  in incrementing mode only picks up rows inserted AFTER the connector"
    echo "  started. To confirm the connector sees the table, check its status:"
    echo "    curl -s $CONNECT_URL/connectors/$PHYSIO_CONNECTOR_NAME/status | jq '.tasks[0].trace'"
    echo "  If the trace is null, the connector is healthy but idle; insert a new"
    echo "  batch of rows to trigger the cursor, or restart the connector to"
    echo "  replay existing rows."
fi

# ============================================================
# Verification: physiological PROTOBUF messages flow, keyed by session ID
# (Physio sink connector -> physio-telemetry-protobuf)
# ============================================================

echo ""
echo "Checking that physiological PROTOBUF messages are flowing into Kafka..."
echo "(and that the key is a session ID, e.g. s1_high_resistance_bike)"

PHYSIO_PROTO_SAMPLE=$(docker exec -i kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic "$PHYSIO_PROTOBUF_TOPIC" \
    --property print.key=true \
    --max-messages 1 \
    --timeout-ms 5000 \
    2>/dev/null || true)

if [ -n "$PHYSIO_PROTO_SAMPLE" ]; then
    PHYSIO_PROTO_KEY=$(echo "$PHYSIO_PROTO_SAMPLE" | awk -F'\t' '{print $1}')
    echo "Physiological protobuf message detected in $PHYSIO_PROTOBUF_TOPIC."
    echo "  key = $PHYSIO_PROTO_KEY"
    if echo "$PHYSIO_PROTO_KEY" | grep -qE '^s[0-9]+_(high_resistance_bike|low_resistance_bike|walk|run)$'; then
        echo "  key is a Wrist PPG session ID. ✅"
    else
        echo "  WARNING: key is NOT a session ID (expected s<N>_<activity>)."
        echo "  Check the physio-json-protobuf task's keying (should be physio.athleteId)."
    fi
else
    echo "WARNING: No physiological protobuf messages detected yet."
    echo "  The physio sink connector depends on $PHYSIO_RAW_TOPIC being populated."
    echo "  If the raw topic is empty, the sink has nothing to convert yet."
    echo "  Check the sink status:"
    echo "    curl -s $CONNECT_URL/connectors/$PHYSIO_PROTOBUF_CONNECTOR_NAME/status | jq"
fi

# ============================================================
# Verification: the two streams share a key (join precondition)
# ============================================================

echo ""
echo "Checking that the spatial and physio streams share at least one key..."
echo "(the keyed stream-stream join requires a common athleteId)"

if [ -n "$SPATIAL_KEY" ] && [ -n "$PHYSIO_PROTO_KEY" ]; then
    echo "  spatial key = $SPATIAL_KEY"
    echo "  physio  key = $PHYSIO_PROTO_KEY"
    if [ "$SPATIAL_KEY" = "$PHYSIO_PROTO_KEY" ]; then
        echo "  ✅ Same key on both sides — the join can fire."
    else
        echo "  ℹ️  Different sample keys (expected — both are from the 19 session IDs)."
        echo "  The join fires per (athleteId, windowEnd); as long as both streams"
        echo "  use the 19 session IDs, the fibers for each session will see both sides."
    fi
else
    echo "  Skipped: one or both sample topics were empty."
fi

# ============================================================
# Final status
# ============================================================

echo ""
echo "============================================================"
echo "=== CityRover ZIO pipeline (with athletes) is running ====="
echo "============================================================"
echo ""
echo "Services:"
echo "  - PostGIS (real_deal/analytics)  : cre_db on localhost:5436"
echo "  - kafka-1                        : localhost:19092"
echo "  - kafka-connect                  : http://localhost:8083"
echo "  - minio                          : http://localhost:9001 (console)"
echo "  - cassandra                      : localhost:9042"
echo "  - prometheus                     : http://localhost:9095"
echo "  - grafana                        : http://localhost:3000"
echo "  - feature-transform-zio          : http://localhost:9084/metrics"
echo "  - feature-writer-zio             : http://localhost:9085/metrics"
echo ""
echo "Kafka Connect connectors:"
echo "  Spatial (JSON->Proto) : $SPATIAL_PROTOBUF_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$SPATIAL_PROTOBUF_CONNECTOR_NAME/status"
echo "  Physio  (PG->JSON)    : $PHYSIO_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$PHYSIO_CONNECTOR_NAME/status"
echo "  Physio  (JSON->Proto) : $PHYSIO_PROTOBUF_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$PHYSIO_PROTOBUF_CONNECTOR_NAME/status"
echo ""
echo "Kafka topics:"
echo "  Spatial (JSON)      : $SPATIAL_RAW_TOPIC"
echo "  Spatial (Protobuf)  : $SPATIAL_PROTOBUF_TOPIC   (key = session ID)"
echo "  Physio  (JSON)      : $PHYSIO_RAW_TOPIC"
echo "  Physio  (Protobuf)  : $PHYSIO_PROTOBUF_TOPIC    (key = session ID)"
echo "  Enriched (Protobuf) : $ENRICHED_TOPIC           (key = session ID)"
echo ""
echo "Verify the pipeline:"
echo "  Cassandra:"
echo "    docker exec cassandra cqlsh -e 'SELECT COUNT(*) FROM city_rover.rover_features;'"
echo ""
echo "  Writer metrics:"
echo "    curl -s http://localhost:9085/metrics | grep -E 'consumed_records_total|written_records_total|write_errors_total'"
echo ""
echo "  Transform metrics:"
echo "    curl -s http://localhost:9084/metrics | grep -E 'kafka_to_zio_ms|transform_ms'"
echo ""
