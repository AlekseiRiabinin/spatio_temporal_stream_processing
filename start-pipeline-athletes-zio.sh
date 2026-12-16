#!/bin/bash

set -e

COMPOSE_FILE="docker/docker-compose.city-rover.yml"
NETWORK="city-rover-net"
CONNECT_URL="http://localhost:8083"

# Existing connector: rover-simulator JSON -> Protobuf (spatial)
CITYROVER_CONNECTOR_NAME="json-to-protobuf-telemetry"
CITYROVER_CONNECTOR_CONFIG="json-to-protobuf-telemetry.json"

# New connector: Wrist PPG (Postgres) -> JSON (JDBC Source)
PHYSIO_CONNECTOR_NAME="athlete-physio-source"
PHYSIO_CONNECTOR_CONFIG="athlete-physio-source.json"

# New connector: Wrist PPG JSON -> Protobuf (sink, our plugin)
PHYSIO_PROTOBUF_CONNECTOR_NAME="physio-json-to-protobuf"
PHYSIO_PROTOBUF_CONNECTOR_CONFIG="physio-json-to-protobuf.json"

# Topics
PHYSIO_RAW_TOPIC="athlete-physio-raw-athlete_telemetry"
PHYSIO_PROTOBUF_TOPIC="physio-telemetry-protobuf"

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
# ============================================================

echo ""
echo "1. Starting infrastructure (start-system-city-rover-zio.sh)..."
./start-system-city-rover-zio.sh

# ============================================================
# 2. Verify plugin discovery and deploy connectors
# ============================================================

echo ""
echo "2. Verifying JDBC Source Connector and Physio plugin discovery..."

wait_for_http "$CONNECT_URL/connectors" "Kafka Connect REST API" 60 2

PLUGINS=$(curl -s "$CONNECT_URL/connector-plugins" | jq -r '.[].class')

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

echo ""
echo "2b. Deploying Kafka Connect connectors..."

deploy_connector "$CITYROVER_CONNECTOR_NAME" "$CITYROVER_CONNECTOR_CONFIG"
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
#      - rover-telemetry-protobuf    (Protobuf, spatial)
#      - physio-telemetry-protobuf   (Protobuf, physiological)
#    and perform the stream-stream join downstream.
# ============================================================

echo ""
echo "4. Starting ZIO pipeline (run-feature-pipeline-zio.sh)..."
./run-feature-pipeline-zio.sh

# ============================================================
# Verification: check that protobuf messages flow (spatial)
# ============================================================

echo ""
echo "Waiting 15s for the simulator to produce the first records..."
sleep 15

echo ""
echo "Checking that protobuf messages are flowing into Kafka..."

PROTO_COUNT=$(docker exec -i kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic rover-telemetry-protobuf \
    --partition 0 \
    --offset 0 \
    --max-messages 1 \
    --timeout-ms 5000 \
    2>/dev/null | wc -l || true)

if [ "$PROTO_COUNT" -gt 0 ]; then
    echo "Protobuf messages detected in rover-telemetry-protobuf (partition 0)."
else
    echo "WARNING: No protobuf messages detected yet."
    echo "  This can be normal if the simulator is still warming up."
    echo "  Check manually with:"
    echo "    docker exec -i kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \\"
    echo "      --bootstrap-server kafka-1:19092 \\"
    echo "      --topic rover-telemetry-protobuf --max-messages 1 --timeout-ms 10000"
fi

# ============================================================
# Verification: check that physiological JSON messages flow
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
# Verification: check that physiological PROTOBUF messages flow
# (Physio sink connector -> physio-telemetry-protobuf)
# ============================================================

echo ""
echo "Checking that physiological PROTOBUF messages are flowing into Kafka..."

PHYSIO_PROTO_COUNT=$(docker exec -i kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic "$PHYSIO_PROTOBUF_TOPIC" \
    --partition 0 \
    --offset 0 \
    --max-messages 1 \
    --timeout-ms 5000 \
    2>/dev/null | wc -l || true)

if [ "$PHYSIO_PROTO_COUNT" -gt 0 ]; then
    echo "Physiological protobuf messages detected in $PHYSIO_PROTOBUF_TOPIC (partition 0)."
else
    echo "WARNING: No physiological protobuf messages detected yet."
    echo "  The physio sink connector depends on $PHYSIO_RAW_TOPIC being populated."
    echo "  If the raw topic is empty, the sink has nothing to convert yet."
    echo "  Check the sink status:"
    echo "    curl -s $CONNECT_URL/connectors/$PHYSIO_PROTOBUF_CONNECTOR_NAME/status | jq"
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
echo "  Spatial (JSON->Proto) : $CITYROVER_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$CITYROVER_CONNECTOR_NAME/status"
echo "  Physio  (PG->JSON)    : $PHYSIO_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$PHYSIO_CONNECTOR_NAME/status"
echo "  Physio  (JSON->Proto) : $PHYSIO_PROTOBUF_CONNECTOR_NAME (RUNNING)"
echo "    status              : $CONNECT_URL/connectors/$PHYSIO_PROTOBUF_CONNECTOR_NAME/status"
echo ""
echo "Kafka topics:"
echo "  Spatial (JSON)      : rover-telemetry-raw"
echo "  Spatial (Protobuf)  : rover-telemetry-protobuf"
echo "  Physio  (JSON)      : $PHYSIO_RAW_TOPIC"
echo "  Physio  (Protobuf)  : $PHYSIO_PROTOBUF_TOPIC"
echo "  Enriched (Protobuf) : athlete-telemetry-enriched"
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
