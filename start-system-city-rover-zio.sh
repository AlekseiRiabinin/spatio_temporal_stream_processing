#!/bin/bash

# ============================================================
# Starts the CityRover ZIO infrastructure (no pipeline jobs):
#   - Kafka (kafka-1) + topic creation
#   - Kafka Connect + the custom spatial/physio plugins
#   - MinIO + bucket initialization (minio-setup)
#   - Cassandra + graph-engine (one-shot, then exits)
#   - Prometheus (toggle with ENABLE_PROMETHEUS)
#   - Grafana (toggle with ENABLE_GRAFANA)
#
# Does NOT start the data producers or the ZIO pipeline jobs:
#   - rover-simulator, feature-transform-zio, feature-writer-zio
#     are started by start-pipeline-athletes-zio.sh.
#
# Called by start-pipeline-athletes-zio.sh (step 1).
# ============================================================

set -e

COMPOSE_FILE="docker/docker-compose.city-rover.yml"
NETWORK="city-rover-net"
# Toggle observability (Prometheus + Grafana). Default: on.
# Run with `ENABLE_PROMETHEUS=false ./start-pipeline-athletes-zio.sh` to skip them.
ENABLE_PROMETHEUS="${ENABLE_PROMETHEUS:-true}"
ENABLE_GRAFANA="${ENABLE_GRAFANA:-false}"

echo "=== Starting CityRover System (ZIO pipeline) ==="
echo "Compose file: $COMPOSE_FILE"
echo "Docker network: $NETWORK"
echo ""

# ============================================================
# Helper: wait for container readiness
# ============================================================

wait_for_container() {
    local container="$1"
    local command="$2"
    local description="$3"
    local retries="${4:-30}"
    local sleep_seconds="${5:-2}"

    echo ""
    echo "Waiting for $description..."

    for i in $(seq 1 "$retries"); do
        if docker exec "$container" sh -c "$command" >/dev/null 2>&1; then
            echo "$description is ready."
            return 0
        fi

        echo "$description not ready yet... retrying ($i/$retries)"
        sleep "$sleep_seconds"
    done

    echo ""
    echo "ERROR: $description did not become ready."
    echo ""
    echo "--- Last 100 log lines from $container ---"
    docker logs --tail 100 "$container" || true
    echo ""
    exit 1
}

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
# Helper: ensure external Docker network exists
# ============================================================

ensure_network() {
    echo "Checking Docker network: $NETWORK"

    if docker network inspect "$NETWORK" >/dev/null 2>&1; then
        echo "Docker network already exists: $NETWORK"
    else
        echo "Creating Docker network: $NETWORK"
        docker network create "$NETWORK"
        echo "Docker network created."
    fi
}

# ============================================================
# Helper: verify container is attached to city-rover-net
# ============================================================

verify_network() {
    local container="$1"

    if ! docker inspect "$container" \
        --format '{{json .NetworkSettings.Networks}}' \
        | grep -q "\"$NETWORK\""; then

        echo ""
        echo "ERROR: Container '$container' is not attached to '$NETWORK'."
        echo ""
        docker inspect "$container" \
            --format '{{range $name, $network := .NetworkSettings.Networks}}{{$name}}{{"\n"}}{{end}}' \
            || true
        echo ""
        exit 1
    fi
}

# ============================================================
# Helper: build a custom Kafka Connect plugin JAR and copy it
# into connect-plugins/<name>/
#
# Args:
#   $1 = plugin name (e.g. "spatial-json-protobuf")
#   $2 = expected JAR filename
# ============================================================

build_and_copy_plugin() {
    local plugin_name="$1"
    local jar_name="$2"

    local plugin_dir="$PROJECT_ROOT/custom-plugins/$plugin_name"
    local jar_src="$plugin_dir/target/scala-3.3.8/$jar_name"
    local dest_dir="$PROJECT_ROOT/connect-plugins/$plugin_name"
    local jar_dest="$dest_dir/$jar_name"

    echo ""
    echo "Checking plugin: $plugin_name"

    if [ ! -f "$jar_src" ]; then
        echo "Plugin JAR not found:"
        echo "  $jar_src"
        echo ""
        echo "Building plugin..."

        (
            cd "$plugin_dir" || exit 1
            sbt clean assembly
        )

        if [ $? -ne 0 ]; then
            echo "ERROR: Failed to build plugin $plugin_name."
            exit 1
        fi
    fi

    mkdir -p "$dest_dir"

    if [ -f "$jar_dest" ]; then
        echo "Plugin JAR already exists:"
        echo "  $jar_dest"
        echo "Skipping copy."
    else
        echo "Copying plugin JAR..."
        echo "  From: $jar_src"
        echo "  To:   $jar_dest"
        cp "$jar_src" "$jar_dest"
        if [ $? -ne 0 ]; then
            echo "ERROR: Failed to copy plugin JAR $plugin_name."
            exit 1
        fi
        echo "Plugin JAR copied successfully."
    fi
}

# ============================================================
# 0. Check Docker
# ============================================================

echo "0. Checking Docker..."

if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker is not running."
    exit 1
fi

echo "Docker is running."

# ============================================================
# 0.1 Ensure CityRover Docker network
# ============================================================

echo ""
ensure_network

# ============================================================
# 0.2 Validate Compose configuration
# ============================================================

echo ""
echo "Validating Docker Compose configuration..."

docker compose \
    -f "$COMPOSE_FILE" \
    config >/dev/null

echo "Compose configuration is valid."

# ============================================================
# 1. Start Kafka
# ============================================================

echo ""
echo "1. Starting Kafka..."

docker compose \
    -f "$COMPOSE_FILE" \
    up -d kafka-1

verify_network "kafka-1"

wait_for_container \
    "kafka-1" \
    "/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --list" \
    "Kafka" \
    30 \
    2

# ============================================================
# 2. Create Kafka topics
# ============================================================

echo ""
echo "2. Creating Kafka topics..."

docker exec kafka-1 bash -c '
    topics=(
        "rover-telemetry-raw:4"
        "rover-telemetry-protobuf:4"
        "rover-analytics:4"
        "athlete-physio-raw-athlete_telemetry:4"
        "physio-telemetry-protobuf:4"
        "athlete-telemetry-enriched:4"
    )

    for topic in "${topics[@]}"; do
        IFS=":" read -r name partitions <<< "$topic"

        if /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server kafka-1:19092 \
            --describe \
            --topic "$name" >/dev/null 2>&1; then

            echo "Topic exists: $name"

        else

            echo "Creating topic: $name"

            /opt/kafka/bin/kafka-topics.sh \
                --create \
                --topic "$name" \
                --partitions "$partitions" \
                --replication-factor 1 \
                --bootstrap-server kafka-1:19092

        fi
    done
'

echo "Kafka topics initialized."

# ============================================================
# 3. Start Kafka Connect
# ============================================================

echo ""
echo "3. Starting Kafka Connect..."

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$SCRIPT_DIR"

# Build/copy the two custom plugins
build_and_copy_plugin "spatial-json-protobuf" "spatial-json-protobuf-connect-assembly-0.1.0.jar"
build_and_copy_plugin "physio-json-protobuf"  "physio-json-protobuf-connect-assembly-0.1.0.jar"

docker compose \
    -f "$COMPOSE_FILE" \
    up -d kafka-connect

verify_network "kafka-connect"

wait_for_http \
    "http://localhost:8083/connectors" \
    "Kafka Connect" \
    60 \
    2

# ------------------------------------------------------------
# Verify connector plugin discovery
# ------------------------------------------------------------

echo ""
echo "Checking Kafka Connect plugin discovery..."

for CONNECTOR_CLASS in \
    "cityrover.connect.SpatialJsonToProtobufConnector" \
    "cityrover.connect.PhysioJsonToProtobufConnector"; do

    if curl -fsS "http://localhost:8083/connector-plugins" \
        | jq -e --arg class "$CONNECTOR_CLASS" \
        '.[] | select(.class == $class)' >/dev/null; then

        echo "  $CONNECTOR_CLASS: detected"

    else
        echo "ERROR: Connector plugin not detected: $CONNECTOR_CLASS"
        echo ""
        echo "Available connector plugins:"
        curl -fsS "http://localhost:8083/connector-plugins" | jq
        exit 1
    fi
done

# (The JDBC Source Connector is provided by the kafka-connect-jdbc plugin
#  in connect-plugins/kafka-connect-jdbc/ — verified separately by
#  start-pipeline-athletes-zio.sh step 2a.)

# ============================================================
# 4. Start MinIO
# ============================================================

echo ""
echo "4. Starting MinIO..."

docker compose \
    -f "$COMPOSE_FILE" \
    up -d minio

verify_network "minio"

echo ""
echo "Initializing MinIO..."

docker compose \
    -f "$COMPOSE_FILE" \
    up minio-setup

echo "MinIO initialized."

# ============================================================
# 5. Start Cassandra
# ============================================================

echo ""
echo "5. Starting Cassandra..."

docker compose \
    -f "$COMPOSE_FILE" \
    up -d cassandra

verify_network "cassandra"

echo "Waiting for Cassandra to become ready..."
wait_for_container \
    "cassandra" \
    "cqlsh cassandra 9042 -e 'DESCRIBE KEYSPACES'" \
    "Cassandra" \
    20 \
    10

echo "Cassandra is ready."

# ============================================================
# 6. Start graph-engine
# ============================================================

echo ""
echo "6. Starting graph-engine..."

docker compose \
    -f "$COMPOSE_FILE" \
    up -d graph-engine

verify_network "cityrover-graph-engine"

echo "Waiting for graph-engine to complete..."
GRAPH_ENGINE_EXIT=$(docker wait cityrover-graph-engine 2>/dev/null || echo "1")

if [ "$GRAPH_ENGINE_EXIT" = "0" ]; then
    echo "graph-engine completed."
else
    echo "ERROR: graph-engine exited with code $GRAPH_ENGINE_EXIT."
    docker logs --tail 100 cityrover-graph-engine || true
    exit 1
fi

# ============================================================
# 7. Start Prometheus
# ============================================================

if [ "$ENABLE_PROMETHEUS" = "true" ]; then

    echo ""
    echo "7. Starting Prometheus..."

    docker compose \
        -f "$COMPOSE_FILE" \
        up -d prometheus

    verify_network "prometheus"

    wait_for_container \
        "prometheus" \
        "wget -qO- http://localhost:9090/-/ready" \
        "Prometheus" \
        20 \
        2

else

    echo ""
    echo "7. Skipping Prometheus (ENABLE_OBSERVABILITY=$ENABLE_PROMETHEUS)"

fi

# ============================================================
# 8. Start Grafana
# ============================================================

if [ "$ENABLE_GRAFANA" = "true" ]; then

    echo ""
    echo "8. Starting Grafana..."

    docker compose \
        -f "$COMPOSE_FILE" \
        up -d grafana

    verify_network "grafana"

    wait_for_container \
        "grafana" \
        "curl -sf http://localhost:3000/api/health" \
        "Grafana" \
        20 \
        2

else

    echo ""
    echo "8. Skipping Grafana (ENABLE_OBSERVABILITY=$ENABLE_GRAFANA)"

fi

# ============================================================
# Final network verification
# ============================================================

echo ""
echo "Checking CityRover Docker network..."

echo ""
echo "Containers attached to $NETWORK:"
docker network inspect "$NETWORK" \
    --format '{{range $id, $container := .Containers}}  - {{$container.Name}}{{"\n"}}{{end}}'

# ============================================================
# Final status
# ============================================================

echo ""
echo "============================================================"
echo "=== CityRover ZIO infrastructure is running =============="
echo "============================================================"
echo ""

echo "Services started by this script:"
echo "  - kafka-1"
echo "  - kafka-connect"
echo "  - minio"
echo "  - cassandra"
echo "  - graph-engine"
echo "  - prometheus"
echo "  - grafana"

echo ""
echo "(rover-simulator, feature-transform-zio, feature-writer-zio are"
echo " started by start-pipeline-athletes-zio.sh / run-feature-pipeline-zio.sh)"

echo ""
echo "Endpoints:"
echo "  Kafka:                          localhost:19092"
echo "  Kafka Connect:                  http://localhost:8083"
echo "  MinIO Console:                  http://localhost:9001"
echo "  MinIO S3 API:                   http://localhost:9002"
echo "  Cassandra CQL:                  localhost:9042"
echo "  Prometheus UI:                  http://localhost:9095"
echo "  Grafana UI:                     http://localhost:3000"

echo ""
echo "Docker network:"
echo "  $NETWORK"

echo ""
echo "CityRover ZIO infrastructure startup complete."
echo ""
