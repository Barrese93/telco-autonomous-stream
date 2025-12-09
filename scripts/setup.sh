#!/bin/bash
set -e

echo "========================================="
echo "Telco Autonomous Stream - Setup"
echo "========================================="

# Load environment variables
source .env

# Wait for all services to be healthy
echo ""
echo "[1/5] Waiting for services to be healthy..."
echo "This may take up to 2 minutes..."

check_service_health() {
    local service=$1
    local max_attempts=60
    local attempt=1

    while [ $attempt -le $max_attempts ]; do
        if docker inspect --format='{{.State.Health.Status}}' "$service" 2>/dev/null | grep -q "healthy"; then
            echo "✓ $service is healthy"
            return 0
        fi
        echo "  Waiting for $service... (attempt $attempt/$max_attempts)"
        sleep 5
        attempt=$((attempt + 1))
    done

    echo "✗ $service failed to become healthy"
    return 1
}

check_service_health "kafka"
check_service_health "schema-registry"
check_service_health "neo4j"
check_service_health "flink-jobmanager"

# Register Avro schema with Schema Registry
echo ""
echo "[2/5] Registering Avro schema with Schema Registry..."

SCHEMA_FILE="infrastructure/kafka/schemas/network-telemetry.avsc"
SCHEMA_CONTENT=$(cat "$SCHEMA_FILE" | jq -c '.')

curl -X POST http://localhost:8081/subjects/${NETWORK_TELEMETRY_TOPIC}-value/versions \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schema\": \"$(echo $SCHEMA_CONTENT | sed 's/"/\\"/g')\"}" \
    && echo "✓ Schema registered successfully" \
    || echo "✗ Schema registration failed (may already exist)"

# Verify schema registration
echo ""
echo "Verifying schema registration..."
curl -s http://localhost:8081/subjects/${NETWORK_TELEMETRY_TOPIC}-value/versions/latest | jq '.'

# Initialize Neo4j Digital Twin
echo ""
echo "[3/5] Initializing Neo4j Digital Twin..."

# Check if already initialized
ROUTER_COUNT=$(docker exec neo4j cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" \
    "MATCH (r:Router) RETURN count(r) as count" --format plain 2>/dev/null | tail -n 1 || echo "0")

if [ "$ROUTER_COUNT" -gt "0" ]; then
    echo "✓ Neo4j already initialized with $ROUTER_COUNT routers"
else
    echo "Executing init.cypher script..."
    docker exec -i neo4j cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" < infrastructure/neo4j/scripts/init.cypher
    echo "✓ Neo4j Digital Twin initialized successfully"
fi

# Create Kafka topics explicitly
echo ""
echo "[4/5] Creating Kafka topics..."

docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic ${NETWORK_TELEMETRY_TOPIC} \
    --partitions 1 --replication-factor 1 \
    && echo "✓ Topic ${NETWORK_TELEMETRY_TOPIC} created"

docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic ${ENRICHED_ALERTS_TOPIC} \
    --partitions 1 --replication-factor 1 \
    && echo "✓ Topic ${ENRICHED_ALERTS_TOPIC} created"

# Display summary
echo ""
echo "[5/5] Setup Summary"
echo "========================================="
echo "✓ All services healthy"
echo "✓ Avro schema registered"
echo "✓ Neo4j Digital Twin initialized"
echo "✓ Kafka topics created"
echo ""
echo "Next steps:"
echo "  1. Configure NiFi flow at http://localhost:8443/nifi"
echo "  2. Deploy Flink job: make deploy-job"
echo "  3. View alerts: make consume-alerts"
echo ""
echo "Or run: make validate"
echo "========================================="
