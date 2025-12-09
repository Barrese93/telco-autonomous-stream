#!/bin/bash

echo "========================================="
echo "Telco Autonomous Stream - Validation"
echo "========================================="

ERRORS=0

# Load environment variables
source .env

# Check 1: All containers running
echo ""
echo "[1/6] Checking Docker containers..."
REQUIRED_CONTAINERS=("kafka" "schema-registry" "neo4j" "nifi" "flink-jobmanager" "flink-taskmanager")

for container in "${REQUIRED_CONTAINERS[@]}"; do
    if docker ps --format '{{.Names}}' | grep -q "^${container}$"; then
        echo "✓ $container is running"
    else
        echo "✗ $container is NOT running"
        ERRORS=$((ERRORS + 1))
    fi
done

# Check 2: Kafka topics exist
echo ""
echo "[2/6] Checking Kafka topics..."
TOPICS=$(docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null)

if echo "$TOPICS" | grep -q "${NETWORK_TELEMETRY_TOPIC}"; then
    echo "✓ Topic ${NETWORK_TELEMETRY_TOPIC} exists"
else
    echo "✗ Topic ${NETWORK_TELEMETRY_TOPIC} missing"
    ERRORS=$((ERRORS + 1))
fi

if echo "$TOPICS" | grep -q "${ENRICHED_ALERTS_TOPIC}"; then
    echo "✓ Topic ${ENRICHED_ALERTS_TOPIC} exists"
else
    echo "✗ Topic ${ENRICHED_ALERTS_TOPIC} missing"
    ERRORS=$((ERRORS + 1))
fi

# Check 3: Schema Registry has schemas
echo ""
echo "[3/6] Checking Schema Registry..."
SCHEMA_RESPONSE=$(curl -s http://localhost:8081/subjects/${NETWORK_TELEMETRY_TOPIC}-value/versions/latest)

if echo "$SCHEMA_RESPONSE" | jq -e '.id' > /dev/null 2>&1; then
    SCHEMA_ID=$(echo "$SCHEMA_RESPONSE" | jq -r '.id')
    echo "✓ Schema registered with ID: $SCHEMA_ID"
else
    echo "✗ Schema not registered"
    ERRORS=$((ERRORS + 1))
fi

# Check 4: Neo4j graph populated
echo ""
echo "[4/6] Checking Neo4j Digital Twin..."
ROUTER_COUNT=$(docker exec neo4j cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" \
    "MATCH (r:Router) RETURN count(r) as count" --format plain 2>/dev/null | tail -n 1)

if [ "$ROUTER_COUNT" -eq "50" ]; then
    echo "✓ Neo4j has expected 50 routers"
else
    echo "⚠ Neo4j has $ROUTER_COUNT routers (expected 50)"
    if [ "$ROUTER_COUNT" -eq "0" ]; then
        ERRORS=$((ERRORS + 1))
    fi
fi

SERVICE_COUNT=$(docker exec neo4j cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" \
    "MATCH (s:Service) RETURN count(s) as count" --format plain 2>/dev/null | tail -n 1)

if [ "$SERVICE_COUNT" -eq "2" ]; then
    echo "✓ Neo4j has expected 2 services"
else
    echo "⚠ Neo4j has $SERVICE_COUNT services (expected 2)"
fi

# Check 5: Flink cluster accessible
echo ""
echo "[5/6] Checking Flink cluster..."
FLINK_RESPONSE=$(curl -s http://localhost:8082/overview)

if echo "$FLINK_RESPONSE" | jq -e '.taskmanagers' > /dev/null 2>&1; then
    TASKMANAGERS=$(echo "$FLINK_RESPONSE" | jq -r '.taskmanagers')
    echo "✓ Flink cluster accessible with $TASKMANAGERS taskmanager(s)"
else
    echo "✗ Flink cluster not accessible"
    ERRORS=$((ERRORS + 1))
fi

# Check 6: NiFi accessible
echo ""
echo "[6/6] Checking NiFi..."
if curl -k -s -o /dev/null -w "%{http_code}" https://localhost:8443/nifi | grep -q "200\|302"; then
    echo "✓ NiFi UI accessible"
else
    echo "✗ NiFi UI not accessible"
    ERRORS=$((ERRORS + 1))
fi

# Summary
echo ""
echo "========================================="
if [ $ERRORS -eq 0 ]; then
    echo "✓ All validation checks passed!"
    echo "========================================="
    exit 0
else
    echo "✗ Validation failed with $ERRORS error(s)"
    echo "========================================="
    exit 1
fi
