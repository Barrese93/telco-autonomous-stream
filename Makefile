.PHONY: help setup start stop restart clean validate logs-kafka logs-flink logs-neo4j deploy-job status topics test

# Default target
help:
	@echo "Telco Autonomous Stream - Make Commands"
	@echo "========================================"
	@echo "setup         - Initialize environment (register schemas, populate Neo4j)"
	@echo "start         - Start all Docker containers"
	@echo "stop          - Stop all Docker containers"
	@echo "restart       - Restart all containers"
	@echo "clean         - Stop containers and clean all data"
	@echo "validate      - Run end-to-end validation"
	@echo "deploy-job    - Deploy PyFlink job to cluster"
	@echo "status        - Show status of all services"
	@echo "topics        - List Kafka topics"
	@echo "logs-kafka    - Tail Kafka logs"
	@echo "logs-flink    - Tail Flink JobManager logs"
	@echo "logs-neo4j    - Tail Neo4j logs"
	@echo "consume-alerts- Consume enriched alerts from Kafka"

# Start all services
start:
	@echo "Starting all services..."
	docker-compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@echo "Services started. Run 'make status' to check health."

# Stop all services
stop:
	@echo "Stopping all services..."
	docker-compose down

# Restart services
restart: stop start

# Initialize environment
setup: start
	@echo "Initializing environment..."
	bash scripts/setup.sh

# Run validation
validate:
	@echo "Running validation..."
	bash scripts/validate.sh

# Clean everything
clean:
	@echo "Cleaning all data and containers..."
	bash scripts/cleanup.sh

# Deploy Flink job
deploy-job:
	@echo "Deploying PyFlink job..."
	docker cp src/flink_jobs/network_monitor.py flink-jobmanager:/opt/flink/
	docker exec -it flink-jobmanager ./bin/flink run -py /opt/flink/network_monitor.py

# Show service status
status:
	@echo "Service Status:"
	@docker-compose ps

# List Kafka topics
topics:
	@echo "Kafka Topics:"
	@docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Tail logs
logs-kafka:
	docker logs -f kafka

logs-flink:
	docker logs -f flink-jobmanager

logs-neo4j:
	docker logs -f neo4j

# Consume alerts
consume-alerts:
	@echo "Consuming enriched alerts... (Ctrl+C to stop)"
	python src/consumer/alert_viewer.py

# Run tests
test:
	@echo "Running unit tests..."
	pytest tests/ -v
