# Telco Autonomous Stream

[![Architecture](https://img.shields.io/badge/Architecture-Streaming-blue)](#architecture)
[![Schema](https://img.shields.io/badge/Serialization-Avro-green)](#avro-schema)

An enterprise-grade **Autonomous Network** architecture demonstrating real-time telemetry processing, anomaly detection, and business impact correlation using **PyFlink**, **Kafka (Kraft)**, **Apache NiFi**, and **Neo4j**.

This project simulates a telecommunications environment where network events are processed with sub-second latency to detect issues before they impact customers—a critical capability for modern telco operators.

## 🏗️ Architecture Overview

```mermaid
graph LR
    A[NiFi<br/>Data Generator] -->|Avro| B[Kafka<br/>network-telemetry]
    B --> C[PyFlink<br/>Stream Processor]
    C -->|Query| D[Neo4j<br/>Digital Twin]
    D -->|Enrich| C
    C -->|Avro| E[Kafka<br/>enriched-alerts]
    E --> F[Alert Viewer]
    
    G[Schema Registry] -.->|Schema| A
    G -.->|Schema| C
    
    style C fill:#ff6b6b
    style D fill:#4ecdc4
    style B fill:#ffe66d
```

### Key Components

1. **🔄 Ingestion (NiFi)**: Generates synthetic network telemetry (NetFlow-style) and publishes to Kafka using **Avro** serialization
2. **📨 Transport (Kafka Kraft)**: Message bus with **no Zookeeper dependency** for simplified operations
3. **⚡ Processing (PyFlink)**: Event-driven stream processing with windowing, watermarking, and stateful aggregation
4. **🕸️ Semantic Layer (Neo4j)**: Graph database storing network topology for business impact analysis
5. **📋 Schema Registry**: Centralized Avro schema management for schema evolution

### Why This Stack?

| Technology | Purpose | Why Not Alternatives? |
|------------|---------|----------------------|
| **Flink** | True streaming (event-by-event) | Spark uses micro-batching (higher latency) |
| **Avro** | Schema evolution & type safety | JSON lacks schema enforcement |
| **Kraft** | Simplified Kafka (no Zookeeper) | Reduces operational complexity |
| **Neo4j** | Graph traversal for topology | SQL joins are expensive for network graphs |

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for technical deep-dive.

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.8+ (for local scripts)
- Make (Linux/Mac) or PowerShell (Windows)
- 8GB+ RAM recommended

### One-Command Setup

#### Linux/Mac
```bash
# Clone and navigate
git clone <repository-url>
cd telco-autonomous-stream

# Start and initialize everything
make setup
```

#### Windows PowerShell
```powershell
# Clone and navigate
git clone <repository-url>
cd telco-autonomous-stream

# Run the complete automated setup
.\scripts-windows\setup.ps1
```

This will:
1. ✅ Start all Docker containers
2. ✅ Create Kafka topics
3. ✅ Register Avro schema with Schema Registry
4. ✅ Initialize Neo4j Digital Twin (50 routers, 2 services, 2 customers)
5. ✅ Deploy PyFlink anomaly detection job

### Verify Installation

```bash
# Linux/Mac
make validate

# Windows - check container status
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Expected: All containers running with status "healthy".

### Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Flink Dashboard** | http://localhost:8082 | - |
| **Neo4j Browser** | http://localhost:7474 | `neo4j` / `password` |
| **Schema Registry** | http://localhost:8081 | - |
| **NiFi** | https://localhost:8443/nifi | `admin` / `admin123456789` |

## 📖 Usage Guide

### Option A: Quick Testing (Automated Data Generation)

Use the Python data generator for quick testing without configuring NiFi:

```powershell
# Create virtual environment (one-time)
.\scripts-windows\create-venv.ps1

# Activate virtual environment
.\venv\Scripts\Activate.ps1

# Generate 100 test events (10% anomaly rate)
python scripts-windows\generate_data.py --count 100 --anomaly-rate 0.1

# Or generate continuous data (Ctrl+C to stop)
python scripts-windows\generate_data.py --count 0 --delay 0.5
```

Watch alerts in real-time:
```powershell
.\scripts-windows\watch-alerts.ps1
```

### Option B: Production Setup (NiFi Data Flow)

Open NiFi: [https://localhost:8443/nifi](https://localhost:8443/nifi)

Create a flow with these processors:

#### GenerateFlowFile Processor
- **Custom Text**:
  ```json
  {
    "event_uuid": "${UUID()}",
    "timestamp_ms": ${now():toNumber()},
    "router_id": "RTR_${random():mod(50):plus(1):tostring():padLeft(3, '0')}",
    "interface_id": "eth${random():mod(4)}",
    "packet_loss_pct": ${random():mod(100):divide(10.0)},
    "latency_ms": ${random():mod(200)}
  }
  ```
- **Scheduling**: `100 ms`

#### PublishKafkaRecord_2_6 Processor
- **Topic**: `network-telemetry`
- **Bootstrap Servers**: `kafka:29092`
- **Record Writer**: Use `AvroRecordSetWriter` with Schema Registry
- **Schema Registry URL**: `http://schema-registry:8081`

### View Enriched Alerts

```bash
# Linux/Mac
make consume-alerts

# Windows
.\scripts-windows\watch-alerts.ps1
```

Expected output when anomalies are detected:
```json
{
  "alert_type": "HIGH_PACKET_LOSS",
  "router_id": "RTR_001",
  "avg_packet_loss": 8.4,
  "business_impact": [
    {"service": "TelcoProvider-A-VPN-Enterprise", "customers": ["Enterprise-Client-A"]}
  ]
}
```


## 🛠️ Make Commands

| Command | Description |
|---------|-------------|
| `make help` | Show all available commands |
| `make start` | Start all Docker containers |
| `make setup` | Initialize environment (run after first start) |
| `make validate` | Run end-to-end validation |
| `make deploy-job` | Deploy PyFlink job |
| `make status` | Show Docker container status |
| `make topics` | List Kafka topics |
| `make logs-flink` | Tail Flink logs |
| `make consume-alerts` | View enriched alerts in real-time |
| `make clean` | Stop everything and remove data |
| `make test` | Run unit tests |

## 📁 Project Structure

```
telco-autonomous-stream/
├── docker-compose.yml          # Infrastructure orchestration
├── .env                        # Configuration (all customizable parameters)
├── Makefile                    # Automation commands
├── requirements.txt            # Python dependencies
├── infrastructure/
│   ├── flink/
│   │   ├── Dockerfile          # Custom PyFlink image with Avro support
│   │   └── requirements.txt    # Flink-specific Python libs
│   ├── kafka/
│   │   └── schemas/
│   │       └── network-telemetry.avsc  # Avro schema
│   └── neo4j/
│       └── scripts/
│           └── init.cypher     # Graph initialization
├── src/
│   ├── flink_jobs/
│   │   └── network_monitor.py  # PyFlink anomaly detector (Avro-enabled)
│   ├── consumer/
│   │   └── alert_viewer.py     # Alert visualization script
│   └── generators/
│       └── generate_topology.py # Neo4j topology generator
├── scripts/                    # Linux/Mac scripts
│   ├── setup.sh                # Automated setup
│   ├── validate.sh             # Validation script
│   └── cleanup.sh              # Complete cleanup
├── scripts-windows/            # Windows PowerShell scripts
│   ├── setup.ps1               # Complete automated setup
│   ├── create-venv.ps1         # Create Python virtual environment
│   ├── generate_data.py        # Python data generator
│   └── watch-alerts.ps1        # Alert monitoring
├── data/                       # Persistent volumes (gitignored)
├── tests/                      # Unit test suite
│   ├── conftest.py             # Shared fixtures
│   ├── test_avro_serialization.py
│   ├── test_anomaly_detection.py
│   └── test_neo4j_queries.py
├── docs/
│   ├── ARCHITECTURE.md         # Technical deep-dive
│   └── WINDOWS_SETUP.md        # Windows-specific guide
```

## 🔧 Configuration

All configuration is in [`.env`](.env). Key parameters:

```bash
# Anomaly detection threshold
PACKET_LOSS_THRESHOLD=5.0

# Neo4j credentials
NEO4J_PASSWORD=password

# Flink resources
FLINK_PARALLELISM=1
FLINK_TASKMANAGER_SLOTS=2

# Kafka topics
NETWORK_TELEMETRY_TOPIC=network-telemetry
ENRICHED_ALERTS_TOPIC=enriched-alerts
```

## 🧪 Testing & Validation

### Automated Validation
```bash
make validate
```

### Manual Testing

#### Test Neo4j Graph
```cypher
// Find all routers serving Enterprise-Client-A
MATCH (c:Customer {name: 'Enterprise-Client-A'})-[:SUBSCRIBES_TO]->(s:Service)
      -[:DEPENDS_ON]->(r:Router)
RETURN r.id, s.name
```

#### Test Kafka Topics
```bash
# Consume raw telemetry
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic network-telemetry \
  --from-beginning --max-messages 5
```

#### Test Schema Registry
```bash
curl http://localhost:8081/subjects/network-telemetry-value/versions/latest | jq .
```

## 🐛 Troubleshooting

### Services Won't Start
```bash
# Check logs
docker-compose logs

# Check resource usage (Flink/NiFi are memory-intensive)
docker stats
```

### "Schema not found" Error
```bash
# Re-register schema
bash scripts/setup.sh
```

### No Alerts Generated
1. Ensure NiFi flow is **started** (play button in NiFi UI)
2. Check data is flowing: `make topics` and consume from `network-telemetry`
3. Threshold might be too high (packet loss must exceed 5%)—adjust in `.env`

### Flink Job Fails
```bash
# Check Flink logs
make logs-flink

# Common issue: Neo4j connection
# Verify Neo4j is healthy: docker ps
```

## 📚 Learn More

- [Architecture Deep-Dive](docs/ARCHITECTURE.md) - Technical rationale and design decisions
- [Avro Schema](infrastructure/kafka/schemas/network-telemetry.avsc) - Event structure
- [PyFlink Job](src/flink_jobs/network_monitor.py) - Stream processing logic
- [Neo4j Model](infrastructure/neo4j/scripts/init.cypher) - Graph structure

## 🎯 Use Cases

This project demonstrates:

- ✅ **Real-time anomaly detection** with sub-second latency
- ✅ **Schema evolution** using Avro and Schema Registry
- ✅ **Graph-based root cause analysis** correlating technical failures to business impact
- ✅ **Event-time processing** with watermarking for out-of-order events
- ✅ **Stateful stream processing** with windowing and aggregation
