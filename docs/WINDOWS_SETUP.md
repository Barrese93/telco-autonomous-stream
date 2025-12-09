# Windows Setup Guide - Telco Autonomous Stream

## 🚀 Quick Start (Recommended)

The fastest way to get started on Windows:

```powershell
# Complete automated setup (Docker containers, Kafka, Neo4j, Schema Registry)
.\scripts-windows\setup.ps1

# Create Python virtual environment for data generation
.\scripts-windows\create-venv.ps1

# Activate venv and generate test data
.\venv\Scripts\Activate.ps1
python scripts-windows\generate_data.py --count 50 --anomaly-rate 0.15

# In another terminal, watch for alerts
.\scripts-windows\watch-alerts.ps1
```

### Service URLs
| Service | URL | Credentials |
|---------|-----|-------------|
| Flink Dashboard | http://localhost:8082 | - |
| Neo4j Browser | http://localhost:7474 | `neo4j` / `password` |
| Schema Registry | http://localhost:8081 | - |
| NiFi | https://localhost:8443/nifi | `admin` / `admin123456789` |

---

## Alternative Setup Options

### Option 1: WSL2 Setup

### Why WSL2?

- Native Linux environment on Windows
- Full compatibility with bash scripts
- Better Docker integration
- Best performance

### Prerequisites

1. **Windows 10/11** (version 2004 or higher)
2. **Docker Desktop for Windows** with WSL2 backend
3. **WSL2 installed**

### Step 1: Install WSL2

Open PowerShell as Administrator and run:

```powershell
wsl --install
```

This installs Ubuntu by default. Restart your computer when prompted.

### Step 2: Install Docker Desktop

1. Download [Docker Desktop](https://www.docker.com/products/docker-desktop/)
2. Install and ensure **"Use WSL 2 based engine"** is enabled in settings
3. In Docker Desktop settings → Resources → WSL Integration:
   - Enable integration with Ubuntu

### Step 3: Setup in WSL

Open Ubuntu from Start menu and run:

```bash
# Navigate to Windows filesystem
cd /mnt/c/Users/YOUR_USERNAME/path/to/telco-autonomous-stream/

# Install dependencies
sudo apt update
sudo apt install -y make jq curl python3-pip

# Install Python dependencies
pip3 install -r requirements.txt

# Make scripts executable
chmod +x scripts/*.sh

# Start the project
make setup
```

### Step 4: Verify Installation

```bash
make validate
```

Expected output:
```
✓ All containers running
✓ Kafka topics exist
✓ Schema registered
✓ Neo4j graph populated (50 routers)
✓ Flink cluster accessible
✓ NiFi UI accessible
```

### Step 5: Access Services

All services are accessible from Windows browser:

- **NiFi**: https://localhost:8443/nifi
- **Neo4j**: http://localhost:7474
- **Flink**: http://localhost:8082
- **Schema Registry**: http://localhost:8081

### Workflow in WSL

```bash
# Start everything
make setup

# Deploy Flink job
make deploy-job

# View alerts (in WSL terminal)
make consume-alerts

# Or use Windows Python (requires kafka-python, fastavro installed)
# In Windows PowerShell:
# cd C:\Users\user\Desktop\AI Activities\Repositories\telco-autonomous-stream
# python src\consumer\alert_viewer.py

# Stop everything
make stop

# Complete cleanup
make clean
```

---

## Option 2: Native Windows (PowerShell) ⚠️

If you cannot use WSL2, follow these manual steps using PowerShell.

### Prerequisites

1. **Docker Desktop for Windows**
2. **Python 3.8+** installed
3. **Git for Windows** (includes curl)

### Step 1: Start Docker Containers

Open PowerShell in the project directory:

```powershell
cd "C:\Users\user\Desktop\AI Activities\Repositories\telco-autonomous-stream"

# Start all containers
docker-compose up -d

# Wait for services to start (60 seconds)
Start-Sleep -Seconds 60
```

### Step 2: Register Avro Schema

```powershell
# Read schema file
$schemaContent = Get-Content "infrastructure\kafka\schemas\network-telemetry.avsc" -Raw | ConvertFrom-Json | ConvertTo-Json -Compress

# Escape quotes
$schemaEscaped = $schemaContent -replace '"', '\"'

# Register with Schema Registry
$body = @{
    schema = $schemaEscaped
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8081/subjects/network-telemetry-value/versions" `
    -Method POST `
    -ContentType "application/vnd.schemaregistry.v1+json" `
    -Body $body
```

### Step 3: Initialize Neo4j

```powershell
# Copy script to container
docker cp infrastructure\neo4j\scripts\init.cypher neo4j:/tmp/init.cypher

# Execute script
docker exec neo4j cypher-shell -u neo4j -p password -f /tmp/init.cypher
```

### Step 4: Create Kafka Topics

```powershell
# Create network-telemetry topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 `
    --create --if-not-exists `
    --topic network-telemetry `
    --partitions 1 --replication-factor 1

# Create enriched-alerts topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 `
    --create --if-not-exists `
    --topic enriched-alerts `
    --partitions 1 --replication-factor 1
```

### Step 5: Deploy Flink Job

```powershell
# Copy Python script to container
docker cp src\flink_jobs\network_monitor.py flink-jobmanager:/opt/flink/

# Submit job
docker exec -it flink-jobmanager ./bin/flink run -py /opt/flink/network_monitor.py
```

### Step 6: Verify Setup

```powershell
# Check container status
docker-compose ps

# List Kafka topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check Neo4j graph
docker exec neo4j cypher-shell -u neo4j -p password "MATCH (r:Router) RETURN count(r)"

# Check Schema Registry
Invoke-RestMethod -Uri "http://localhost:8081/subjects/network-telemetry-value/versions/latest"
```

### Step 7: View Alerts

```powershell
# Install Python dependencies
pip install kafka-python fastavro

# Run alert viewer
python src\consumer\alert_viewer.py
```

---

## NiFi Configuration (Both Options)

1. Open NiFi at https://localhost:8443/nifi

2. Create **GenerateFlowFile** processor:
   - Right-click canvas → Add Processor → GenerateFlowFile
   - Properties:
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
     - **Scheduling** → Run Schedule: `100 ms`

3. Create **PublishKafkaRecord_2_6** processor:
   - Properties:
     - **Kafka Brokers**: `kafka:29092`
     - **Topic Name**: `network-telemetry`
     - **Record Writer**: Create new `AvroRecordSetWriter`
       - Schema Access Strategy: "Use 'Schema Name' Property"
       - Schema Registry: `http://schema-registry:8081`
       - Schema Name: `network-telemetry-value`

4. Connect GenerateFlowFile → PublishKafkaRecord

5. **Start** both processors (play button)

---

## Troubleshooting

### Issue: "Cannot connect to Docker daemon"

**Solution**: Ensure Docker Desktop is running.

```powershell
# Check Docker status
docker ps
```

### Issue: "Port already in use"

**Solution**: Check what's using the port and stop it.

```powershell
# Find process on port 8443 (NiFi)
netstat -ano | findstr :8443

# Kill process (replace PID)
taskkill /PID <PID> /F
```

### Issue: "Schema registration failed"

**Solution**: Wait for Schema Registry to be ready.

```powershell
# Wait 30 seconds after docker-compose up
Start-Sleep -Seconds 30

# Check if Schema Registry is ready
Invoke-RestMethod -Uri "http://localhost:8081/subjects"
```

### Issue: "Neo4j authentication failed"

**Solution**: Password is set in `.env` file.

```powershell
# Check password
Get-Content .env | Select-String "NEO4J_PASSWORD"

# Default is: password
```

### Issue: "Flink job submission fails"

**Solution**: Ensure TaskManager is running.

```powershell
# Check Flink containers
docker ps | findstr flink

# Check Flink UI
Start-Process "http://localhost:8082"
```

---

## Available Scripts

All PowerShell scripts are in the `scripts-windows/` directory:

| Script | Description |
|--------|-------------|
| `setup.ps1` | Complete automated setup (containers, topics, schema, Neo4j) |
| `create-venv.ps1` | Creates Python virtual environment with dependencies |
| `generate_data.py` | Generates test telemetry data and sends to Kafka |
| `watch-alerts.ps1` | Monitors enriched-alerts topic in real-time |

---

## Quick Reference

### WSL2 Commands

```bash
make setup          # Initialize everything
make validate       # Verify setup
make deploy-job     # Deploy Flink job
make consume-alerts # View alerts
make clean          # Cleanup
```

### PowerShell Commands

```powershell
.\scripts-windows\setup.ps1                       # Full automated setup
.\scripts-windows\create-venv.ps1                 # Create virtual environment
.\venv\Scripts\Activate.ps1                       # Activate venv
python scripts-windows\generate_data.py --count 50  # Generate test data
.\scripts-windows\watch-alerts.ps1                # View alerts
docker-compose down -v                            # Cleanup
```

---

## Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| NiFi | https://localhost:8443/nifi | `admin` / `admin123456789` |
| Neo4j Browser | http://localhost:7474 | `neo4j` / `password` |
| Flink Dashboard | http://localhost:8082 | - |
| Schema Registry | http://localhost:8081 | - |

---

## Performance Tips for Windows

1. **Allocate more resources to Docker Desktop**:
   - Settings → Resources
   - Increase CPU to 4+ cores
   - Increase Memory to 8GB+

2. **Use WSL2 instead of Hyper-V backend**:
   - Better performance for Linux containers
   - Native filesystem access

3. **Exclude project directory from antivirus**:
   - Windows Defender can slow down Docker volumes

4. **Move Docker data to SSD**:
   - Settings → Resources → Advanced
   - Change disk image location

---

## Next Steps

After setup is complete:

1. ✅ Configure NiFi flow (see above)
2. ✅ Deploy Flink job
3. ✅ Open alert viewer
4. ✅ Verify alerts appear when packet loss > 5%

For architecture details, see [ARCHITECTURE.md](ARCHITECTURE.md).

For general usage, see [README.md](../README.md).
