#!/usr/bin/env pwsh
# =============================================================================
# Telco Autonomous Stream - Complete Setup Script (Windows PowerShell)
# =============================================================================
# This script automates the complete setup of the Telco Autonomous Stream
# project including:
# - Docker Compose startup
# - Kafka topics creation
# - Avro schema registration
# - Neo4j Digital Twin initialization
# - Flink job deployment
#
# Prerequisites: Docker Desktop running with WSL2 backend
# =============================================================================

param(
    [switch]$SkipContainers,
    [switch]$SkipTopics,
    [switch]$SkipSchema,
    [switch]$SkipNeo4j,
    [switch]$SkipFlink,
    [switch]$Verbose
)

$ErrorActionPreference = "Stop"

# Colors for output
function Write-Success { param($Message) Write-Host "✅ $Message" -ForegroundColor Green }
function Write-Step { param($Message) Write-Host "`n🔄 $Message" -ForegroundColor Cyan }
function Write-Info { param($Message) Write-Host "   $Message" -ForegroundColor Gray }
function Write-Warn { param($Message) Write-Host "⚠️  $Message" -ForegroundColor Yellow }
function Write-Fail { param($Message) Write-Host "❌ $Message" -ForegroundColor Red }

$ProjectRoot = $PSScriptRoot
if (-not $ProjectRoot) {
    $ProjectRoot = Get-Location
}
Set-Location $ProjectRoot

Write-Host ""
Write-Host "=============================================" -ForegroundColor Magenta
Write-Host " Telco Autonomous Stream - Full Setup" -ForegroundColor Magenta
Write-Host "=============================================" -ForegroundColor Magenta

# =============================================================================
# STEP 1: Start Docker Containers
# =============================================================================
if (-not $SkipContainers) {
    Write-Step "Starting Docker containers..."
    
    # Check if Docker is running
    try {
        docker ps | Out-Null
    } catch {
        Write-Fail "Docker is not running! Please start Docker Desktop first."
        exit 1
    }
    
    # Start containers
    docker-compose up -d
    
    Write-Info "Waiting for services to become healthy (60 seconds)..."
    Start-Sleep -Seconds 60
    
    # Verify all containers are running
    $containers = docker ps --format "{{.Names}}" | ForEach-Object { $_.Trim() }
    $required = @("kafka", "schema-registry", "neo4j", "nifi", "flink-jobmanager", "flink-taskmanager")
    
    foreach ($name in $required) {
        if ($containers -contains $name) {
            Write-Success "$name is running"
        } else {
            Write-Fail "$name is NOT running"
            Write-Info "Check logs with: docker logs $name"
        }
    }
} else {
    Write-Info "Skipping container startup (--SkipContainers)"
}

# =============================================================================
# STEP 2: Create Kafka Topics
# =============================================================================
if (-not $SkipTopics) {
    Write-Step "Creating Kafka topics..."
    
    # Wait for Kafka to be ready
    $retries = 0
    $maxRetries = 10
    while ($retries -lt $maxRetries) {
        try {
            docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>&1 | Out-Null
            break
        } catch {
            $retries++
            Write-Info "Waiting for Kafka... ($retries/$maxRetries)"
            Start-Sleep -Seconds 5
        }
    }
    
    # Create network-telemetry topic
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 `
        --create --if-not-exists `
        --topic network-telemetry `
        --partitions 1 --replication-factor 1 2>&1 | Out-Null
    Write-Success "Topic 'network-telemetry' created"
    
    # Create enriched-alerts topic
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 `
        --create --if-not-exists `
        --topic enriched-alerts `
        --partitions 1 --replication-factor 1 2>&1 | Out-Null
    Write-Success "Topic 'enriched-alerts' created"
} else {
    Write-Info "Skipping Kafka topics (--SkipTopics)"
}

# =============================================================================
# STEP 3: Register Avro Schema
# =============================================================================
if (-not $SkipSchema) {
    Write-Step "Registering Avro schema with Schema Registry..."
    
    # Wait for Schema Registry
    $retries = 0
    $maxRetries = 10
    while ($retries -lt $maxRetries) {
        try {
            Invoke-RestMethod -Uri "http://localhost:8081/subjects" -TimeoutSec 5 | Out-Null
            break
        } catch {
            $retries++
            Write-Info "Waiting for Schema Registry... ($retries/$maxRetries)"
            Start-Sleep -Seconds 5
        }
    }
    
    # Register schema
    $schemaPath = Join-Path $ProjectRoot "infrastructure\kafka\schemas\network-telemetry.avsc"
    $schema = Get-Content $schemaPath -Raw
    $body = @{ schema = $schema } | ConvertTo-Json
    
    try {
        $result = Invoke-RestMethod -Uri "http://localhost:8081/subjects/network-telemetry-value/versions" `
            -Method POST `
            -ContentType "application/vnd.schemaregistry.v1+json" `
            -Body $body
        Write-Success "Schema registered with ID: $($result.id)"
    } catch {
        if ($_.Exception.Message -like "*409*" -or $_.Exception.Message -like "*already registered*") {
            Write-Info "Schema already registered"
        } else {
            Write-Warn "Schema registration warning: $($_.Exception.Message)"
        }
    }
} else {
    Write-Info "Skipping schema registration (--SkipSchema)"
}

# =============================================================================
# STEP 4: Initialize Neo4j Digital Twin
# =============================================================================
if (-not $SkipNeo4j) {
    Write-Step "Initializing Neo4j Digital Twin..."
    
    # Wait for Neo4j
    $retries = 0
    $maxRetries = 10
    while ($retries -lt $maxRetries) {
        try {
            docker exec neo4j cypher-shell -u neo4j -p password "RETURN 1" 2>&1 | Out-Null
            break
        } catch {
            $retries++
            Write-Info "Waiting for Neo4j... ($retries/$maxRetries)"
            Start-Sleep -Seconds 5
        }
    }
    
    # Check if already initialized
    $routerCount = docker exec neo4j cypher-shell -u neo4j -p password "MATCH (r:Router) RETURN count(r)" --format plain 2>$null | Select-Object -Last 1
    
    if ($routerCount -eq "50") {
        Write-Info "Neo4j already initialized with 50 routers"
    } else {
        # Copy and execute init script
        $initScript = Join-Path $ProjectRoot "infrastructure\neo4j\scripts\init.cypher"
        docker cp $initScript neo4j:/tmp/init.cypher
        docker exec neo4j cypher-shell -u neo4j -p password -f /tmp/init.cypher 2>&1 | Out-Null
        Write-Success "Neo4j Digital Twin initialized (50 routers, 2 services, 2 customers)"
    }
} else {
    Write-Info "Skipping Neo4j initialization (--SkipNeo4j)"
}

# =============================================================================
# STEP 5: Deploy Flink Job
# =============================================================================
if (-not $SkipFlink) {
    Write-Step "Deploying PyFlink Anomaly Detection job..."
    
    # Wait for Flink JobManager
    $retries = 0
    $maxRetries = 10
    while ($retries -lt $maxRetries) {
        try {
            Invoke-RestMethod -Uri "http://localhost:8082/overview" -TimeoutSec 5 | Out-Null
            break
        } catch {
            $retries++
            Write-Info "Waiting for Flink JobManager... ($retries/$maxRetries)"
            Start-Sleep -Seconds 5
        }
    }

    # Copy the Flink job to the container
    $flinkJob = Join-Path $ProjectRoot "src\flink_jobs\network_monitor.py"
    docker cp $flinkJob flink-jobmanager:/opt/flink/network_monitor.py
    Write-Info "Copied network_monitor.py to Flink JobManager"
    
    # Submit the job
    Write-Info "Submitting PyFlink job..."
    $jobResult = docker exec flink-jobmanager ./bin/flink run -py /opt/flink/network_monitor.py 2>&1
    
    if ($LASTEXITCODE -eq 0) {
        Write-Success "Flink job submitted successfully"
        Write-Info "View job at: http://localhost:8082"
    } else {
        Write-Warn "Flink job submission note: The job may require data in Kafka to start properly"
        Write-Info "Job output: $jobResult"
    }
} else {
    Write-Info "Skipping Flink job deployment (--SkipFlink)"
}

# =============================================================================
# FINAL SUMMARY
# =============================================================================
Write-Host ""
Write-Host "=============================================" -ForegroundColor Green
Write-Host " Setup Complete! 🎉" -ForegroundColor Green
Write-Host "=============================================" -ForegroundColor Green
Write-Host ""
Write-Host "Service URLs:" -ForegroundColor Cyan
Write-Host "  📊 Flink Dashboard:    http://localhost:8082"
Write-Host "  📈 Neo4j Browser:      http://localhost:7474  (neo4j / password)"
Write-Host "  📋 Schema Registry:    http://localhost:8081"
Write-Host "  🔄 NiFi:               https://localhost:8443/nifi  (admin / admin123456789)"
Write-Host ""
Write-Host "Next Steps:" -ForegroundColor Cyan
Write-Host "  1. Open NiFi at https://localhost:8443/nifi"
Write-Host "  2. Configure the data flow as described in docs/WINDOWS_SETUP.md"
Write-Host "  3. Start the NiFi processors to begin data generation"
Write-Host "  4. View alerts with: docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic enriched-alerts"
Write-Host ""
