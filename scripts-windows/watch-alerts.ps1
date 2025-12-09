#!/usr/bin/env pwsh
# =============================================================================
# Watch Enriched Alerts - Real-time Alert Viewer
# =============================================================================
# Monitors the enriched-alerts Kafka topic for real-time anomaly alerts.
# Shows business impact analysis from the Neo4j Digital Twin.
# =============================================================================

param(
    [int]$Timeout = 300  # Timeout in seconds (default 5 minutes)
)

Write-Host ""
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host " Telco Alert Monitor" -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Listening for enriched alerts on Kafka topic 'enriched-alerts'..." -ForegroundColor Gray
Write-Host "Press Ctrl+C to stop" -ForegroundColor Gray
Write-Host ""

# Start consumer with timeout
docker exec kafka timeout -s SIGINT $Timeout kafka-console-consumer `
    --bootstrap-server localhost:9092 `
    --topic enriched-alerts `
    --from-beginning
