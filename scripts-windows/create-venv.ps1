#!/usr/bin/env pwsh
# =============================================================================
# Create Python Virtual Environment
# =============================================================================
# Creates a local venv and installs dependencies for local development.
# =============================================================================

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

Write-Host ""
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host " Creating Python Virtual Environment" -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host ""

$VenvPath = Join-Path $ProjectRoot "venv"

# Check if venv already exists
if (Test-Path $VenvPath) {
    Write-Host "[!] Virtual environment already exists at: $VenvPath" -ForegroundColor Yellow
    $response = Read-Host "Delete and recreate? (y/N)"
    if ($response -eq "y" -or $response -eq "Y") {
        Remove-Item -Recurse -Force $VenvPath
        Write-Host "[OK] Removed existing venv" -ForegroundColor Green
    } else {
        Write-Host "Keeping existing venv. Run .\venv\Scripts\Activate.ps1 to use it."
        exit 0
    }
}

# Create venv
Write-Host "[*] Creating virtual environment..." -ForegroundColor Gray
python -m venv $VenvPath
Write-Host "[OK] Virtual environment created at: $VenvPath" -ForegroundColor Green

# Activate and install dependencies
Write-Host "[*] Installing dependencies..." -ForegroundColor Gray
& "$VenvPath\Scripts\pip.exe" install --upgrade pip --quiet
& "$VenvPath\Scripts\pip.exe" install kafka-python fastavro neo4j faker requests --quiet
Write-Host "[OK] Dependencies installed" -ForegroundColor Green

Write-Host ""
Write-Host "=============================================" -ForegroundColor Green
Write-Host " Virtual Environment Ready!" -ForegroundColor Green
Write-Host "=============================================" -ForegroundColor Green
Write-Host ""
Write-Host "To activate the environment, run:" -ForegroundColor Cyan
Write-Host "  .\venv\Scripts\Activate.ps1"
Write-Host ""
Write-Host "Then you can run:" -ForegroundColor Cyan
Write-Host "  python scripts-windows\generate_data.py --help"
Write-Host ""
