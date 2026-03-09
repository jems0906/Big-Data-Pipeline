# Big Data Pipeline Launcher
# Quick launcher for all pipeline components

Write-Host "🚀 Big Data Analytics Pipeline Launcher" -ForegroundColor Cyan
Write-Host "=========================================" -ForegroundColor Cyan
Write-Host ""

$projectRoot = $PSScriptRoot

# Check if Docker is running
Write-Host "Checking Docker..." -ForegroundColor Yellow
docker info > $null 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Docker is not running. Please start Docker Desktop." -ForegroundColor Red
    exit 1
}
Write-Host "✓ Docker is running" -ForegroundColor Green

# Start infrastructure
Write-Host ""
Write-Host "Starting infrastructure services..." -ForegroundColor Yellow
docker-compose up -d

if ($LASTEXITCODE -eq 0) {
    Write-Host "✓ Infrastructure started (Kafka, MinIO, Prometheus, Grafana)" -ForegroundColor Green
} else {
    Write-Host "❌ Failed to start infrastructure" -ForegroundColor Red
    exit 1
}

# Wait for services to be ready
Write-Host ""
Write-Host "Waiting for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

# Set MinIO environment variables
$env:AWS_ACCESS_KEY_ID = "minioadmin"
$env:AWS_SECRET_ACCESS_KEY = "minioadmin"

Write-Host ""
Write-Host "=========================================" -ForegroundColor Cyan
Write-Host "Starting Pipeline Components" -ForegroundColor Cyan
Write-Host "=========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Opening 3 terminal windows for:" -ForegroundColor Yellow
Write-Host "  1. Event Generator (Kafka Producer)" -ForegroundColor White
Write-Host "  2. Dashboard API & Web UI" -ForegroundColor White
Write-Host "  3. Streaming Pipeline (optional - start manually if needed)" -ForegroundColor White
Write-Host ""

# Launch Event Generator
Write-Host "Starting Event Generator..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$projectRoot'; Write-Host '🎲 Event Generator' -ForegroundColor Cyan; python src/producers/event_generator.py"
)

Start-Sleep -Seconds 2

# Launch Dashboard
Write-Host "Starting Dashboard API..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$projectRoot'; Write-Host '📊 Dashboard API' -ForegroundColor Cyan; python src/api/app.py"
)

Start-Sleep -Seconds 2

Write-Host ""
Write-Host "=========================================" -ForegroundColor Cyan
Write-Host "✨ Pipeline Started Successfully!" -ForegroundColor Green
Write-Host "=========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "📊 Access Points:" -ForegroundColor Yellow
Write-Host "  • Dashboard:        http://localhost:8000" -ForegroundColor White
Write-Host "  • Metrics API:      http://localhost:8000/metrics" -ForegroundColor White
Write-Host "  • Prometheus:       http://localhost:9090" -ForegroundColor White
Write-Host "  • Grafana:          http://localhost:3000 (admin/admin)" -ForegroundColor White
Write-Host "  • MinIO Console:    http://localhost:9001 (minioadmin/minioadmin)" -ForegroundColor White
Write-Host ""
Write-Host "⚡ Optional: Start Streaming Pipeline manually:" -ForegroundColor Yellow
Write-Host "   python src/spark/streaming_pipeline.py" -ForegroundColor White
Write-Host ""
Write-Host "⚡ Optional: Run Batch Pipeline:" -ForegroundColor Yellow
Write-Host "   python src/spark/batch_pipeline.py" -ForegroundColor White
Write-Host ""
Write-Host "🛑 To stop all services:" -ForegroundColor Yellow
Write-Host "   docker-compose down" -ForegroundColor White
Write-Host ""
Write-Host "Press Ctrl+C to exit this launcher (services will continue running)" -ForegroundColor Gray
Write-Host ""

# Keep launcher running
try {
    while ($true) {
        Start-Sleep -Seconds 1
    }
} finally {
    Write-Host ""
    Write-Host "Launcher stopped. Services are still running." -ForegroundColor Yellow
    Write-Host "Run 'docker-compose down' to stop all services." -ForegroundColor Yellow
}
