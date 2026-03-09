# Stop Big Data Pipeline
Write-Host "🛑 Stopping Big Data Analytics Pipeline..." -ForegroundColor Yellow
Write-Host ""

# Stop Docker services
Write-Host "Stopping Docker services..." -ForegroundColor Yellow
docker-compose down

Write-Host ""
Write-Host "✓ All services stopped" -ForegroundColor Green
Write-Host ""
Write-Host "Note: You may need to manually close the terminal windows" -ForegroundColor Gray
Write-Host "      for Event Generator and Dashboard API." -ForegroundColor Gray
