"""
FastAPI Dashboard Application
Provides REST API and web dashboard for pipeline monitoring
"""
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi import Request
from pydantic import BaseModel
from typing import Dict, List, Optional
import yaml
import logging
from datetime import datetime, timedelta
import pandas as pd
from pathlib import Path
import os

from src.monitoring.metrics import get_metrics_collector, AlertManager
from src.utils.storage import create_storage_manager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Load configuration
config_path = os.path.join(Path(__file__).parent.parent.parent, "config", "pipeline_config.yaml")
with open(config_path, 'r') as f:
    config = yaml.safe_load(f)

# Initialize components
metrics_collector = get_metrics_collector()
alert_manager = AlertManager(metrics_collector)
storage_manager = None  # Lazy-load to avoid blocking startup


def get_storage_manager():
    """Lazy-load storage manager"""
    global storage_manager
    if storage_manager is None:
        try:
            storage_manager = create_storage_manager(config)
        except Exception as e:
            logger.warning(f"Storage manager unavailable: {e}")
    return storage_manager


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan events"""
    # Startup
    logger.info("Starting Big Data Analytics Pipeline Dashboard")
    logger.info(f"Metrics endpoint: http://localhost:8000/metrics")
    logger.info(f"Dashboard: http://localhost:8000/")
    logger.info(f"Prometheus metrics: http://localhost:8000/metrics/prometheus")
    yield
    # Shutdown
    logger.info("Shutting down dashboard")


app = FastAPI(
    title="Big Data Analytics Pipeline",
    description="Real-time monitoring and analytics dashboard",
    version="1.0.0",
    lifespan=lifespan
)

# Templates for HTML dashboard
templates = Jinja2Templates(directory=os.path.join(
    Path(__file__).parent.parent.parent, "dashboards", "templates"
))


class HealthResponse(BaseModel):
    """Health check response model"""
    status: str
    timestamp: str
    uptime_seconds: float
    is_healthy: bool
    components: Dict[str, bool]


class MetricsResponse(BaseModel):
    """Metrics response model"""
    timestamp: str
    events_processed: int
    events_failed: int
    throughput_eps: float
    latency_ms: float
    kafka_lag: int
    error_rate: float


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    """Serve main dashboard"""
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """
    Health check endpoint
    Returns overall system health and component status
    """
    metrics = metrics_collector.get_current_metrics()
    uptime = metrics_collector.start_time
    
    return HealthResponse(
        status="healthy" if metrics_collector.is_healthy() else "unhealthy",
        timestamp=datetime.now().isoformat(),
        uptime_seconds=uptime,
        is_healthy=metrics_collector.is_healthy(),
        components={
            "kafka": metrics.kafka_lag < 50000,
            "storage": True,  # Add actual storage health check
            "streaming": metrics.active_streams > 0,
            "error_rate": metrics.error_rate < 5.0
        }
    )


@app.get("/metrics", response_model=MetricsResponse)
async def get_metrics():
    """
    Get current pipeline metrics
    Returns real-time performance metrics
    """
    metrics = metrics_collector.get_current_metrics()
    
    return MetricsResponse(
        timestamp=metrics.timestamp,
        events_processed=metrics.events_processed,
        events_failed=metrics.events_failed,
        throughput_eps=metrics.throughput_eps,
        latency_ms=metrics.processing_latency_ms,
        kafka_lag=metrics.kafka_lag,
        error_rate=metrics.error_rate
    )


@app.get("/metrics/summary")
async def get_metrics_summary():
    """
    Get comprehensive metrics summary
    Includes aggregations, health status, and historical data
    """
    return metrics_collector.get_metrics_summary()


@app.get("/metrics/prometheus")
async def prometheus_metrics():
    """
    Prometheus-compatible metrics endpoint
    For integration with Prometheus and Grafana
    """
    return Response(
        content=metrics_collector.export_prometheus(),
        media_type="text/plain"
    )


@app.get("/alerts")
async def get_alerts():
    """
    Get active alerts
    Returns alerts from the last hour
    """
    # Check for new alerts
    new_alerts = alert_manager.check_alerts()
    
    return {
        "new_alerts": new_alerts,
        "active_alerts": alert_manager.get_active_alerts(),
        "timestamp": datetime.now().isoformat()
    }


@app.get("/analytics/overview")
async def analytics_overview():
    """
    Get analytics overview
    High-level statistics and trends
    """
    summary = metrics_collector.get_metrics_summary()
    
    return {
        "total_events": summary["total_events"],
        "total_errors": summary["total_errors"],
        "success_rate": (
            (summary["total_events"] - summary["total_errors"]) / summary["total_events"] * 100
            if summary["total_events"] > 0 else 0
        ),
        "uptime_hours": summary["uptime_seconds"] / 3600,
        "avg_throughput": summary["current"]["throughput_eps"],
        "events_by_type": summary["events_by_type"],
        "timestamp": datetime.now().isoformat()
    }


@app.get("/analytics/timeseries")
async def get_timeseries(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    granularity: str = "5min"
):
    """
    Get time-series analytics data
    Returns aggregated metrics over time
    """
    try:
        # In production, this would query from storage
        # For now, return sample data structure
        
        if not start_date:
            start_date = (datetime.now() - timedelta(hours=24)).isoformat()
        if not end_date:
            end_date = datetime.now().isoformat()
        
        # Mock time-series data (replace with actual storage query)
        return {
            "start_date": start_date,
            "end_date": end_date,
            "granularity": granularity,
            "series": {
                "throughput": [],
                "latency": [],
                "errors": []
            },
            "note": "Connect to storage for historical data"
        }
        
    except Exception as e:
        logger.error(f"Error fetching timeseries: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/analytics/funnel")
async def get_funnel_data(date: Optional[str] = None):
    """
    Get conversion funnel data
    Shows user progression through defined stages
    """
    try:
        if not date:
            date = datetime.now().date().isoformat()
        
        # Query funnel data from batch processing results
        # This would read from the funnel analysis output
        
        return {
            "date": date,
            "stages": [
                {"stage": "page_view", "users": 10000, "conversion_rate": 100.0},
                {"stage": "click", "users": 7500, "conversion_rate": 75.0},
                {"stage": "add_to_cart", "users": 3000, "conversion_rate": 30.0},
                {"stage": "purchase", "users": 600, "conversion_rate": 6.0}
            ],
            "note": "Connect to storage for actual funnel data"
        }
        
    except Exception as e:
        logger.error(f"Error fetching funnel data: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/pipeline/status")
async def get_pipeline_status():
    """
    Get detailed pipeline status
    Shows streaming queries, kafka lag, and processing state
    """
    metrics = metrics_collector.get_current_metrics()
    
    return {
        "streaming": {
            "active_queries": metrics.active_streams,
            "status": "running" if metrics.active_streams > 0 else "stopped"
        },
        "kafka": {
            "lag": metrics.kafka_lag,
            "status": "ok" if metrics.kafka_lag < 50000 else "warning"
        },
        "processing": {
            "throughput_eps": metrics.throughput_eps,
            "latency_ms": metrics.processing_latency_ms,
            "error_rate": metrics.error_rate
        },
        "resources": {
            "cpu_percent": metrics.cpu_usage_percent,
            "memory_mb": metrics.memory_usage_mb
        },
        "timestamp": metrics.timestamp
    }


@app.post("/pipeline/reset-metrics")
async def reset_metrics():
    """
    Reset metrics counters
    Use with caution - clears all accumulated metrics
    """
    try:
        metrics_collector.reset()
        return {
            "status": "success",
            "message": "Metrics reset successfully",
            "timestamp": datetime.now().isoformat()
        }
    except Exception as e:
        logger.error(f"Error resetting metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/storage/stats")
async def get_storage_stats():
    """
    Get storage statistics
    Shows data stored in MinIO/S3
    """
    try:
        prefixes = ["aggregated/", "enriched/", "batch/"]
        stats = {}
        
        for prefix in prefixes:
            objects = storage_manager.list_objects(prefix)
            total_size = 0
            
            for obj_name in objects[:100]:  # Limit to avoid timeout
                obj_stats = storage_manager.get_object_stats(obj_name)
                if obj_stats:
                    total_size += obj_stats["size"]
            
            stats[prefix] = {
                "object_count": len(objects),
                "total_size_mb": total_size / 1024 / 1024
            }
        
        return {
            "bucket": storage_manager.bucket,
            "prefixes": stats,
            "timestamp": datetime.now().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error fetching storage stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    
    port = config['pipeline']['monitoring']['metrics_port']
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
