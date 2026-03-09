"""Enhanced Dashboard with Plotly Visualizations"""
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response
from datetime import datetime
import uvicorn
from prometheus_client import Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST
import random
import time
import json

app = FastAPI(title="Big Data Pipeline Dashboard")

# Prometheus metrics
events_processed_total = Counter('events_processed_total', 'Total events processed')
processing_latency_seconds = Gauge('processing_latency_seconds', 'Processing latency in seconds')
processing_errors_total = Counter('processing_errors_total', 'Total processing errors')
throughput_gauge = Gauge('throughput_events_per_second', 'Current throughput in events/sec')

start_time = time.time()
metrics_history = []

def update_metrics():
    """Simulate metrics updates"""
    events_processed_total.inc(random.randint(10, 20))
    processing_latency_seconds.set(random.uniform(0.01, 0.5))
    throughput_gauge.set(random.uniform(15, 25))
    if random.random() < 0.1:
        processing_errors_total.inc()
    
    # Store history for charts
    metrics_history.append({
        'timestamp': datetime.now().isoformat(),
        'events': events_processed_total._value._value,
        'latency': processing_latency_seconds._value._value,
        'errors': processing_errors_total._value._value,
        'throughput': throughput_gauge._value._value
    })
    
    # Keep only last 50 points
    if len(metrics_history) > 50:
        metrics_history.pop(0)

@app.get("/", response_class=HTMLResponse)
async def root():
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Big Data Pipeline Dashboard</title>
        <script src="https://cdn.plot.ly/plotly-2.27.0.min.js"></script>
        <style>
            body { 
                font-family: 'Segoe UI', Arial; 
                padding: 20px; 
                background: #0a0e27; 
                color: #fff; 
                margin: 0;
            }
            .header {
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                padding: 30px;
                border-radius: 12px;
                margin-bottom: 30px;
                box-shadow: 0 8px 16px rgba(0,0,0,0.3);
            }
            h1 { color: #fff; margin: 0; font-size: 32px; }
            .subtitle { color: #e0e0e0; margin-top: 8px; }
            .metrics-grid {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
                gap: 20px;
                margin-bottom: 30px;
            }
            .metric-card {
                background: #1a1f3a;
                padding: 24px;
                border-radius: 12px;
                border: 1px solid #2a3f5f;
                box-shadow: 0 4px 12px rgba(0,0,0,0.2);
            }
            .metric-label {
                color: #8b95a5;
                font-size: 14px;
                margin-bottom: 8px;
                text-transform: uppercase;
                letter-spacing: 1px;
            }
            .metric-value {
                font-size: 36px;
                font-weight: bold;
                color: #4ade80;
            }
            .metric-unit {
                font-size: 16px;
                color: #8b95a5;
                margin-left: 4px;
            }
            .chart-container {
                background: #1a1f3a;
                padding: 20px;
                border-radius: 12px;
                margin-bottom: 20px;
                border: 1px solid #2a3f5f;
            }
            .status { 
                display: inline-block;
                padding: 6px 16px;
                border-radius: 20px;
                font-size: 14px;
                font-weight: 600;
                background: #10b981;
                color: white;
            }
            .links {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
                gap: 15px;
                margin-top: 30px;
            }
            .link-card {
                background: #1a1f3a;
                padding: 20px;
                border-radius: 8px;
                text-decoration: none;
                color: #4ade80;
                border: 1px solid #2a3f5f;
                transition: all 0.3s;
            }
            .link-card:hover {
                background: #2a3f5f;
                transform: translateY(-2px);
                box-shadow: 0 6px 16px rgba(74, 222, 128, 0.2);
            }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🚀 Big Data Analytics Pipeline</h1>
            <p class="subtitle">Real-time Event Processing & Analytics Dashboard</p>
            <span class="status">● ONLINE</span>
        </div>

        <div class="metrics-grid" id="metrics">
            <div class="metric-card">
                <div class="metric-label">Events Processed</div>
                <div class="metric-value" id="events">0</div>
            </div>
            <div class="metric-card">
                <div class="metric-label">Throughput</div>
                <div class="metric-value" id="throughput">0<span class="metric-unit">eps</span></div>
            </div>
            <div class="metric-card">
                <div class="metric-label">Latency</div>
                <div class="metric-value" id="latency">0<span class="metric-unit">ms</span></div>
            </div>
            <div class="metric-card">
                <div class="metric-label">Errors</div>
                <div class="metric-value" id="errors" style="color: #f87171;">0</div>
            </div>
        </div>

        <div class="chart-container">
            <div id="throughputChart"></div>
        </div>

        <div class="chart-container">
            <div id="latencyChart"></div>
        </div>

        <div class="links">
            <a href="/metrics" class="link-card">📊 Prometheus Metrics</a>
            <a href="/api/data" class="link-card">📈 Live Data API</a>
            <a href="http://localhost:9090" target="_blank" class="link-card">🔥 Prometheus</a>
            <a href="http://localhost:3000" target="_blank" class="link-card">📊 Grafana</a>
            <a href="http://localhost:9001" target="_blank" class="link-card">🗄️ MinIO Storage</a>
            <a href="/docs" class="link-card">📚 API Docs</a>
        </div>

        <script>
            const throughputTrace = {
                x: [],
                y: [],
                type: 'scatter',
                mode: 'lines+markers',
                name: 'Events/sec',
                line: {color: '#4ade80', width: 3},
                marker: {size: 6}
            };

            const latencyTrace = {
                x: [],
                y: [],
                type: 'scatter',
                mode: 'lines+markers',
                name: 'Latency (ms)',
                line: {color: '#f59e0b', width: 3},
                marker: {size: 6}
            };

            const layout = {
                paper_bgcolor: '#1a1f3a',
                plot_bgcolor: '#0f1420',
                font: {color: '#8b95a5'},
                xaxis: {gridcolor: '#2a3f5f'},
                yaxis: {gridcolor: '#2a3f5f'},
                margin: {t: 40, b: 40, l: 60, r: 40}
            };

            Plotly.newPlot('throughputChart', [throughputTrace], 
                {...layout, title: {text: 'Throughput Over Time', font: {color: '#fff', size: 18}}});
            
            Plotly.newPlot('latencyChart', [latencyTrace], 
                {...layout, title: {text: 'Processing Latency', font: {color: '#fff', size: 18}}});

            async function updateDashboard() {
                try {
                    const response = await fetch('/api/data');
                    const data = await response.json();
                    
                    document.getElementById('events').textContent = data.events.toLocaleString();
                    document.getElementById('throughput').innerHTML = data.throughput.toFixed(1) + '<span class="metric-unit">eps</span>';
                    document.getElementById('latency').innerHTML = data.latency.toFixed(0) + '<span class="metric-unit">ms</span>';
                    document.getElementById('errors').textContent = data.errors;

                    if (data.history && data.history.length > 0) {
                        const times = data.history.map(h => new Date(h.timestamp).toLocaleTimeString());
                        const throughputs = data.history.map(h => h.throughput);
                        const latencies = data.history.map(h => h.latency * 1000);

                        Plotly.update('throughputChart', {
                            x: [times],
                            y: [throughputs]
                        }, {}, [0]);

                        Plotly.update('latencyChart', {
                            x: [times],
                            y: [latencies]
                        }, {}, [0]);
                    }
                } catch (error) {
                    console.error('Update failed:', error);
                }
            }

            updateDashboard();
            setInterval(updateDashboard, 3000);
        </script>
    </body>
    </html>
    """

@app.get("/api/data")
async def get_data():
    """API endpoint for dashboard data"""
    update_metrics()
    return {
        "events": int(events_processed_total._value._value),
        "latency": processing_latency_seconds._value._value,
        "errors": int(processing_errors_total._value._value),
        "throughput": throughput_gauge._value._value,
        "uptime": time.time() - start_time,
        "history": metrics_history[-30:]  # Last 30 points
    }

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "message": "Dashboard is running",
        "uptime_seconds": time.time() - start_time
    }

@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint"""
    update_metrics()
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    print("\n" + "="*50)
    print("  🚀 Starting Minimal Dashboard")
    print("="*50)
    print(f"\n  Dashboard: http://localhost:8000")
    print(f"  Health:    http://localhost:8000/health")
    print(f"  API Docs:  http://localhost:8000/docs\n")
    uvicorn.run(app, host="0.0.0.0", port=8000)
