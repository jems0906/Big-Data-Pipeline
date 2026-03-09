# Big Data Analytics Pipeline

A production-grade, end-to-end big data analytics pipeline demonstrating real-time streaming, batch processing, and comprehensive monitoring capabilities. Built with Apache Spark, Kafka, MinIO, and FastAPI.

## 🎯 Project Overview

This project implements a complete big data platform that:
- **Ingests** streaming events from Kafka
- **Processes** data in real-time using PySpark Structured Streaming
- **Stores** processed data in Parquet format on S3-compatible storage (MinIO)
- **Analyzes** data through batch processing for deep insights
- **Monitors** pipeline health with metrics, alerts, and dashboards
- **Ensures reliability** through retry logic, circuit breakers, and dead-letter queues

## 🏗️ Architecture

```
┌──────────────────┐
│ Event Generator  │  Mock user events
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│      Kafka       │  Message broker
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  Spark Streaming │  Real-time ETL
│  + Enrichment    │
└────────┬─────────┘
         │
         ├─────────────────────────┐
         ▼                         ▼
┌──────────────────┐    ┌──────────────────┐
│  MinIO (S3)      │    │  Kafka (Enriched)│
│  Parquet Storage │    │  Dead Letter Queue│
└────────┬─────────┘    └──────────────────┘
         │
         ▼
┌──────────────────┐
│  Batch Pipeline  │  Daily analytics
│  + Anomaly Det.  │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  FastAPI + UI    │  Monitoring dashboard
│  Prometheus      │  Metrics & alerts
└──────────────────┘
```

## 🚀 Features

### Core Pipeline
- **Real-time Streaming**: PySpark Structured Streaming with watermarking and windowed aggregations
- **Batch Processing**: Daily analytics, user behavior analysis, funnel metrics, anomaly detection
- **Data Enrichment**: Real-time event enrichment with derived fields
- **ETL Pipeline**: Complete extract, transform, load workflow

### Resilience & Reliability
- **Retry Logic**: Exponential backoff for transient failures
- **Circuit Breaker**: Prevents cascading failures
- **Dead Letter Queue**: Captures failed messages for analysis
- **Health Checks**: Component-level health monitoring

### Monitoring & Observability
- **Real-time Metrics**: Throughput, latency, error rates, Kafka lag
- **Prometheus Integration**: Metrics export for Grafana
- **Web Dashboard**: Beautiful real-time visualization with Plotly
- **Alerts**: Automated alerting for anomalies and degradation

## 📋 Prerequisites

- Python 3.9+
- Docker & Docker Compose
- 8GB+ RAM recommended
- Java 11+ (for Spark)

## 🛠️ Installation & Setup

### 1. Clone and Install Dependencies

```powershell
# Navigate to project directory
cd "C:\Users\Jems Dorviene\OneDrive\Desktop\project\Big‑Data Pipeline"

# Install Python dependencies
pip install -r requirements.txt
```

### 2. Start Infrastructure

```powershell
# Start Kafka, Zookeeper, MinIO, Prometheus, Grafana
docker-compose up -d

# Verify services are running
docker-compose ps
```

**Services will be available at:**
- Kafka: `localhost:9092`
- MinIO Console: `http://localhost:9001` (admin/minioadmin)
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (admin/admin)

### 3. Initialize MinIO Bucket

```powershell
# Access MinIO console at http://localhost:9001
# Create bucket: "analytics-data"
# Or use Python script:
python -c "from src.utils.storage import create_storage_manager; import yaml; config = yaml.safe_load(open('config/pipeline_config.yaml')); create_storage_manager(config)"
```

## 🎮 Running the Pipeline

### Start All Components

Open **4 separate PowerShell terminals** and run:

**Terminal 1 - Event Generator:**
```powershell
python src/producers/event_generator.py
```

**Terminal 2 - Streaming Pipeline:**
```powershell
# Configure Spark to use MinIO
$env:AWS_ACCESS_KEY_ID="minioadmin"
$env:AWS_SECRET_ACCESS_KEY="minioadmin"
python src/spark/streaming_pipeline.py
```

**Terminal 3 - Batch Pipeline (Optional):**
```powershell
python src/spark/batch_pipeline.py
```

**Terminal 4 - Dashboard API:**
```powershell
python src/api/app.py
```

### Access Dashboard

Open browser to: **http://localhost:8000**

## 📊 Monitoring & Metrics

### Dashboard Features
- **Real-time metrics**: Events processed, throughput, latency, Kafka lag
- **Time-series charts**: Throughput and latency over time
- **Event distribution**: Pie chart of event types
- **System health**: CPU, memory, active streams
- **Alerts**: Automatic alerts for anomalies

### API Endpoints

```bash
GET /health              # System health check
GET /metrics             # Current metrics
GET /metrics/summary     # Comprehensive summary
GET /metrics/prometheus  # Prometheus format
GET /alerts              # Active alerts
GET /analytics/overview  # Analytics overview
GET /pipeline/status     # Pipeline status
```

## 🔧 Configuration

Edit [`config/pipeline_config.yaml`](config/pipeline_config.yaml):

```yaml
kafka:
  bootstrap_servers: "localhost:9092"
  topics:
    events: "user-events"
    enriched: "enriched-events"
    dead_letter: "dead-letter-queue"

minio:
  endpoint: "localhost:9000"
  bucket: "analytics-data"

pipeline:
  retry:
    max_attempts: 3
    backoff_factor: 2
  monitoring:
    metrics_port: 8000
```

## 📁 Project Structure

```
Big‑Data Pipeline/
├── config/
│   ├── pipeline_config.yaml       # Pipeline configuration
│   └── prometheus.yml             # Prometheus scrape config
├── src/
│   ├── producers/
│   │   └── event_generator.py     # Mock event generator
│   ├── spark/
│   │   ├── streaming_pipeline.py  # Real-time processing
│   │   └── batch_pipeline.py      # Batch analytics
│   ├── api/
│   │   └── app.py                 # FastAPI dashboard
│   ├── monitoring/
│   │   └── metrics.py             # Metrics collection
│   └── utils/
│       ├── storage.py             # MinIO/S3 operations
│       └── resilience.py          # Retry, circuit breaker, DLQ
├── dashboards/
│   └── templates/
│       └── index.html             # Web dashboard
├── docker-compose.yml             # Infrastructure setup
├── requirements.txt               # Python dependencies
└── README.md                      # This file
```

## 🧪 Testing Scenarios

### 1. Normal Load Test
```powershell
# Generate 10 events/second
python src/producers/event_generator.py
```

### 2. Traffic Spike
```python
from src.producers.event_generator import EventGenerator
import yaml

config = yaml.safe_load(open('config/pipeline_config.yaml'))
generator = EventGenerator('config/pipeline_config.yaml')
generator.generate_spike(duration=60, multiplier=5)  # 5x traffic for 60s
```

### 3. Failure Scenario
```powershell
# Stop Kafka to test retry logic
docker-compose stop kafka

# Observe dashboard - should show errors and DLQ activity

# Restart Kafka
docker-compose start kafka
```

## 🎯 Key Metrics to Monitor

| Metric | Healthy Range | Alert Threshold |
|--------|---------------|-----------------|
| Throughput | > 5 events/sec | < 1 events/sec |
| Latency | < 100ms | > 1000ms |
| Error Rate | < 1% | > 5% |
| Kafka Lag | < 10,000 | > 50,000 |
| CPU Usage | < 80% | > 90% |

## 🔍 Troubleshooting

### Kafka Connection Issues
```powershell
# Check Kafka is running
docker-compose ps kafka

# Check Kafka topics
docker exec -it big-data-pipeline-kafka-1 kafka-topics --list --bootstrap-server localhost:9092
```

### Spark Memory Issues
```python
# Increase Spark memory in streaming_pipeline.py
.config("spark.driver.memory", "4g")
.config("spark.executor.memory", "4g")
```

### MinIO Connection Issues
```powershell
# Verify MinIO is accessible
curl http://localhost:9000/minio/health/live
```

## 🚀 Production Considerations

### Scalability
- **Kafka**: Increase partitions for parallel processing
- **Spark**: Use cluster mode (YARN, Kubernetes)
- **MinIO**: Use distributed MinIO or AWS S3

### Security
- Enable SSL/TLS for Kafka
- Use IAM roles for S3 access
- Implement authentication for dashboard

### Performance Tuning
- Adjust Spark batch intervals
- Optimize partition sizes
- Enable Spark adaptive query execution

## 📚 Technology Stack

- **Apache Spark 3.5**: Distributed data processing
- **Apache Kafka 7.5**: Message streaming
- **MinIO**: S3-compatible object storage
- **FastAPI**: Modern web framework
- **Plotly**: Interactive visualizations
- **Prometheus**: Metrics collection
- **Grafana**: Dashboards and alerting
- **Docker**: Containerization

## 🎓 Learning Outcomes

This project demonstrates:
- ✅ Real-time stream processing with Spark
- ✅ ETL pipeline design and implementation
- ✅ Distributed systems architecture
- ✅ Monitoring and observability
- ✅ Resilience patterns (retry, circuit breaker, DLQ)
- ✅ Data lake/warehouse patterns
- ✅ RESTful API design
- ✅ Infrastructure as code (Docker Compose)

## 📝 License

MIT License - feel free to use for learning and portfolio purposes.

## 🤝 Contributing

This is a portfolio project, but suggestions and improvements are welcome!

## 📧 Contact

Built by a Senior Software Engineer demonstrating expertise in:
- Big Data Engineering
- Platform Reliability Engineering
- Distributed Systems
- Real-time Analytics

---

**⚡ Quick Start Command:**
```powershell
# One-liner to start everything (after docker-compose up)
Start-Process powershell -ArgumentList "-NoExit", "-Command", "python src/producers/event_generator.py"
Start-Process powershell -ArgumentList "-NoExit", "-Command", "python src/api/app.py"