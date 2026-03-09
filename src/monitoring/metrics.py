"""
Metrics Collection and Monitoring
Tracks pipeline health, performance, and data quality metrics
"""
import time
from typing import Dict, List, Optional
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from collections import defaultdict, deque
import threading
import logging
from prometheus_client import Counter, Gauge, Histogram, Summary, generate_latest

logger = logging.getLogger(__name__)


@dataclass
class PipelineMetrics:
    """Container for pipeline metrics"""
    timestamp: str
    events_processed: int
    events_failed: int
    processing_latency_ms: float
    throughput_eps: float  # events per second
    kafka_lag: int
    active_streams: int
    cpu_usage_percent: float
    memory_usage_mb: float
    error_rate: float


class MetricsCollector:
    """
    Collects and aggregates metrics for the data pipeline
    Thread-safe implementation with Prometheus integration
    """
    
    def __init__(self, window_size: int = 300):
        """
        Args:
            window_size: Time window in seconds for rate calculations
        """
        self.window_size = window_size
        self.lock = threading.Lock()
        
        # Time-series data structures
        self.event_timestamps = deque(maxlen=10000)
        self.error_timestamps = deque(maxlen=1000)
        self.latency_samples = deque(maxlen=1000)
        
        # Counters
        self.total_events_processed = 0
        self.total_events_failed = 0
        self.events_by_type = defaultdict(int)
        self.errors_by_type = defaultdict(int)
        
        # State
        self.start_time = time.time()
        self.last_metrics_time = time.time()
        self.kafka_lag = 0
        self.active_streams = 0
        
        # Prometheus metrics
        self._init_prometheus_metrics()
    
    def _init_prometheus_metrics(self):
        """Initialize Prometheus metrics"""
        # Counters
        self.prom_events_total = Counter(
            'pipeline_events_total',
            'Total number of events processed',
            ['event_type', 'status']
        )
        
        self.prom_errors_total = Counter(
            'pipeline_errors_total',
            'Total number of errors',
            ['error_type']
        )
        
        # Gauges
        self.prom_kafka_lag = Gauge(
            'pipeline_kafka_lag',
            'Current Kafka consumer lag'
        )
        
        self.prom_active_streams = Gauge(
            'pipeline_active_streams',
            'Number of active streaming queries'
        )
        
        self.prom_throughput = Gauge(
            'pipeline_throughput_eps',
            'Current throughput in events per second'
        )
        
        # Histograms
        self.prom_latency = Histogram(
            'pipeline_latency_seconds',
            'Event processing latency',
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
        )
        
        # Summary
        self.prom_batch_size = Summary(
            'pipeline_batch_size',
            'Size of processing batches'
        )
    
    def record_event(self, event_type: str = "default", success: bool = True,
                    latency_ms: Optional[float] = None):
        """Record a processed event"""
        with self.lock:
            current_time = time.time()
            
            if success:
                self.total_events_processed += 1
                self.event_timestamps.append(current_time)
                self.events_by_type[event_type] += 1
                self.prom_events_total.labels(
                    event_type=event_type, 
                    status='success'
                ).inc()
            else:
                self.total_events_failed += 1
                self.error_timestamps.append(current_time)
                self.errors_by_type[event_type] += 1
                self.prom_events_total.labels(
                    event_type=event_type, 
                    status='failed'
                ).inc()
            
            if latency_ms is not None:
                self.latency_samples.append(latency_ms)
                self.prom_latency.observe(latency_ms / 1000.0)
    
    def record_error(self, error_type: str):
        """Record an error"""
        with self.lock:
            self.errors_by_type[error_type] += 1
            self.prom_errors_total.labels(error_type=error_type).inc()
    
    def update_kafka_lag(self, lag: int):
        """Update Kafka consumer lag"""
        with self.lock:
            self.kafka_lag = lag
            self.prom_kafka_lag.set(lag)
    
    def update_active_streams(self, count: int):
        """Update number of active streaming queries"""
        with self.lock:
            self.active_streams = count
            self.prom_active_streams.set(count)
    
    def record_batch(self, batch_size: int):
        """Record processing batch size"""
        self.prom_batch_size.observe(batch_size)
    
    def get_throughput(self) -> float:
        """Calculate current throughput (events per second)"""
        with self.lock:
            cutoff_time = time.time() - self.window_size
            recent_events = [t for t in self.event_timestamps if t > cutoff_time]
            
            if not recent_events:
                return 0.0
            
            duration = time.time() - min(recent_events)
            if duration == 0:
                return 0.0
            
            throughput = len(recent_events) / duration
            self.prom_throughput.set(throughput)
            return throughput
    
    def get_error_rate(self) -> float:
        """Calculate error rate (errors per second)"""
        with self.lock:
            cutoff_time = time.time() - self.window_size
            recent_errors = [t for t in self.error_timestamps if t > cutoff_time]
            
            if not recent_errors:
                return 0.0
            
            duration = min(self.window_size, time.time() - self.start_time)
            return len(recent_errors) / duration if duration > 0 else 0.0
    
    def get_avg_latency(self) -> float:
        """Calculate average processing latency"""
        with self.lock:
            if not self.latency_samples:
                return 0.0
            return sum(self.latency_samples) / len(self.latency_samples)
    
    def get_p95_latency(self) -> float:
        """Calculate 95th percentile latency"""
        with self.lock:
            if not self.latency_samples:
                return 0.0
            sorted_samples = sorted(self.latency_samples)
            index = int(len(sorted_samples) * 0.95)
            return sorted_samples[index] if index < len(sorted_samples) else 0.0
    
    def get_current_metrics(self) -> PipelineMetrics:
        """Get current metrics snapshot"""
        import psutil
        
        with self.lock:
            return PipelineMetrics(
                timestamp=datetime.now().isoformat(),
                events_processed=self.total_events_processed,
                events_failed=self.total_events_failed,
                processing_latency_ms=self.get_avg_latency(),
                throughput_eps=self.get_throughput(),
                kafka_lag=self.kafka_lag,
                active_streams=self.active_streams,
                cpu_usage_percent=psutil.cpu_percent(interval=0.1),
                memory_usage_mb=psutil.Process().memory_info().rss / 1024 / 1024,
                error_rate=self.get_error_rate()
            )
    
    def get_metrics_summary(self) -> Dict:
        """Get comprehensive metrics summary"""
        metrics = self.get_current_metrics()
        
        with self.lock:
            uptime = time.time() - self.start_time
            
            return {
                "current": asdict(metrics),
                "uptime_seconds": uptime,
                "total_events": self.total_events_processed,
                "total_errors": self.total_events_failed,
                "events_by_type": dict(self.events_by_type),
                "errors_by_type": dict(self.errors_by_type),
                "latency": {
                    "avg_ms": self.get_avg_latency(),
                    "p95_ms": self.get_p95_latency(),
                },
                "health": {
                    "is_healthy": self.is_healthy(),
                    "kafka_lag_ok": self.kafka_lag < 10000,
                    "error_rate_ok": self.get_error_rate() < 1.0,
                    "throughput_ok": self.get_throughput() > 0
                }
            }
    
    def is_healthy(self) -> bool:
        """Check if pipeline is healthy"""
        error_rate = self.get_error_rate()
        throughput = self.get_throughput()
        
        # Health criteria
        healthy = (
            self.kafka_lag < 50000 and  # Lag under 50k events
            error_rate < 5.0 and  # Less than 5 errors per second
            (throughput > 0 or (time.time() - self.start_time) < 60)  # Allow startup time
        )
        
        return healthy
    
    def export_prometheus(self) -> bytes:
        """Export metrics in Prometheus format"""
        return generate_latest()
    
    def reset(self):
        """Reset all metrics"""
        with self.lock:
            self.event_timestamps.clear()
            self.error_timestamps.clear()
            self.latency_samples.clear()
            self.total_events_processed = 0
            self.total_events_failed = 0
            self.events_by_type.clear()
            self.errors_by_type.clear()
            self.start_time = time.time()
            logger.info("Metrics reset")


class AlertManager:
    """Manages alerts based on metric thresholds"""
    
    def __init__(self, metrics_collector: MetricsCollector):
        self.metrics = metrics_collector
        self.alerts = []
        self.alert_cooldown = {}  # Prevent alert spam
        self.cooldown_period = 300  # 5 minutes
    
    def check_alerts(self) -> List[Dict]:
        """Check for alert conditions"""
        current_time = time.time()
        new_alerts = []
        
        # High error rate
        error_rate = self.metrics.get_error_rate()
        if error_rate > 10.0:
            alert = self._create_alert(
                "high_error_rate",
                "critical",
                f"High error rate: {error_rate:.2f} errors/sec"
            )
            if alert:
                new_alerts.append(alert)
        
        # High Kafka lag
        if self.metrics.kafka_lag > 100000:
            alert = self._create_alert(
                "high_kafka_lag",
                "warning",
                f"High Kafka lag: {self.metrics.kafka_lag} events"
            )
            if alert:
                new_alerts.append(alert)
        
        # Low throughput
        throughput = self.metrics.get_throughput()
        uptime = time.time() - self.metrics.start_time
        if throughput < 1.0 and uptime > 60:  # After startup
            alert = self._create_alert(
                "low_throughput",
                "warning",
                f"Low throughput: {throughput:.2f} events/sec"
            )
            if alert:
                new_alerts.append(alert)
        
        self.alerts.extend(new_alerts)
        return new_alerts
    
    def _create_alert(self, alert_id: str, severity: str, message: str) -> Optional[Dict]:
        """Create alert if not in cooldown"""
        current_time = time.time()
        
        # Check cooldown
        if alert_id in self.alert_cooldown:
            if current_time - self.alert_cooldown[alert_id] < self.cooldown_period:
                return None
        
        self.alert_cooldown[alert_id] = current_time
        
        return {
            "id": alert_id,
            "severity": severity,
            "message": message,
            "timestamp": datetime.now().isoformat()
        }
    
    def get_active_alerts(self) -> List[Dict]:
        """Get alerts from last hour"""
        cutoff = datetime.now() - timedelta(hours=1)
        return [
            a for a in self.alerts 
            if datetime.fromisoformat(a['timestamp']) > cutoff
        ]


# Global metrics collector instance
_global_metrics = None


def get_metrics_collector() -> MetricsCollector:
    """Get or create global metrics collector"""
    global _global_metrics
    if _global_metrics is None:
        _global_metrics = MetricsCollector()
    return _global_metrics
