"""
Resilience Utilities - Retry logic, dead-letter queue handling, circuit breaker
"""
import time
import logging
from typing import Callable, Any, Optional, Dict
from functools import wraps
from kafka import KafkaProducer
import json
from datetime import datetime
from enum import Enum

logger = logging.getLogger(__name__)


class CircuitState(Enum):
    """Circuit breaker states"""
    CLOSED = "closed"  # Normal operation
    OPEN = "open"  # Failing, reject requests
    HALF_OPEN = "half_open"  # Testing if service recovered


class RetryStrategy:
    """Configurable retry strategy with exponential backoff"""
    
    def __init__(self, max_attempts: int = 3, backoff_factor: float = 2.0, 
                 max_backoff: float = 60.0):
        self.max_attempts = max_attempts
        self.backoff_factor = backoff_factor
        self.max_backoff = max_backoff
    
    def execute(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with retry logic"""
        attempt = 0
        last_exception = None
        
        while attempt < self.max_attempts:
            try:
                return func(*args, **kwargs)
            except Exception as e:
                attempt += 1
                last_exception = e
                
                if attempt >= self.max_attempts:
                    logger.error(
                        f"Failed after {attempt} attempts: {str(e)}"
                    )
                    raise
                
                # Calculate backoff delay
                delay = min(
                    self.backoff_factor ** attempt,
                    self.max_backoff
                )
                
                logger.warning(
                    f"Attempt {attempt} failed: {str(e)}. "
                    f"Retrying in {delay:.2f}s..."
                )
                time.sleep(delay)
        
        raise last_exception


def with_retry(max_attempts: int = 3, backoff_factor: float = 2.0, 
               max_backoff: float = 60.0):
    """Decorator for adding retry logic to functions"""
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            strategy = RetryStrategy(max_attempts, backoff_factor, max_backoff)
            return strategy.execute(func, *args, **kwargs)
        return wrapper
    return decorator


class CircuitBreaker:
    """
    Circuit breaker pattern implementation
    Prevents cascading failures by stopping calls to failing services
    """
    
    def __init__(self, failure_threshold: int = 5, timeout: float = 60.0, 
                 half_open_attempts: int = 1):
        self.failure_threshold = failure_threshold
        self.timeout = timeout
        self.half_open_attempts = half_open_attempts
        
        self.failure_count = 0
        self.last_failure_time = None
        self.state = CircuitState.CLOSED
        self.half_open_success_count = 0
    
    def call(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function through circuit breaker"""
        if self.state == CircuitState.OPEN:
            if self._should_attempt_reset():
                self.state = CircuitState.HALF_OPEN
                logger.info("Circuit breaker entering HALF_OPEN state")
            else:
                raise Exception(
                    f"Circuit breaker is OPEN. Service unavailable. "
                    f"Will retry after {self.timeout}s"
                )
        
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise
    
    def _should_attempt_reset(self) -> bool:
        """Check if enough time has passed to attempt reset"""
        if self.last_failure_time is None:
            return True
        
        elapsed = time.time() - self.last_failure_time
        return elapsed >= self.timeout
    
    def _on_success(self):
        """Handle successful call"""
        if self.state == CircuitState.HALF_OPEN:
            self.half_open_success_count += 1
            if self.half_open_success_count >= self.half_open_attempts:
                logger.info("Circuit breaker closing - service recovered")
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.half_open_success_count = 0
        elif self.state == CircuitState.CLOSED:
            self.failure_count = 0
    
    def _on_failure(self):
        """Handle failed call"""
        self.failure_count += 1
        self.last_failure_time = time.time()
        
        if self.state == CircuitState.HALF_OPEN:
            logger.warning("Circuit breaker opening - service still failing")
            self.state = CircuitState.OPEN
            self.half_open_success_count = 0
        elif self.failure_count >= self.failure_threshold:
            logger.error(
                f"Circuit breaker opening - {self.failure_count} failures"
            )
            self.state = CircuitState.OPEN


class DeadLetterQueue:
    """
    Dead Letter Queue for handling failed messages
    Stores messages that cannot be processed for later analysis
    """
    
    def __init__(self, kafka_bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all'
        )
        self.failed_count = 0
    
    def send(self, original_message: Dict, error: Exception, 
             context: Optional[Dict] = None):
        """Send failed message to DLQ"""
        dlq_message = {
            "original_message": original_message,
            "error": str(error),
            "error_type": type(error).__name__,
            "timestamp": datetime.now().isoformat(),
            "context": context or {}
        }
        
        try:
            self.producer.send(self.topic, value=dlq_message)
            self.producer.flush()
            self.failed_count += 1
            logger.warning(
                f"Sent message to DLQ. Total failed: {self.failed_count}"
            )
        except Exception as e:
            logger.error(f"Failed to send to DLQ: {e}")
    
    def close(self):
        """Close producer"""
        self.producer.close()


class HealthCheck:
    """Track component health status"""
    
    def __init__(self):
        self.components = {}
    
    def register(self, component_name: str, check_func: Callable[[], bool]):
        """Register a health check for a component"""
        self.components[component_name] = check_func
    
    def check_all(self) -> Dict[str, bool]:
        """Check health of all registered components"""
        results = {}
        for name, check_func in self.components.items():
            try:
                results[name] = check_func()
            except Exception as e:
                logger.error(f"Health check failed for {name}: {e}")
                results[name] = False
        return results
    
    def is_healthy(self) -> bool:
        """Check if all components are healthy"""
        return all(self.check_all().values())


def graceful_shutdown(cleanup_funcs: list):
    """
    Handle graceful shutdown
    
    Args:
        cleanup_funcs: List of cleanup functions to call on shutdown
    """
    import signal
    import sys
    
    def signal_handler(sig, frame):
        logger.info("Shutting down gracefully...")
        for func in cleanup_funcs:
            try:
                func()
            except Exception as e:
                logger.error(f"Error during cleanup: {e}")
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
