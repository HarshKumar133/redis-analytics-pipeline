"""
Prometheus metrics for the Redis Analytics Pipeline.
Provides comprehensive monitoring of throughput, latency, errors, and system health.
"""

import time
from typing import Dict, Any, Optional
from functools import wraps
from prometheus_client import (
    Counter, Gauge, Histogram, Summary, generate_latest,
    CONTENT_TYPE_LATEST, CollectorRegistry, multiprocess
)
from prometheus_client.exposition import start_http_server

from .logger import get_logger, LoggerMixin


class MetricsManager(LoggerMixin):
    """Manages Prometheus metrics for the analytics pipeline."""
    
    def __init__(self, registry: Optional[CollectorRegistry] = None):
        """Initialize metrics manager with custom registry if provided."""
        self.registry = registry or CollectorRegistry()
        self.logger.info("Metrics manager initialized")
        
        # Initialize metrics
        self._init_metrics()
    
    def _init_metrics(self):
        """Initialize all Prometheus metrics."""
        
        # Throughput metrics
        self.events_processed_total = Counter(
            'events_processed_total',
            'Total number of events processed',
            ['stream_name', 'consumer_name', 'status'],
            registry=self.registry
        )
        
        self.events_per_second = Gauge(
            'events_per_second',
            'Events processed per second',
            ['stream_name', 'consumer_name'],
            registry=self.registry
        )
        
        # Latency metrics
        self.processing_duration_seconds = Histogram(
            'processing_duration_seconds',
            'Time spent processing events',
            ['stream_name', 'consumer_name', 'operation'],
            buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0],
            registry=self.registry
        )
        
        self.redis_operation_duration_seconds = Histogram(
            'redis_operation_duration_seconds',
            'Time spent on Redis operations',
            ['operation', 'status'],
            buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0],
            registry=self.registry
        )
        
        self.bigquery_operation_duration_seconds = Histogram(
            'bigquery_operation_duration_seconds',
            'Time spent on BigQuery operations',
            ['operation', 'status'],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0],
            registry=self.registry
        )
        
        # Error metrics
        self.errors_total = Counter(
            'errors_total',
            'Total number of errors',
            ['component', 'error_type', 'stream_name'],
            registry=self.registry
        )
        
        # Queue metrics
        self.queue_size = Gauge(
            'queue_size',
            'Current size of processing queue',
            ['stream_name', 'consumer_name'],
            registry=self.registry
        )
        
        self.queue_latency_seconds = Histogram(
            'queue_latency_seconds',
            'Time events spend in queue',
            ['stream_name', 'consumer_name'],
            buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0],
            registry=self.registry
        )
        
        # System metrics
        self.memory_usage_bytes = Gauge(
            'memory_usage_bytes',
            'Current memory usage in bytes',
            ['component'],
            registry=self.registry
        )
        
        self.cpu_usage_percent = Gauge(
            'cpu_usage_percent',
            'Current CPU usage percentage',
            ['component'],
            registry=self.registry
        )
        
        # Batch processing metrics
        self.batch_size = Histogram(
            'batch_size',
            'Size of processed batches',
            ['stream_name', 'consumer_name'],
            buckets=[1, 10, 50, 100, 500, 1000, 5000],
            registry=self.registry
        )
        
        self.batch_processing_duration_seconds = Histogram(
            'batch_processing_duration_seconds',
            'Time spent processing batches',
            ['stream_name', 'consumer_name'],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0],
            registry=self.registry
        )
        
        # Health check metrics
        self.health_check_status = Gauge(
            'health_check_status',
            'Health check status (1 = healthy, 0 = unhealthy)',
            ['component', 'check_type'],
            registry=self.registry
        )
        
        # Connection metrics
        self.redis_connections_active = Gauge(
            'redis_connections_active',
            'Number of active Redis connections',
            registry=self.registry
        )
        
        self.bigquery_connections_active = Gauge(
            'bigquery_connections_active',
            'Number of active BigQuery connections',
            registry=self.registry
        )
        
        self.logger.info("All metrics initialized")
    
    def record_event_processed(self, stream_name: str, consumer_name: str, status: str = "success"):
        """Record a processed event."""
        self.events_processed_total.labels(
            stream_name=stream_name,
            consumer_name=consumer_name,
            status=status
        ).inc()
    
    def record_processing_duration(self, stream_name: str, consumer_name: str, operation: str, duration: float):
        """Record processing duration."""
        self.processing_duration_seconds.labels(
            stream_name=stream_name,
            consumer_name=consumer_name,
            operation=operation
        ).observe(duration)
    
    def record_redis_operation(self, operation: str, duration: float, status: str = "success"):
        """Record Redis operation duration."""
        self.redis_operation_duration_seconds.labels(
            operation=operation,
            status=status
        ).observe(duration)
    
    def record_bigquery_operation(self, operation: str, duration: float, status: str = "success"):
        """Record BigQuery operation duration."""
        self.bigquery_operation_duration_seconds.labels(
            operation=operation,
            status=status
        ).observe(duration)
    
    def record_error(self, component: str, error_type: str, stream_name: str = "unknown"):
        """Record an error occurrence."""
        self.errors_total.labels(
            component=component,
            error_type=error_type,
            stream_name=stream_name
        ).inc()
    
    def set_queue_size(self, stream_name: str, consumer_name: str, size: int):
        """Set current queue size."""
        self.queue_size.labels(
            stream_name=stream_name,
            consumer_name=consumer_name
        ).set(size)
    
    def record_queue_latency(self, stream_name: str, consumer_name: str, latency: float):
        """Record queue latency."""
        self.queue_latency_seconds.labels(
            stream_name=stream_name,
            consumer_name=consumer_name
        ).observe(latency)
    
    def set_memory_usage(self, component: str, bytes_used: int):
        """Set memory usage for a component."""
        self.memory_usage_bytes.labels(component=component).set(bytes_used)
    
    def set_cpu_usage(self, component: str, percent: float):
        """Set CPU usage for a component."""
        self.cpu_usage_percent.labels(component=component).set(percent)
    
    def record_batch_metrics(self, stream_name: str, consumer_name: str, batch_size: int, duration: float):
        """Record batch processing metrics."""
        self.batch_size.labels(
            stream_name=stream_name,
            consumer_name=consumer_name
        ).observe(batch_size)
        
        self.batch_processing_duration_seconds.labels(
            stream_name=stream_name,
            consumer_name=consumer_name
        ).observe(duration)
    
    def set_health_status(self, component: str, check_type: str, is_healthy: bool):
        """Set health check status."""
        self.health_check_status.labels(
            component=component,
            check_type=check_type
        ).set(1 if is_healthy else 0)
    
    def set_redis_connections(self, count: int):
        """Set number of active Redis connections."""
        self.redis_connections_active.set(count)
    
    def set_bigquery_connections(self, count: int):
        """Set number of active BigQuery connections."""
        self.bigquery_connections_active.set(count)
    
    def get_metrics(self) -> str:
        """Get metrics in Prometheus format."""
        return generate_latest(self.registry)
    
    def start_metrics_server(self, port: int = 8000, addr: str = "0.0.0.0"):
        """Start HTTP server to expose metrics."""
        try:
            start_http_server(port, addr, registry=self.registry)
            self.logger.info(f"Metrics server started on {addr}:{port}")
        except Exception as e:
            self.logger.error(f"Failed to start metrics server: {e}")


# Global metrics manager instance
_metrics_manager: Optional[MetricsManager] = None


def get_metrics_manager() -> MetricsManager:
    """Get the global metrics manager instance."""
    global _metrics_manager
    if _metrics_manager is None:
        _metrics_manager = MetricsManager()
    return _metrics_manager


def metrics_decorator(operation: str, component: str = "general"):
    """Decorator to automatically record metrics for function calls."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            metrics = get_metrics_manager()
            start_time = time.time()
            
            try:
                result = func(*args, **kwargs)
                duration = time.time() - start_time
                
                # Record success metrics
                if component == "redis":
                    metrics.record_redis_operation(operation, duration, "success")
                elif component == "bigquery":
                    metrics.record_bigquery_operation(operation, duration, "success")
                else:
                    metrics.record_processing_duration("unknown", "unknown", operation, duration)
                
                return result
            except Exception as e:
                duration = time.time() - start_time
                
                # Record error metrics
                metrics.record_error(component, type(e).__name__, "unknown")
                
                if component == "redis":
                    metrics.record_redis_operation(operation, duration, "error")
                elif component == "bigquery":
                    metrics.record_bigquery_operation(operation, duration, "error")
                else:
                    metrics.record_processing_duration("unknown", "unknown", operation, duration)
                
                raise
        
        return wrapper
    return decorator


class MetricsMiddleware:
    """Middleware for FastAPI to automatically record request metrics."""
    
    def __init__(self, app):
        self.app = app
        self.metrics = get_metrics_manager()
    
    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            start_time = time.time()
            path = scope.get("path", "unknown")
            method = scope.get("method", "unknown")
            
            try:
                await self.app(scope, receive, send)
                duration = time.time() - start_time
                
                # Record successful request
                self.metrics.record_processing_duration(
                    "api", "fastapi", f"{method}_{path}"
                ).observe(duration)
                
            except Exception as e:
                duration = time.time() - start_time
                
                # Record failed request
                self.metrics.record_error("api", type(e).__name__, path)
                self.metrics.record_processing_duration(
                    "api", "fastapi", f"{method}_{path}_error"
                ).observe(duration)
                
                raise
        else:
            await self.app(scope, receive, send) 