"""
Main entry point for the Redis Analytics Pipeline.
Orchestrates producers, consumers, and monitoring for high-throughput event processing.
"""

import asyncio
import signal
import sys
import time
from typing import List, Optional
import argparse

from .utils.config import get_config, setup_logging
from .utils.logger import get_logger, setup_logging
from .utils.metrics import get_metrics_manager
from .utils.redis_client import init_redis_client, close_redis_client
from .utils.bigquery_client import init_bigquery_client, close_bigquery_client
from .producers.event_producer import create_event_producer, BatchEventProducer
from .consumers.stream_consumer import create_stream_consumer, MultiStreamConsumer
from .utils.models import HealthCheck


class AnalyticsPipeline:
    """Main analytics pipeline orchestrator."""
    
    def __init__(self):
        """Initialize the analytics pipeline."""
        self.config = get_config()
        self.logger = get_logger("AnalyticsPipeline")
        self.metrics = get_metrics_manager()
        
        # Pipeline components
        self.producers: List[BatchEventProducer] = []
        self.consumers: List[MultiStreamConsumer] = []
        
        # Pipeline state
        self.is_running = False
        self.start_time = time.time()
        
        # Signal handling
        self.shutdown_event = asyncio.Event()
        
        self.logger.info("Analytics pipeline initialized")
    
    async def start(self, producer_count: int = 1, consumer_count: int = 4):
        """Start the analytics pipeline."""
        self.logger.info("Starting analytics pipeline", producer_count=producer_count, consumer_count=consumer_count)
        
        try:
            # Initialize connections
            await self._initialize_connections()
            
            # Start metrics server
            await self._start_metrics_server()
            
            # Start producers
            await self._start_producers(producer_count)
            
            # Start consumers
            await self._start_consumers(consumer_count)
            
            # Set up signal handlers
            self._setup_signal_handlers()
            
            # Mark as running
            self.is_running = True
            
            # Wait for shutdown signal
            await self.shutdown_event.wait()
            
        except Exception as e:
            self.logger.error("Failed to start pipeline", error=str(e))
            raise
        finally:
            await self.stop()
    
    async def stop(self):
        """Stop the analytics pipeline."""
        if not self.is_running:
            return
        
        self.logger.info("Stopping analytics pipeline")
        self.is_running = False
        
        try:
            # Stop producers
            await self._stop_producers()
            
            # Stop consumers
            await self._stop_consumers()
            
            # Close connections
            await self._close_connections()
            
            # Log final statistics
            await self._log_final_statistics()
            
        except Exception as e:
            self.logger.error("Error during pipeline shutdown", error=str(e))
    
    async def _initialize_connections(self):
        """Initialize Redis and BigQuery connections."""
        self.logger.info("Initializing connections")
        
        # Initialize Redis
        await init_redis_client()
        
        # Initialize BigQuery
        await init_bigquery_client()
        
        self.logger.info("Connections initialized successfully")
    
    async def _start_metrics_server(self):
        """Start the Prometheus metrics server."""
        try:
            self.metrics.start_metrics_server(
                port=self.config.monitoring.prometheus_port,
                addr="0.0.0.0"
            )
            self.logger.info("Metrics server started")
        except Exception as e:
            self.logger.error("Failed to start metrics server", error=str(e))
    
    async def _start_producers(self, producer_count: int):
        """Start event producers."""
        self.logger.info("Starting producers", count=producer_count)
        
        for i in range(producer_count):
            producer = create_event_producer(
                events_per_second=self.config.processing.num_workers * 100,  # Scale with workers
                use_batching=True
            )
            
            # Start producer in background
            task = asyncio.create_task(producer.start_production())
            self.producers.append(producer)
            
            self.logger.info(f"Started producer {i+1}/{producer_count}")
        
        self.logger.info("All producers started")
    
    async def _start_consumers(self, consumer_count: int):
        """Start stream consumers."""
        self.logger.info("Starting consumers", count=consumer_count)
        
        # Create consumer configurations
        consumer_configs = []
        for i in range(consumer_count):
            from .consumers.stream_consumer import ConsumerConfig
            
            config = ConsumerConfig(
                consumer_name=f"consumer-{i+1}",
                stream_name=self.config.redis.stream_name,
                consumer_group=self.config.redis.consumer_group,
                batch_size=self.config.redis.batch_size,
                enable_aggregation=True
            )
            consumer_configs.append(config)
        
        # Create multi-stream consumer
        multi_consumer = MultiStreamConsumer(consumer_configs)
        
        # Start consumer in background
        task = asyncio.create_task(multi_consumer.start_consuming())
        self.consumers.append(multi_consumer)
        
        self.logger.info("All consumers started")
    
    async def _stop_producers(self):
        """Stop all producers."""
        self.logger.info("Stopping producers")
        
        for producer in self.producers:
            try:
                await producer.stop_production()
            except Exception as e:
                self.logger.error("Error stopping producer", error=str(e))
        
        self.producers.clear()
        self.logger.info("All producers stopped")
    
    async def _stop_consumers(self):
        """Stop all consumers."""
        self.logger.info("Stopping consumers")
        
        for consumer in self.consumers:
            try:
                await consumer.stop_consuming()
            except Exception as e:
                self.logger.error("Error stopping consumer", error=str(e))
        
        self.consumers.clear()
        self.logger.info("All consumers stopped")
    
    async def _close_connections(self):
        """Close Redis and BigQuery connections."""
        self.logger.info("Closing connections")
        
        try:
            await close_redis_client()
            await close_bigquery_client()
            self.logger.info("Connections closed")
        except Exception as e:
            self.logger.error("Error closing connections", error=str(e))
    
    async def _log_final_statistics(self):
        """Log final pipeline statistics."""
        total_time = time.time() - self.start_time
        
        self.logger.info(
            "Pipeline shutdown completed",
            total_runtime_seconds=total_time,
            total_runtime_minutes=total_time / 60
        )
    
    def _setup_signal_handlers(self):
        """Set up signal handlers for graceful shutdown."""
        def signal_handler(signum, frame):
            self.logger.info(f"Received signal {signum}, initiating shutdown")
            self.shutdown_event.set()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
    
    async def get_health_status(self) -> HealthCheck:
        """Get health status of the pipeline."""
        try:
            # Check Redis health
            redis_client = get_redis_client()
            redis_healthy = await redis_client.health_check()
            
            # Check BigQuery health
            bigquery_client = get_bigquery_client()
            bigquery_healthy = await bigquery_client.health_check()
            
            # Calculate uptime
            uptime = time.time() - self.start_time
            
            # Determine overall status
            overall_healthy = redis_healthy and bigquery_healthy and self.is_running
            
            return HealthCheck(
                status="healthy" if overall_healthy else "unhealthy",
                version=self.config.service_version,
                uptime=uptime,
                components={
                    "redis": {
                        "status": "healthy" if redis_healthy else "unhealthy",
                        "connection": redis_client.is_healthy
                    },
                    "bigquery": {
                        "status": "healthy" if bigquery_healthy else "unhealthy",
                        "connection": bigquery_client.is_healthy
                    },
                    "pipeline": {
                        "status": "running" if self.is_running else "stopped",
                        "producers": len(self.producers),
                        "consumers": len(self.consumers)
                    }
                }
            )
            
        except Exception as e:
            self.logger.error("Health check failed", error=str(e))
            return HealthCheck(
                status="unhealthy",
                version=self.config.service_version,
                uptime=time.time() - self.start_time,
                components={"error": str(e)}
            )


async def run_pipeline(
    producer_count: int = 1,
    consumer_count: int = 4,
    duration_minutes: Optional[int] = None
):
    """Run the analytics pipeline with specified parameters."""
    pipeline = AnalyticsPipeline()
    
    try:
        if duration_minutes:
            # Run for specified duration
            await asyncio.wait_for(
                pipeline.start(producer_count, consumer_count),
                timeout=duration_minutes * 60
            )
        else:
            # Run indefinitely
            await pipeline.start(producer_count, consumer_count)
            
    except asyncio.TimeoutError:
        pipeline.logger.info(f"Pipeline completed after {duration_minutes} minutes")
    except KeyboardInterrupt:
        pipeline.logger.info("Pipeline interrupted by user")
    except Exception as e:
        pipeline.logger.error("Pipeline failed", error=str(e))
        raise


def main():
    """Main entry point with command line argument parsing."""
    parser = argparse.ArgumentParser(description="Redis Analytics Pipeline")
    parser.add_argument(
        "--producers", "-p",
        type=int,
        default=1,
        help="Number of event producers (default: 1)"
    )
    parser.add_argument(
        "--consumers", "-c",
        type=int,
        default=4,
        help="Number of stream consumers (default: 4)"
    )
    parser.add_argument(
        "--duration", "-d",
        type=int,
        help="Run duration in minutes (default: run indefinitely)"
    )
    parser.add_argument(
        "--log-level", "-l",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Log level (default: INFO)"
    )
    parser.add_argument(
        "--config-file",
        help="Path to configuration file"
    )
    
    args = parser.parse_args()
    
    # Setup logging
    setup_logging(
        log_level=args.log_level,
        service_name=get_config().service_name,
        service_version=get_config().service_version,
        environment=get_config().environment
    )
    
    logger = get_logger("main")
    logger.info("Starting Redis Analytics Pipeline", args=vars(args))
    
    try:
        # Run the pipeline
        asyncio.run(run_pipeline(
            producer_count=args.producers,
            consumer_count=args.consumers,
            duration_minutes=args.duration
        ))
        
        logger.info("Pipeline completed successfully")
        
    except Exception as e:
        logger.error("Pipeline failed", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main() 