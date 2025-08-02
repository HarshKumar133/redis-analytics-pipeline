"""
High-performance Redis Stream consumer for the analytics pipeline.
Processes events with NumPy aggregation and stores results in BigQuery.
"""

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional, AsyncGenerator
from dataclasses import dataclass
import uuid

import numpy as np
import pandas as pd

from ..utils.redis_client import get_redis_client
from ..utils.bigquery_client import get_bigquery_client
from ..utils.models import (
    BaseEvent, ProcessedEvent, EventMetadata, EventStatus, validate_event_data,
    EventType, BatchEvent
)
from ..utils.logger import get_logger, LoggerMixin
from ..utils.metrics import get_metrics_manager
from ..utils.config import get_config


@dataclass
class ConsumerConfig:
    """Configuration for stream consumer."""
    consumer_name: str
    stream_name: str
    consumer_group: str
    batch_size: int = 100
    poll_timeout: int = 1000
    max_retries: int = 3
    retry_delay: float = 1.0
    processing_timeout: float = 30.0
    enable_aggregation: bool = True
    aggregation_window: int = 60  # seconds


class StreamConsumer(LoggerMixin):
    """High-performance Redis Stream consumer with NumPy aggregation."""
    
    def __init__(self, config: ConsumerConfig):
        """Initialize stream consumer."""
        self.config = config
        self.redis_client = get_redis_client()
        self.bigquery_client = get_bigquery_client()
        self.metrics = get_metrics_manager()
        
        # Processing state
        self.is_running = False
        self.processed_events = 0
        self.failed_events = 0
        self.start_time = time.time()
        
        # Aggregation state
        self.aggregation_buffer = []
        self.last_aggregation_time = time.time()
        
        # Performance tracking
        self.processing_times = []
        self.batch_sizes = []
        
        self.logger.info("Stream consumer initialized", config=config)
    
    async def start_consuming(self):
        """Start consuming events from Redis Stream."""
        self.is_running = True
        self.logger.info("Starting stream consumer", consumer_name=self.config.consumer_name)
        
        try:
            while self.is_running:
                await self._consume_batch()
                
        except Exception as e:
            self.logger.error("Stream consumer failed", error=str(e))
            raise
        finally:
            await self._finalize_consumption()
    
    async def stop_consuming(self):
        """Stop consuming events."""
        self.is_running = False
        self.logger.info("Stopping stream consumer", consumer_name=self.config.consumer_name)
    
    async def _consume_batch(self):
        """Consume a batch of events from the stream."""
        try:
            # Read messages from stream
            messages = await self.redis_client.read_stream(
                stream_name=self.config.stream_name,
                consumer_group=self.config.consumer_group,
                consumer_name=self.config.consumer_name,
                count=self.config.batch_size,
                block=self.config.poll_timeout
            )
            
            if not messages:
                return
            
            # Process messages
            batch_start_time = time.time()
            processed_messages = []
            
            for stream_name, message_list in messages:
                for message_id, fields in message_list:
                    try:
                        # Process single message
                        success = await self._process_message(message_id, fields)
                        if success:
                            processed_messages.append(message_id)
                            self.processed_events += 1
                        else:
                            self.failed_events += 1
                            
                    except Exception as e:
                        self.logger.error(
                            "Failed to process message",
                            message_id=message_id,
                            error=str(e)
                        )
                        self.failed_events += 1
                        self.metrics.record_error(
                            "consumer", "message_processing_error", self.config.stream_name
                        )
            
            # Acknowledge processed messages
            if processed_messages:
                await self._acknowledge_messages(processed_messages)
                
                # Record batch metrics
                batch_duration = time.time() - batch_start_time
                self.metrics.record_batch_metrics(
                    self.config.stream_name,
                    self.config.consumer_name,
                    len(processed_messages),
                    batch_duration
                )
                
                self.logger.info(
                    "Processed batch",
                    batch_size=len(processed_messages),
                    duration=batch_duration,
                    total_processed=self.processed_events
                )
            
            # Perform aggregation if enabled
            if self.config.enable_aggregation:
                await self._check_aggregation()
                
        except Exception as e:
            self.logger.error("Failed to consume batch", error=str(e))
            self.metrics.record_error("consumer", "batch_consumption_error", self.config.stream_name)
            await asyncio.sleep(self.config.retry_delay)
    
    async def _process_message(self, message_id: str, fields: Dict[str, str]) -> bool:
        """Process a single message from the stream."""
        try:
            # Parse event data
            event_data = self._parse_message_fields(fields)
            if not event_data:
                return False
            
            # Validate and create event
            event = validate_event_data(event_data)
            
            # Create processed event
            processed_event = ProcessedEvent(
                event=event,
                metadata=EventMetadata(
                    source="stream_consumer",
                    version="1.0.0",
                    environment=get_config().environment,
                    timestamp=datetime.now(timezone.utc),
                    correlation_id=event_data.get("metadata", {}).get("correlation_id")
                ),
                status=EventStatus.PROCESSING
            )
            
            # Process event
            start_time = time.time()
            success = await self._process_event(processed_event)
            processing_time = time.time() - start_time
            
            # Record processing metrics
            self.metrics.record_processing_duration(
                self.config.stream_name,
                self.config.consumer_name,
                "event_processing",
                processing_time
            )
            
            if success:
                processed_event.status = EventStatus.COMPLETED
                self.metrics.record_event_processed(
                    self.config.stream_name,
                    self.config.consumer_name,
                    "success"
                )
            else:
                processed_event.status = EventStatus.FAILED
                self.metrics.record_event_processed(
                    self.config.stream_name,
                    self.config.consumer_name,
                    "failed"
                )
            
            # Add to aggregation buffer
            if self.config.enable_aggregation:
                self.aggregation_buffer.append(processed_event)
            
            return success
            
        except Exception as e:
            self.logger.error("Failed to process message", message_id=message_id, error=str(e))
            self.metrics.record_error("consumer", "event_processing_error", self.config.stream_name)
            return False
    
    def _parse_message_fields(self, fields: Dict[str, str]) -> Optional[Dict[str, Any]]:
        """Parse message fields into event data."""
        try:
            # Find event data field
            event_data_str = None
            for key, value in fields.items():
                if key.startswith("event_") or key in ["data", "payload"]:
                    event_data_str = value
                    break
            
            if not event_data_str:
                return None
            
            # Parse JSON
            event_data = json.loads(event_data_str)
            return event_data
            
        except (json.JSONDecodeError, KeyError) as e:
            self.logger.error("Failed to parse message fields", error=str(e))
            return None
    
    async def _process_event(self, processed_event: ProcessedEvent) -> bool:
        """Process a single event."""
        try:
            # Store event in BigQuery
            event_dict = processed_event.event.dict()
            event_dict["metadata"] = processed_event.metadata.dict()
            event_dict["processing_timestamp"] = processed_event.processing_timestamp.isoformat()
            event_dict["status"] = processed_event.status.value
            
            success = await self.bigquery_client.add_to_batch(event_dict)
            
            if not success:
                self.logger.error("Failed to store event in BigQuery", event_id=processed_event.event.event_id)
                return False
            
            return True
            
        except Exception as e:
            self.logger.error("Failed to process event", event_id=processed_event.event.event_id, error=str(e))
            return False
    
    async def _acknowledge_messages(self, message_ids: List[str]):
        """Acknowledge processed messages."""
        try:
            for message_id in message_ids:
                await self.redis_client.acknowledge_message(
                    stream_name=self.config.stream_name,
                    consumer_group=self.config.consumer_group,
                    message_id=message_id
                )
        except Exception as e:
            self.logger.error("Failed to acknowledge messages", error=str(e))
            self.metrics.record_error("consumer", "acknowledgment_error", self.config.stream_name)
    
    async def _check_aggregation(self):
        """Check if it's time to perform aggregation."""
        current_time = time.time()
        
        if (len(self.aggregation_buffer) > 0 and 
            current_time - self.last_aggregation_time >= self.config.aggregation_window):
            
            await self._perform_aggregation()
            self.last_aggregation_time = current_time
    
    async def _perform_aggregation(self):
        """Perform NumPy-based aggregation on buffered events."""
        if not self.aggregation_buffer:
            return
        
        try:
            start_time = time.time()
            
            # Convert events to DataFrame for easier processing
            events_data = []
            for processed_event in self.aggregation_buffer:
                event_dict = processed_event.event.dict()
                event_dict["processing_timestamp"] = processed_event.processing_timestamp.isoformat()
                events_data.append(event_dict)
            
            df = pd.DataFrame(events_data)
            
            # Perform aggregations
            aggregations = await self._calculate_aggregations(df)
            
            # Store aggregations in BigQuery
            for aggregation in aggregations:
                await self.bigquery_client.add_to_batch(aggregation)
            
            # Clear buffer
            self.aggregation_buffer.clear()
            
            duration = time.time() - start_time
            self.logger.info(
                "Performed aggregation",
                event_count=len(events_data),
                aggregation_count=len(aggregations),
                duration=duration
            )
            
            # Record aggregation metrics
            self.metrics.record_processing_duration(
                self.config.stream_name,
                self.config.consumer_name,
                "aggregation",
                duration
            )
            
        except Exception as e:
            self.logger.error("Failed to perform aggregation", error=str(e))
            self.metrics.record_error("consumer", "aggregation_error", self.config.stream_name)
    
    async def _calculate_aggregations(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        """Calculate various aggregations using NumPy."""
        aggregations = []
        current_time = datetime.now(timezone.utc)
        
        try:
            # 1. Event type distribution
            if "event_type" in df.columns:
                event_type_counts = df["event_type"].value_counts().to_dict()
                aggregations.append({
                    "aggregation_id": str(uuid.uuid4()),
                    "aggregation_type": "event_type_distribution",
                    "time_window": f"{self.config.aggregation_window}s",
                    "timestamp": current_time.isoformat(),
                    "metrics": event_type_counts,
                    "dimensions": {"time_window": self.config.aggregation_window},
                    "event_count": len(df)
                })
            
            # 2. User activity metrics
            if "user_id" in df.columns:
                unique_users = df["user_id"].nunique()
                user_event_counts = df["user_id"].value_counts()
                
                aggregations.append({
                    "aggregation_id": str(uuid.uuid4()),
                    "aggregation_type": "user_activity",
                    "time_window": f"{self.config.aggregation_window}s",
                    "timestamp": current_time.isoformat(),
                    "metrics": {
                        "unique_users": int(unique_users),
                        "total_events": len(df),
                        "avg_events_per_user": float(len(df) / unique_users) if unique_users > 0 else 0,
                        "max_events_per_user": int(user_event_counts.max()) if len(user_event_counts) > 0 else 0
                    },
                    "dimensions": {"time_window": self.config.aggregation_window},
                    "event_count": len(df)
                })
            
            # 3. Performance metrics (if available)
            performance_events = df[df["event_type"] == EventType.PERFORMANCE]
            if len(performance_events) > 0 and "metric_value" in performance_events.columns:
                metric_values = performance_events["metric_value"].values
                
                aggregations.append({
                    "aggregation_id": str(uuid.uuid4()),
                    "aggregation_type": "performance_metrics",
                    "time_window": f"{self.config.aggregation_window}s",
                    "timestamp": current_time.isoformat(),
                    "metrics": {
                        "count": int(len(metric_values)),
                        "mean": float(np.mean(metric_values)),
                        "median": float(np.median(metric_values)),
                        "std": float(np.std(metric_values)),
                        "min": float(np.min(metric_values)),
                        "max": float(np.max(metric_values)),
                        "p95": float(np.percentile(metric_values, 95)),
                        "p99": float(np.percentile(metric_values, 99))
                    },
                    "dimensions": {"time_window": self.config.aggregation_window},
                    "event_count": len(performance_events)
                })
            
            # 4. Error rate
            error_events = df[df["event_type"] == EventType.ERROR]
            error_rate = len(error_events) / len(df) if len(df) > 0 else 0
            
            aggregations.append({
                "aggregation_id": str(uuid.uuid4()),
                "aggregation_type": "error_rate",
                "time_window": f"{self.config.aggregation_window}s",
                "timestamp": current_time.isoformat(),
                "metrics": {
                    "error_count": int(len(error_events)),
                    "total_events": len(df),
                    "error_rate": float(error_rate)
                },
                "dimensions": {"time_window": self.config.aggregation_window},
                "event_count": len(df)
            })
            
            # 5. API call metrics
            api_events = df[df["event_type"] == EventType.API_CALL]
            if len(api_events) > 0 and "response_time" in api_events.columns:
                response_times = api_events["response_time"].values
                status_codes = api_events["status_code"].values
                
                success_rate = np.sum(status_codes < 400) / len(status_codes) if len(status_codes) > 0 else 0
                
                aggregations.append({
                    "aggregation_id": str(uuid.uuid4()),
                    "aggregation_type": "api_metrics",
                    "time_window": f"{self.config.aggregation_window}s",
                    "timestamp": current_time.isoformat(),
                    "metrics": {
                        "api_calls": int(len(api_events)),
                        "success_rate": float(success_rate),
                        "avg_response_time": float(np.mean(response_times)),
                        "p95_response_time": float(np.percentile(response_times, 95)),
                        "p99_response_time": float(np.percentile(response_times, 99))
                    },
                    "dimensions": {"time_window": self.config.aggregation_window},
                    "event_count": len(api_events)
                })
            
        except Exception as e:
            self.logger.error("Failed to calculate aggregations", error=str(e))
        
        return aggregations
    
    async def _finalize_consumption(self):
        """Finalize consumption and perform final aggregation."""
        try:
            # Perform final aggregation
            if self.aggregation_buffer:
                await self._perform_aggregation()
            
            # Flush BigQuery batch
            await self.bigquery_client.flush_batch()
            
            # Log final statistics
            total_time = time.time() - self.start_time
            events_per_second = self.processed_events / total_time if total_time > 0 else 0
            
            self.logger.info(
                "Stream consumption completed",
                total_processed=self.processed_events,
                total_failed=self.failed_events,
                total_time_seconds=total_time,
                average_events_per_second=events_per_second
            )
            
        except Exception as e:
            self.logger.error("Failed to finalize consumption", error=str(e))


class MultiStreamConsumer:
    """Consumer that handles multiple streams concurrently."""
    
    def __init__(self, configs: List[ConsumerConfig]):
        """Initialize multi-stream consumer."""
        self.configs = configs
        self.consumers = [StreamConsumer(config) for config in configs]
        self.logger = get_logger("MultiStreamConsumer")
    
    async def start_consuming(self):
        """Start consuming from all streams."""
        self.logger.info("Starting multi-stream consumer", stream_count=len(self.consumers))
        
        # Start all consumers concurrently
        tasks = [consumer.start_consuming() for consumer in self.consumers]
        await asyncio.gather(*tasks, return_exceptions=True)
    
    async def stop_consuming(self):
        """Stop all consumers."""
        self.logger.info("Stopping multi-stream consumer")
        
        for consumer in self.consumers:
            await consumer.stop_consuming()


# Factory functions
def create_stream_consumer(
    consumer_name: str,
    stream_name: str = None,
    consumer_group: str = None,
    batch_size: int = 100,
    enable_aggregation: bool = True
) -> StreamConsumer:
    """Create a stream consumer with specified configuration."""
    config = ConsumerConfig(
        consumer_name=consumer_name,
        stream_name=stream_name or get_config().redis.stream_name,
        consumer_group=consumer_group or get_config().redis.consumer_group,
        batch_size=batch_size,
        enable_aggregation=enable_aggregation
    )
    
    return StreamConsumer(config)


async def run_consumer(
    consumer_name: str,
    stream_name: str = None,
    batch_size: int = 100,
    enable_aggregation: bool = True
):
    """Run a stream consumer with specified parameters."""
    consumer = create_stream_consumer(consumer_name, stream_name, batch_size, enable_aggregation)
    await consumer.start_consuming() 