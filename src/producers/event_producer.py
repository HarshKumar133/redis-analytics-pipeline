"""
High-performance event producer for the Redis Analytics Pipeline.
Generates 50,000+ events per minute with realistic data patterns and multiple event types.
"""

import asyncio
import random
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional, AsyncGenerator
from dataclasses import dataclass

import numpy as np
from faker import Faker

from ..utils.redis_client import get_redis_client
from ..utils.models import (
    EventType, create_page_view_event, create_click_event, create_api_call_event,
    create_error_event, create_performance_event, create_custom_event,
    BaseEvent, EventMetadata
)
from ..utils.logger import get_logger, LoggerMixin
from ..utils.metrics import get_metrics_manager
from ..utils.config import get_config


@dataclass
class ProducerConfig:
    """Configuration for event producer."""
    events_per_second: int = 1000  # 60,000 per minute
    batch_size: int = 100
    event_types: List[EventType] = None
    user_count: int = 10000
    session_count: int = 50000
    urls: List[str] = None
    endpoints: List[str] = None
    
    def __post_init__(self):
        if self.event_types is None:
            self.event_types = [
                EventType.PAGE_VIEW,
                EventType.CLICK,
                EventType.API_CALL,
                EventType.PERFORMANCE,
                EventType.ERROR,
                EventType.CUSTOM
            ]
        
        if self.urls is None:
            self.urls = [
                "/home", "/products", "/about", "/contact", "/login", "/register",
                "/dashboard", "/profile", "/settings", "/help", "/docs", "/api",
                "/search", "/cart", "/checkout", "/orders", "/support", "/blog"
            ]
        
        if self.endpoints is None:
            self.endpoints = [
                "/api/users", "/api/products", "/api/orders", "/api/auth",
                "/api/search", "/api/analytics", "/api/notifications",
                "/api/payments", "/api/shipping", "/api/reviews"
            ]


class EventProducer(LoggerMixin):
    """High-performance event producer with realistic data generation."""
    
    def __init__(self, config: ProducerConfig = None):
        """Initialize event producer."""
        self.config = config or ProducerConfig()
        self.redis_client = get_redis_client()
        self.metrics = get_metrics_manager()
        self.fake = Faker()
        
        # Performance tracking
        self.start_time = time.time()
        self.events_produced = 0
        self.last_metrics_time = time.time()
        
        # Data generation state
        self.user_ids = [str(uuid.uuid4()) for _ in range(self.config.user_count)]
        self.session_ids = [str(uuid.uuid4()) for _ in range(self.config.session_count)]
        
        # Event type weights for realistic distribution
        self.event_weights = {
            EventType.PAGE_VIEW: 0.4,    # 40% page views
            EventType.CLICK: 0.3,        # 30% clicks
            EventType.API_CALL: 0.15,    # 15% API calls
            EventType.PERFORMANCE: 0.05, # 5% performance events
            EventType.ERROR: 0.05,       # 5% errors
            EventType.CUSTOM: 0.05       # 5% custom events
        }
        
        self.logger.info("Event producer initialized", config=self.config)
    
    async def start_production(self, duration_minutes: int = None):
        """Start event production for specified duration."""
        self.logger.info("Starting event production", duration_minutes=duration_minutes)
        
        try:
            if duration_minutes:
                # Run for specified duration
                end_time = time.time() + (duration_minutes * 60)
                async for event in self._produce_events():
                    if time.time() >= end_time:
                        break
                    await self._send_event(event)
            else:
                # Run indefinitely
                async for event in self._produce_events():
                    await self._send_event(event)
                    
        except Exception as e:
            self.logger.error("Event production failed", error=str(e))
            raise
        finally:
            await self._finalize_production()
    
    async def _produce_events(self) -> AsyncGenerator[BaseEvent, None]:
        """Generate events with realistic patterns."""
        while True:
            # Calculate events to produce this cycle
            current_time = time.time()
            elapsed = current_time - self.start_time
            expected_events = int(elapsed * self.config.events_per_second)
            events_to_produce = expected_events - self.events_produced
            
            if events_to_produce > 0:
                # Generate batch of events
                for _ in range(min(events_to_produce, self.config.batch_size)):
                    event = await self._generate_event()
                    if event:
                        yield event
                        self.events_produced += 1
            
            # Update metrics periodically
            if current_time - self.last_metrics_time >= 10:
                await self._update_metrics()
                self.last_metrics_time = current_time
            
            # Small delay to prevent overwhelming the system
            await asyncio.sleep(0.001)
    
    async def _generate_event(self) -> Optional[BaseEvent]:
        """Generate a single event with realistic data."""
        try:
            # Select event type based on weights
            event_type = random.choices(
                list(self.event_weights.keys()),
                weights=list(self.event_weights.values())
            )[0]
            
            # Generate common fields
            user_id = random.choice(self.user_ids)
            session_id = random.choice(self.session_ids)
            timestamp = datetime.now(timezone.utc) - timedelta(
                seconds=random.uniform(0, 60)  # Events from last minute
            )
            
            # Generate event based on type
            if event_type == EventType.PAGE_VIEW:
                return await self._generate_page_view_event(user_id, session_id, timestamp)
            elif event_type == EventType.CLICK:
                return await self._generate_click_event(user_id, session_id, timestamp)
            elif event_type == EventType.API_CALL:
                return await self._generate_api_call_event(user_id, session_id, timestamp)
            elif event_type == EventType.PERFORMANCE:
                return await self._generate_performance_event(user_id, session_id, timestamp)
            elif event_type == EventType.ERROR:
                return await self._generate_error_event(user_id, session_id, timestamp)
            elif event_type == EventType.CUSTOM:
                return await self._generate_custom_event(user_id, session_id, timestamp)
            
        except Exception as e:
            self.logger.error("Failed to generate event", error=str(e))
            return None
    
    async def _generate_page_view_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic page view event."""
        url = random.choice(self.config.urls)
        
        # Add query parameters occasionally
        if random.random() < 0.3:
            url += f"?ref={random.choice(['google', 'facebook', 'twitter', 'direct'])}"
        
        return create_page_view_event(
            url=url,
            user_id=user_id,
            session_id=session_id,
            timestamp=timestamp,
            referrer=random.choice([None, "https://google.com", "https://facebook.com", "https://twitter.com"]),
            title=f"Page - {url.split('/')[-1].title()}",
            load_time=random.uniform(0.5, 5.0),
            user_agent=self.fake.user_agent(),
            ip_address=self.fake.ipv4(),
            geo_location={
                "country": self.fake.country_code(),
                "city": self.fake.city(),
                "lat": float(self.fake.latitude()),
                "lon": float(self.fake.longitude())
            }
        )
    
    async def _generate_click_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic click event."""
        page_url = random.choice(self.config.urls)
        
        return create_click_event(
            page_url=page_url,
            user_id=user_id,
            session_id=session_id,
            timestamp=timestamp,
            element_id=random.choice([None, f"btn-{random.randint(1, 100)}", f"link-{random.randint(1, 50)}"]),
            element_class=random.choice([None, "button", "link", "nav-item", "card"]),
            element_tag=random.choice(["button", "a", "div", "span"]),
            element_text=random.choice([None, "Click me", "Learn more", "Submit", "Cancel"]),
            coordinates={"x": random.randint(0, 1920), "y": random.randint(0, 1080)}
        )
    
    async def _generate_api_call_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic API call event."""
        endpoint = random.choice(self.config.endpoints)
        method = random.choice(["GET", "POST", "PUT", "DELETE"])
        
        # Realistic status codes
        if random.random() < 0.95:  # 95% success rate
            status_code = random.choice([200, 201, 204])
        else:
            status_code = random.choice([400, 401, 403, 404, 500, 502, 503])
        
        return create_api_call_event(
            endpoint=endpoint,
            method=method,
            status_code=status_code,
            response_time=random.uniform(0.01, 2.0),
            user_id=user_id,
            timestamp=timestamp,
            request_size=random.randint(100, 10000),
            response_size=random.randint(50, 5000),
            error_message=None if status_code < 400 else "API Error"
        )
    
    async def _generate_performance_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic performance event."""
        metrics = [
            ("page_load_time", "ms"),
            ("dom_content_loaded", "ms"),
            ("first_contentful_paint", "ms"),
            ("largest_contentful_paint", "ms"),
            ("cumulative_layout_shift", ""),
            ("first_input_delay", "ms")
        ]
        
        metric_name, unit = random.choice(metrics)
        
        return create_performance_event(
            metric_name=metric_name,
            metric_value=random.uniform(0.1, 5000.0),
            unit=unit,
            user_id=user_id,
            timestamp=timestamp,
            page_url=random.choice(self.config.urls),
            component=random.choice([None, "header", "footer", "sidebar", "main"])
        )
    
    async def _generate_error_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic error event."""
        error_types = [
            "JavaScriptError", "NetworkError", "ValidationError", "AuthenticationError",
            "AuthorizationError", "ResourceNotFound", "ServerError", "TimeoutError"
        ]
        
        error_messages = [
            "Cannot read property 'undefined' of null",
            "Network request failed",
            "Invalid input data",
            "Authentication required",
            "Access denied",
            "Resource not found",
            "Internal server error",
            "Request timeout"
        ]
        
        return create_error_event(
            error_type=random.choice(error_types),
            error_message=random.choice(error_messages),
            user_id=user_id,
            timestamp=timestamp,
            severity=random.choice(["low", "normal", "high", "critical"]),
            component=random.choice(["frontend", "backend", "database", "external"]),
            page_url=random.choice(self.config.urls)
        )
    
    async def _generate_custom_event(self, user_id: str, session_id: str, timestamp: datetime) -> BaseEvent:
        """Generate a realistic custom event."""
        custom_types = [
            "user_preference", "feature_usage", "conversion", "engagement",
            "subscription", "purchase", "download", "share"
        ]
        
        custom_type = random.choice(custom_types)
        
        # Generate appropriate custom data based on type
        if custom_type == "user_preference":
            custom_data = {
                "theme": random.choice(["light", "dark"]),
                "language": random.choice(["en", "es", "fr", "de"]),
                "notifications": random.choice([True, False])
            }
        elif custom_type == "feature_usage":
            custom_data = {
                "feature": random.choice(["search", "filter", "sort", "export"]),
                "duration": random.uniform(1, 300),
                "success": random.choice([True, False])
            }
        elif custom_type == "conversion":
            custom_data = {
                "goal": random.choice(["signup", "purchase", "download", "contact"]),
                "value": random.uniform(10, 1000),
                "funnel_step": random.randint(1, 5)
            }
        else:
            custom_data = {
                "action": custom_type,
                "timestamp": timestamp.isoformat(),
                "metadata": {"source": "producer"}
            }
        
        return create_custom_event(
            custom_type=custom_type,
            custom_data=custom_data,
            user_id=user_id,
            timestamp=timestamp
        )
    
    async def _send_event(self, event: BaseEvent):
        """Send event to Redis Stream."""
        try:
            # Convert event to dictionary
            event_data = event.dict()
            
            # Add metadata
            event_data["metadata"] = {
                "source": "event_producer",
                "version": "1.0.0",
                "environment": get_config().environment,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "correlation_id": str(uuid.uuid4())
            }
            
            # Send to Redis Stream
            await self.redis_client.add_to_stream(
                stream_name=get_config().redis.stream_name,
                data=event_data
            )
            
            # Record metrics
            self.metrics.record_event_processed(
                stream_name=get_config().redis.stream_name,
                consumer_name="producer",
                status="success"
            )
            
        except Exception as e:
            self.logger.error("Failed to send event", error=str(e))
            self.metrics.record_error("producer", "send_error", get_config().redis.stream_name)
    
    async def _update_metrics(self):
        """Update producer metrics."""
        current_time = time.time()
        elapsed = current_time - self.start_time
        
        if elapsed > 0:
            events_per_second = self.events_produced / elapsed
            self.metrics.events_per_second.labels(
                stream_name=get_config().redis.stream_name,
                consumer_name="producer"
            ).set(events_per_second)
            
            self.logger.info(
                "Producer metrics updated",
                events_produced=self.events_produced,
                events_per_second=events_per_second,
                elapsed_seconds=elapsed
            )
    
    async def _finalize_production(self):
        """Finalize event production and log statistics."""
        total_time = time.time() - self.start_time
        events_per_second = self.events_produced / total_time if total_time > 0 else 0
        
        self.logger.info(
            "Event production completed",
            total_events=self.events_produced,
            total_time_seconds=total_time,
            average_events_per_second=events_per_second,
            average_events_per_minute=events_per_second * 60
        )


class BatchEventProducer(EventProducer):
    """Event producer that sends events in batches for higher throughput."""
    
    def __init__(self, config: ProducerConfig = None):
        super().__init__(config)
        self.event_buffer = []
        self.buffer_size = 1000
        self.flush_interval = 1.0  # seconds
        self.last_flush = time.time()
    
    async def _send_event(self, event: BaseEvent):
        """Add event to buffer and flush if needed."""
        self.event_buffer.append(event)
        
        # Flush if buffer is full or time interval reached
        current_time = time.time()
        if (len(self.event_buffer) >= self.buffer_size or 
            current_time - self.last_flush >= self.flush_interval):
            await self._flush_buffer()
    
    async def _flush_buffer(self):
        """Flush buffered events to Redis Stream."""
        if not self.event_buffer:
            return
        
        try:
            # Convert events to data format
            events_data = []
            for event in self.event_buffer:
                event_data = event.dict()
                event_data["metadata"] = {
                    "source": "batch_producer",
                    "version": "1.0.0",
                    "environment": get_config().environment,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "correlation_id": str(uuid.uuid4())
                }
                events_data.append(event_data)
            
            # Send batch to Redis Stream
            for event_data in events_data:
                await self.redis_client.add_to_stream(
                    stream_name=get_config().redis.stream_name,
                    data=event_data
                )
            
            # Record batch metrics
            self.metrics.record_batch_metrics(
                stream_name=get_config().redis.stream_name,
                consumer_name="batch_producer",
                batch_size=len(self.event_buffer),
                duration=time.time() - self.last_flush
            )
            
            # Clear buffer
            self.event_buffer.clear()
            self.last_flush = time.time()
            
        except Exception as e:
            self.logger.error("Failed to flush event buffer", error=str(e))
            self.metrics.record_error("batch_producer", "flush_error", get_config().redis.stream_name)


# Factory functions
def create_event_producer(events_per_second: int = 1000, use_batching: bool = False) -> EventProducer:
    """Create an event producer with specified configuration."""
    config = ProducerConfig(events_per_second=events_per_second)
    
    if use_batching:
        return BatchEventProducer(config)
    else:
        return EventProducer(config)


async def run_producer(events_per_second: int = 1000, duration_minutes: int = None, use_batching: bool = False):
    """Run event producer with specified parameters."""
    producer = create_event_producer(events_per_second, use_batching)
    await producer.start_production(duration_minutes) 