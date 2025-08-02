# Redis Analytics Pipeline - Production Features Guide

## Overview

This guide shows how to leverage the production-ready features of the Redis Analytics Pipeline in your projects, including scalability, adaptability, API integration, and advanced capabilities.

## API Integration

### Basic API Client

```python
import requests
from datetime import datetime

class RedisAnalyticsClient:
    def __init__(self, base_url, api_key):
        self.base_url = base_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    def submit_event(self, event_data):
        """Submit a single event to the pipeline."""
        url = f"{self.base_url}/events"
        response = requests.post(url, json=event_data, headers=self.headers)
        return response.json()
    
    def submit_batch_events(self, events):
        """Submit multiple events in a batch."""
        url = f"{self.base_url}/events/batch"
        payload = {"events": events}
        response = requests.post(url, json=payload, headers=self.headers)
        return response.json()
    
    def get_analytics(self, start_time, end_time, window_type="1h"):
        """Get analytics data for a time period."""
        url = f"{self.base_url}/aggregations"
        params = {
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat(),
            'aggregation_type': window_type
        }
        response = requests.get(url, params=params, headers=self.headers)
        return response.json()
```

### Usage Examples

```python
# Initialize client
client = RedisAnalyticsClient(
    base_url="https://api.redis-analytics.com",
    api_key="your_api_key_here"
)

# Submit single event
event = {
    "event_type": "page_view",
    "user_id": "user123",
    "session_id": "session456",
    "timestamp": datetime.utcnow().isoformat(),
    "data": {
        "url": "https://example.com/page",
        "referrer": "https://google.com"
    }
}

response = client.submit_event(event)
print(f"Event submitted: {response['event_id']}")

# Submit batch events
batch_events = [
    {"event_type": "page_view", "user_id": "user123", "data": {"url": "https://example.com/page1"}},
    {"event_type": "click", "user_id": "user123", "data": {"element_id": "button1"}}
]

batch_response = client.submit_batch_events(batch_events)
print(f"Batch submitted: {batch_response['batch_id']}")
```

## Scalability Features

### Horizontal Scaling

The pipeline automatically scales using Kubernetes HPA:

```yaml
# Custom HPA configuration
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: redis-analytics-hpa-custom
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: redis-analytics-pipeline
  minReplicas: 2
  maxReplicas: 20
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
```

### Custom Scaling Triggers

```python
def scale_based_on_queue_depth():
    """Scale based on Redis queue depth."""
    queue_depth = get_redis_queue_depth()
    
    if queue_depth > 10000:
        scale_deployment(replicas=10)
    elif queue_depth < 1000:
        scale_deployment(replicas=2)

def scale_based_on_business_metrics():
    """Scale based on business metrics."""
    events_per_minute = get_events_per_minute()
    
    if events_per_minute > 100000:
        scale_deployment(replicas=15)
    elif events_per_minute < 10000:
        scale_deployment(replicas=3)
```

## Adaptability & Customization

### Custom Event Types

```python
from src.utils.models import BaseEvent, EventType
from pydantic import Field

class CustomEventType(EventType):
    ECOMMERCE_PURCHASE = "ecommerce_purchase"
    USER_SIGNUP = "user_signup"
    FEATURE_USAGE = "feature_usage"

class EcommercePurchaseEvent(BaseEvent):
    event_type: EventType = EventType.ECOMMERCE_PURCHASE
    product_id: str
    product_name: str
    price: float
    quantity: int
    currency: str = "USD"
    payment_method: str

class UserSignupEvent(BaseEvent):
    event_type: EventType = EventType.USER_SIGNUP
    email: str
    signup_source: str
    marketing_consent: bool
    user_segment: str
```

### Custom Aggregations

```python
from src.aggregators.analytics_aggregator import AnalyticsAggregator
import pandas as pd

class CustomAggregator(AnalyticsAggregator):
    async def compute_ecommerce_metrics(self, events_df: pd.DataFrame) -> Dict:
        """Compute e-commerce specific metrics."""
        ecommerce_events = events_df[
            events_df['event_type'] == 'ecommerce_purchase'
        ]
        
        if ecommerce_events.empty:
            return {}
        
        metrics = {
            "total_revenue": ecommerce_events['price'].sum(),
            "avg_order_value": ecommerce_events['price'].mean(),
            "total_orders": len(ecommerce_events),
            "unique_customers": ecommerce_events['user_id'].nunique(),
            "top_products": ecommerce_events['product_name'].value_counts().head(10).to_dict(),
            "conversion_rate": len(ecommerce_events) / len(events_df) * 100
        }
        
        return metrics
    
    async def compute_user_engagement_metrics(self, events_df: pd.DataFrame) -> Dict:
        """Compute user engagement metrics."""
        user_activity = events_df.groupby('user_id').agg({
            'timestamp': ['count', 'min', 'max'],
            'event_type': 'nunique',
            'session_id': 'nunique'
        }).round(2)
        
        metrics = {
            "total_users": len(user_activity),
            "active_users": len(user_activity[user_activity[('timestamp', 'count')] > 1]),
            "avg_events_per_user": user_activity[('timestamp', 'count')].mean(),
            "avg_sessions_per_user": user_activity[('session_id', 'nunique')].mean()
        }
        
        return metrics
```

## High Availability

### Fault Tolerance Configuration

```yaml
# High availability deployment
apiVersion: apps/v1
kind: Deployment
metadata:
  name: redis-analytics-pipeline-ha
spec:
  replicas: 3
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  template:
    spec:
      containers:
      - name: redis-analytics-pipeline
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
          failureThreshold: 3
        readinessProbe:
          httpGet:
            path: /health/ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
          failureThreshold: 3
        env:
        - name: MAX_RETRIES
          value: "5"
        - name: RETRY_DELAY_SECONDS
          value: "10"
        - name: CIRCUIT_BREAKER_ENABLED
          value: "true"
```

### Disaster Recovery

```python
import asyncio
from src.utils.redis_client import get_redis_client
from src.utils.bigquery_client import get_bigquery_client

class DisasterRecovery:
    def __init__(self):
        self.redis_client = get_redis_client()
        self.bigquery_client = get_bigquery_client()
    
    async def backup_pipeline_state(self):
        """Backup current pipeline state."""
        # Backup Redis streams
        streams = await self.redis_client.xinfo_stream("events")
        if streams:
            await self._backup_redis_streams()
        
        # Backup BigQuery data
        await self._backup_bigquery_data()
        
        # Backup configuration
        await self._backup_configuration()
    
    async def restore_pipeline_state(self, backup_id: str):
        """Restore pipeline state from backup."""
        # Restore Redis streams
        await self._restore_redis_streams(backup_id)
        
        # Restore BigQuery data
        await self._restore_bigquery_data(backup_id)
        
        # Restore configuration
        await self._restore_configuration(backup_id)
```

## Performance Optimization

### Caching Strategy

```python
import asyncio
import json
from typing import Any, Optional

class CacheManager:
    def __init__(self, redis_client):
        self.redis_client = redis_client
        self.cache_ttl = 300  # 5 minutes default
    
    async def get_cached_aggregation(self, key: str) -> Optional[Dict]:
        """Get cached aggregation result."""
        cached_data = await self.redis_client.get(f"cache:aggregation:{key}")
        if cached_data:
            return json.loads(cached_data)
        return None
    
    async def cache_aggregation(self, key: str, data: Dict, ttl: int = None):
        """Cache aggregation result."""
        ttl = ttl or self.cache_ttl
        await self.redis_client.setex(
            f"cache:aggregation:{key}",
            ttl,
            json.dumps(data)
        )
    
    async def invalidate_cache(self, pattern: str):
        """Invalidate cache entries matching pattern."""
        keys = await self.redis_client.keys(f"cache:{pattern}")
        if keys:
            await self.redis_client.delete(*keys)
```

### Batch Processing Optimization

```python
import asyncio
from typing import List, Dict, Any
from dataclasses import dataclass

@dataclass
class BatchConfig:
    max_size: int = 1000
    max_wait_time: float = 30.0
    max_memory_mb: int = 100

class BatchOptimizer:
    def __init__(self, config: BatchConfig):
        self.config = config
        self.current_batch = []
        self.last_flush_time = asyncio.get_event_loop().time()
    
    async def add_to_batch(self, item: Dict[str, Any]) -> bool:
        """Add item to batch, return True if batch should be flushed."""
        self.current_batch.append(item)
        
        # Check if batch should be flushed
        should_flush = (
            len(self.current_batch) >= self.config.max_size or
            self._should_flush_by_time() or
            self._should_flush_by_memory()
        )
        
        return should_flush
    
    def get_batch(self) -> List[Dict[str, Any]]:
        """Get current batch and reset."""
        batch = self.current_batch.copy()
        self.current_batch.clear()
        self.last_flush_time = asyncio.get_event_loop().time()
        return batch
    
    def _should_flush_by_time(self) -> bool:
        """Check if batch should be flushed based on time."""
        current_time = asyncio.get_event_loop().time()
        return (current_time - self.last_flush_time) >= self.config.max_wait_time
```

## Monitoring & Observability

### Custom Metrics

```python
from prometheus_client import Counter, Histogram, Gauge
from typing import Dict, Any

class CustomMetrics:
    def __init__(self):
        # Business metrics
        self.revenue_total = Counter(
            'business_revenue_total',
            'Total revenue processed',
            ['currency', 'product_category']
        )
        
        self.user_engagement = Gauge(
            'user_engagement_score',
            'User engagement score',
            ['user_segment', 'time_period']
        )
        
        self.conversion_rate = Gauge(
            'conversion_rate_percentage',
            'Conversion rate percentage',
            ['funnel_stage', 'user_segment']
        )
        
        # Performance metrics
        self.processing_duration = Histogram(
            'event_processing_duration_seconds',
            'Event processing duration',
            ['event_type', 'processor']
        )
        
        # Error metrics
        self.business_errors = Counter(
            'business_errors_total',
            'Business logic errors',
            ['error_type', 'severity']
        )
    
    def record_revenue(self, amount: float, currency: str, category: str):
        """Record revenue metric."""
        self.revenue_total.labels(currency=currency, product_category=category).inc(amount)
    
    def update_engagement_score(self, score: float, segment: str, period: str):
        """Update user engagement score."""
        self.user_engagement.labels(user_segment=segment, time_period=period).set(score)
    
    def record_processing_time(self, duration: float, event_type: str, processor: str):
        """Record processing duration."""
        self.processing_duration.labels(event_type=event_type, processor=processor).observe(duration)
    
    def record_business_error(self, error_type: str, severity: str):
        """Record business error."""
        self.business_errors.labels(error_type=error_type, severity=severity).inc()
```

## Security Features

### Authentication & Authorization

```python
import jwt
from datetime import datetime, timedelta
from typing import Optional, Dict
from fastapi import HTTPException, Depends
from fastapi.security import HTTPBearer

class SecurityManager:
    def __init__(self, secret_key: str):
        self.secret_key = secret_key
        self.security = HTTPBearer()
    
    def create_access_token(self, data: Dict, expires_delta: timedelta = None):
        """Create JWT access token."""
        to_encode = data.copy()
        if expires_delta:
            expire = datetime.utcnow() + expires_delta
        else:
            expire = datetime.utcnow() + timedelta(minutes=15)
        
        to_encode.update({"exp": expire})
        encoded_jwt = jwt.encode(to_encode, self.secret_key, algorithm="HS256")
        return encoded_jwt
    
    def verify_token(self, token: str) -> Optional[Dict]:
        """Verify JWT token."""
        try:
            payload = jwt.decode(token, self.secret_key, algorithms=["HS256"])
            return payload
        except jwt.PyJWTError:
            return None
    
    async def get_current_user(self, token: str = Depends(HTTPBearer())):
        """Get current user from token."""
        payload = self.verify_token(token.credentials)
        if payload is None:
            raise HTTPException(status_code=401, detail="Invalid token")
        return payload
```

### Data Encryption

```python
from cryptography.fernet import Fernet
from typing import Dict, Any
import json

class DataEncryption:
    def __init__(self, encryption_key: str):
        self.cipher = Fernet(encryption_key.encode())
    
    def encrypt_sensitive_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Encrypt sensitive data in events."""
        encrypted_data = data.copy()
        
        # Encrypt sensitive fields
        sensitive_fields = ['email', 'phone', 'credit_card', 'ssn']
        for field in sensitive_fields:
            if field in encrypted_data:
                encrypted_data[field] = self._encrypt_field(encrypted_data[field])
        
        return encrypted_data
    
    def decrypt_sensitive_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Decrypt sensitive data in events."""
        decrypted_data = data.copy()
        
        # Decrypt sensitive fields
        sensitive_fields = ['email', 'phone', 'credit_card', 'ssn']
        for field in sensitive_fields:
            if field in decrypted_data:
                decrypted_data[field] = self._decrypt_field(decrypted_data[field])
        
        return decrypted_data
    
    def _encrypt_field(self, value: str) -> str:
        """Encrypt a single field."""
        return self.cipher.encrypt(value.encode()).decode()
    
    def _decrypt_field(self, encrypted_value: str) -> str:
        """Decrypt a single field."""
        return self.cipher.decrypt(encrypted_value.encode()).decode()
```

## Integration Patterns

### Microservices Integration

```python
import aiohttp
import asyncio
from typing import Dict, List, Any

class MicroservicesIntegration:
    def __init__(self, service_registry: Dict[str, str]):
        self.service_registry = service_registry
        self.session = None
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def notify_user_service(self, user_id: str, event_data: Dict):
        """Notify user service about user activity."""
        user_service_url = self.service_registry.get('user-service')
        if user_service_url:
            async with self.session.post(
                f"{user_service_url}/users/{user_id}/activity",
                json=event_data
            ) as response:
                return await response.json()
    
    async def notify_recommendation_service(self, user_id: str, event_data: Dict):
        """Notify recommendation service about user behavior."""
        rec_service_url = self.service_registry.get('recommendation-service')
        if rec_service_url:
            async with self.session.post(
                f"{rec_service_url}/users/{user_id}/behavior",
                json=event_data
            ) as response:
                return await response.json()
    
    async def get_user_profile(self, user_id: str) -> Dict:
        """Get user profile from user service."""
        user_service_url = self.service_registry.get('user-service')
        if user_service_url:
            async with self.session.get(
                f"{user_service_url}/users/{user_id}"
            ) as response:
                return await response.json()
        return {}
```

### Event-Driven Architecture

```python
import asyncio
from typing import Callable, Dict, Any
from dataclasses import dataclass

@dataclass
class Event:
    type: str
    data: Dict[str, Any]
    timestamp: float
    source: str

class EventBus:
    def __init__(self):
        self.subscribers = {}
        self.event_queue = asyncio.Queue()
    
    async def publish_event(self, event: Event):
        """Publish event to all subscribers."""
        await self.event_queue.put(event)
    
    def subscribe(self, event_type: str, handler: Callable):
        """Subscribe to event type."""
        if event_type not in self.subscribers:
            self.subscribers[event_type] = []
        self.subscribers[event_type].append(handler)
    
    async def start_processing(self):
        """Start processing events."""
        while True:
            event = await self.event_queue.get()
            await self._process_event(event)
    
    async def _process_event(self, event: Event):
        """Process event and notify subscribers."""
        if event.type in self.subscribers:
            for handler in self.subscribers[event.type]:
                try:
                    await handler(event)
                except Exception as e:
                    print(f"Error processing event: {e}")
```

## Use Cases & Examples

### E-commerce Analytics

```python
from src.utils.redis_analytics_client import RedisAnalyticsClient
from datetime import datetime, timedelta

class EcommerceAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    async def track_purchase(self, purchase_data: Dict):
        """Track purchase event."""
        event = {
            "event_type": "ecommerce_purchase",
            "user_id": purchase_data["user_id"],
            "session_id": purchase_data["session_id"],
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "product_id": purchase_data["product_id"],
                "product_name": purchase_data["product_name"],
                "price": purchase_data["price"],
                "quantity": purchase_data["quantity"],
                "currency": purchase_data.get("currency", "USD"),
                "payment_method": purchase_data["payment_method"],
                "shipping_address": purchase_data["shipping_address"]
            }
        }
        
        return await self.client.submit_event(event)
    
    async def get_sales_analytics(self, start_date: datetime, end_date: datetime):
        """Get sales analytics for date range."""
        return await self.client.get_analytics(
            start_time=start_date,
            end_time=end_date,
            window_type="1h"
        )

# Usage example
async def main():
    analytics = EcommerceAnalytics("your_api_key")
    
    # Track purchase
    purchase_data = {
        "user_id": "user123",
        "session_id": "session456",
        "product_id": "prod789",
        "product_name": "Premium Widget",
        "price": 99.99,
        "quantity": 2,
        "payment_method": "credit_card",
        "shipping_address": {
            "street": "123 Main St",
            "city": "Anytown",
            "state": "CA",
            "zip": "12345"
        }
    }
    
    await analytics.track_purchase(purchase_data)
    
    # Get analytics
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=7)
    
    sales_analytics = await analytics.get_sales_analytics(start_date, end_date)
    print(f"Sales analytics: {sales_analytics}")

if __name__ == "__main__":
    asyncio.run(main())
```

### Real-time User Behavior Analysis

```python
import asyncio
from typing import Dict, List
from src.utils.redis_analytics_client import RedisAnalyticsClient

class UserBehaviorAnalysis:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    async def track_user_behavior(self, user_id: str, behavior_data: Dict):
        """Track user behavior event."""
        event = {
            "event_type": "user_behavior",
            "user_id": user_id,
            "session_id": behavior_data["session_id"],
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "action": behavior_data["action"],
                "page_url": behavior_data["page_url"],
                "time_spent": behavior_data["time_spent"],
                "scroll_depth": behavior_data.get("scroll_depth", 0),
                "clicks": behavior_data.get("clicks", []),
                "user_agent": behavior_data.get("user_agent", ""),
                "referrer": behavior_data.get("referrer", "")
            }
        }
        
        return await self.client.submit_event(event)
    
    async def get_user_engagement_score(self, user_id: str) -> float:
        """Calculate user engagement score."""
        # Get user events for last 30 days
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=30)
        
        events = await self.client.get_events(
            user_id=user_id,
            start_time=start_date,
            end_time=end_date
        )
        
        # Calculate engagement score based on events
        score = self._calculate_engagement_score(events["events"])
        return score
    
    def _calculate_engagement_score(self, events: List[Dict]) -> float:
        """Calculate engagement score from events."""
        if not events:
            return 0.0
        
        # Simple scoring algorithm
        total_events = len(events)
        unique_days = len(set(event["timestamp"][:10] for event in events))
        avg_events_per_day = total_events / unique_days if unique_days > 0 else 0
        
        # Score based on activity level
        if avg_events_per_day >= 10:
            return 100.0
        elif avg_events_per_day >= 5:
            return 75.0
        elif avg_events_per_day >= 2:
            return 50.0
        elif avg_events_per_day >= 1:
            return 25.0
        else:
            return 10.0

# Usage example
async def analyze_user_behavior():
    analysis = UserBehaviorAnalysis("your_api_key")
    
    # Track user behavior
    behavior_data = {
        "session_id": "session123",
        "action": "page_view",
        "page_url": "https://example.com/products",
        "time_spent": 120,  # seconds
        "scroll_depth": 75,  # percentage
        "clicks": [
            {"element": "product_card", "coordinates": {"x": 100, "y": 200}},
            {"element": "add_to_cart", "coordinates": {"x": 300, "y": 400}}
        ]
    }
    
    await analysis.track_user_behavior("user123", behavior_data)
    
    # Get engagement score
    score = await analysis.get_user_engagement_score("user123")
    print(f"User engagement score: {score}")

if __name__ == "__main__":
    asyncio.run(analyze_user_behavior())
```

## Summary

This guide provides comprehensive examples of how to:

1. **Integrate with the API** - Submit events and retrieve analytics
2. **Scale the pipeline** - Configure auto-scaling and custom scaling triggers
3. **Customize for your needs** - Add custom event types and aggregations
4. **Ensure high availability** - Configure fault tolerance and disaster recovery
5. **Optimize performance** - Implement caching and batch processing
6. **Monitor and observe** - Add custom metrics and dashboards
7. **Secure your data** - Implement authentication and encryption
8. **Integrate with microservices** - Connect with other services
9. **Build event-driven systems** - Use the event bus for inter-service communication

The Redis Analytics Pipeline is designed to be production-ready and highly adaptable to your specific use cases. Use these examples as starting points and customize them for your business requirements. 