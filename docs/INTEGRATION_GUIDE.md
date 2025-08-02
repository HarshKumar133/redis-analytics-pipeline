# Redis Analytics Pipeline - Integration Guide

## Overview

This guide provides step-by-step instructions for integrating the Redis Analytics Pipeline with various systems, frameworks, and use cases.

## Quick Integration Examples

### 1. Web Application Integration

```python
# Flask/Django integration
from flask import Flask, request, jsonify
import requests
from datetime import datetime

app = Flask(__name__)

class AnalyticsTracker:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    def track_page_view(self, user_id, page_url, referrer=None):
        event = {
            "event_type": "page_view",
            "user_id": user_id,
            "session_id": request.session.get('session_id'),
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "url": page_url,
                "referrer": referrer,
                "user_agent": request.headers.get('User-Agent'),
                "ip_address": request.remote_addr
            }
        }
        
        response = requests.post(
            f"{self.api_url}/events",
            json=event,
            headers=self.headers
        )
        return response.json()

# Initialize tracker
analytics = AnalyticsTracker(
    api_url="https://api.redis-analytics.com",
    api_key="your_api_key"
)

@app.route('/track', methods=['POST'])
def track_event():
    data = request.json
    user_id = data.get('user_id')
    event_type = data.get('event_type')
    
    if event_type == 'page_view':
        result = analytics.track_page_view(
            user_id=user_id,
            page_url=data.get('url'),
            referrer=data.get('referrer')
        )
        return jsonify(result)
    
    return jsonify({"error": "Unsupported event type"}), 400
```

### 2. Mobile App Integration

```python
# Mobile app analytics integration
import requests
import json
from datetime import datetime

class MobileAnalytics:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    def track_app_open(self, user_id, app_version, device_info):
        event = {
            "event_type": "app_open",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "app_version": app_version,
                "device_type": device_info.get('type'),
                "os_version": device_info.get('os_version'),
                "screen_resolution": device_info.get('screen_resolution')
            }
        }
        
        return self._submit_event(event)
    
    def track_screen_view(self, user_id, screen_name, duration=None):
        event = {
            "event_type": "screen_view",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "screen_name": screen_name,
                "duration_seconds": duration
            }
        }
        
        return self._submit_event(event)
    
    def track_user_action(self, user_id, action_name, action_data=None):
        event = {
            "event_type": "user_action",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "action": action_name,
                "action_data": action_data or {}
            }
        }
        
        return self._submit_event(event)
    
    def _submit_event(self, event):
        response = requests.post(
            f"{self.api_url}/events",
            json=event,
            headers=self.headers
        )
        return response.json()

# Usage in mobile app
analytics = MobileAnalytics(
    api_url="https://api.redis-analytics.com",
    api_key="your_api_key"
)

# Track app open
device_info = {
    "type": "iPhone",
    "os_version": "iOS 15.0",
    "screen_resolution": "1170x2532"
}

analytics.track_app_open("user123", "1.0.0", device_info)

# Track screen view
analytics.track_screen_view("user123", "ProductDetail", 45)

# Track user action
analytics.track_user_action("user123", "add_to_cart", {
    "product_id": "prod123",
    "quantity": 2
})
```

### 3. E-commerce Integration

```python
# E-commerce platform integration
class EcommerceAnalytics:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    def track_product_view(self, user_id, product_id, product_name, category):
        event = {
            "event_type": "product_view",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "product_id": product_id,
                "product_name": product_name,
                "category": category
            }
        }
        
        return self._submit_event(event)
    
    def track_add_to_cart(self, user_id, product_id, quantity, price):
        event = {
            "event_type": "add_to_cart",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "product_id": product_id,
                "quantity": quantity,
                "price": price,
                "currency": "USD"
            }
        }
        
        return self._submit_event(event)
    
    def track_purchase(self, user_id, order_id, items, total_amount):
        event = {
            "event_type": "purchase",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "order_id": order_id,
                "items": items,
                "total_amount": total_amount,
                "currency": "USD"
            }
        }
        
        return self._submit_event(event)
    
    def _submit_event(self, event):
        response = requests.post(
            f"{self.api_url}/events",
            json=event,
            headers=self.headers
        )
        return response.json()

# Usage in e-commerce platform
ecommerce_analytics = EcommerceAnalytics(
    api_url="https://api.redis-analytics.com",
    api_key="your_api_key"
)

# Track product view
ecommerce_analytics.track_product_view(
    user_id="user123",
    product_id="prod456",
    product_name="Premium Widget",
    category="Electronics"
)

# Track add to cart
ecommerce_analytics.track_add_to_cart(
    user_id="user123",
    product_id="prod456",
    quantity=2,
    price=99.99
)

# Track purchase
items = [
    {"product_id": "prod456", "name": "Premium Widget", "quantity": 2, "price": 99.99}
]

ecommerce_analytics.track_purchase(
    user_id="user123",
    order_id="order789",
    items=items,
    total_amount=199.98
)
```

### 4. IoT Device Integration

```python
# IoT device analytics integration
import asyncio
import aiohttp
from datetime import datetime

class IoTAnalytics:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    async def track_device_reading(self, device_id, sensor_type, value, unit):
        event = {
            "event_type": "device_reading",
            "user_id": device_id,  # Use device_id as user_id
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "sensor_type": sensor_type,
                "value": value,
                "unit": unit,
                "device_id": device_id
            }
        }
        
        return await self._submit_event(event)
    
    async def track_device_status(self, device_id, status, battery_level=None):
        event = {
            "event_type": "device_status",
            "user_id": device_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "status": status,
                "battery_level": battery_level,
                "device_id": device_id
            }
        }
        
        return await self._submit_event(event)
    
    async def track_device_alert(self, device_id, alert_type, alert_message):
        event = {
            "event_type": "device_alert",
            "user_id": device_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "alert_type": alert_type,
                "alert_message": alert_message,
                "device_id": device_id
            }
        }
        
        return await self._submit_event(event)
    
    async def _submit_event(self, event):
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{self.api_url}/events",
                json=event,
                headers=self.headers
            ) as response:
                return await response.json()

# Usage in IoT device
async def main():
    iot_analytics = IoTAnalytics(
        api_url="https://api.redis-analytics.com",
        api_key="your_api_key"
    )
    
    # Track temperature reading
    await iot_analytics.track_device_reading(
        device_id="sensor001",
        sensor_type="temperature",
        value=23.5,
        unit="celsius"
    )
    
    # Track device status
    await iot_analytics.track_device_status(
        device_id="sensor001",
        status="online",
        battery_level=85
    )
    
    # Track device alert
    await iot_analytics.track_device_alert(
        device_id="sensor001",
        alert_type="high_temperature",
        alert_message="Temperature exceeded threshold"
    )

if __name__ == "__main__":
    asyncio.run(main())
```

### 5. Real-time Dashboard Integration

```python
# Real-time dashboard integration
import asyncio
import aiohttp
from datetime import datetime, timedelta

class RealTimeDashboard:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    async def get_realtime_metrics(self):
        """Get real-time metrics for dashboard."""
        end_time = datetime.utcnow()
        start_time = end_time - timedelta(hours=1)
        
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{self.api_url}/aggregations",
                params={
                    'start_time': start_time.isoformat(),
                    'end_time': end_time.isoformat(),
                    'aggregation_type': '1m'
                },
                headers=self.headers
            ) as response:
                return await response.json()
    
    async def get_user_activity(self, user_id):
        """Get user activity for specific user."""
        end_time = datetime.utcnow()
        start_time = end_time - timedelta(days=1)
        
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{self.api_url}/events",
                params={
                    'user_id': user_id,
                    'start_time': start_time.isoformat(),
                    'end_time': end_time.isoformat()
                },
                headers=self.headers
            ) as response:
                return await response.json()
    
    async def get_system_health(self):
        """Get system health metrics."""
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{self.api_url}/health",
                headers=self.headers
            ) as response:
                return await response.json()

# Usage in dashboard
async def update_dashboard():
    dashboard = RealTimeDashboard(
        api_url="https://api.redis-analytics.com",
        api_key="your_api_key"
    )
    
    # Get real-time metrics
    metrics = await dashboard.get_realtime_metrics()
    print(f"Real-time metrics: {metrics}")
    
    # Get user activity
    user_activity = await dashboard.get_user_activity("user123")
    print(f"User activity: {user_activity}")
    
    # Get system health
    health = await dashboard.get_system_health()
    print(f"System health: {health}")

if __name__ == "__main__":
    asyncio.run(update_dashboard())
```

## Integration Patterns

### 1. Batch Processing Integration

```python
# Batch processing integration
class BatchAnalytics:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
        self.batch_size = 1000
        self.current_batch = []
    
    def add_event(self, event):
        """Add event to current batch."""
        self.current_batch.append(event)
        
        if len(self.current_batch) >= self.batch_size:
            return self.flush_batch()
        
        return None
    
    def flush_batch(self):
        """Flush current batch to API."""
        if not self.current_batch:
            return None
        
        batch_data = {"events": self.current_batch}
        
        response = requests.post(
            f"{self.api_url}/events/batch",
            json=batch_data,
            headers=self.headers
        )
        
        self.current_batch = []
        return response.json()
    
    def __del__(self):
        """Flush remaining events on cleanup."""
        if self.current_batch:
            self.flush_batch()

# Usage
batch_analytics = BatchAnalytics(
    api_url="https://api.redis-analytics.com",
    api_key="your_api_key"
)

# Add events to batch
for i in range(1500):
    event = {
        "event_type": "batch_event",
        "user_id": f"user{i}",
        "timestamp": datetime.utcnow().isoformat(),
        "data": {"batch_id": i}
    }
    
    result = batch_analytics.add_event(event)
    if result:
        print(f"Batch flushed: {result}")

# Flush remaining events
final_result = batch_analytics.flush_batch()
print(f"Final batch: {final_result}")
```

### 2. Webhook Integration

```python
# Webhook integration for real-time notifications
from flask import Flask, request, jsonify
import hmac
import hashlib

app = Flask(__name__)

class WebhookHandler:
    def __init__(self, secret_key):
        self.secret_key = secret_key
    
    def verify_signature(self, payload, signature):
        """Verify webhook signature."""
        expected_signature = hmac.new(
            self.secret_key.encode(),
            payload,
            hashlib.sha256
        ).hexdigest()
        
        return hmac.compare_digest(signature, expected_signature)
    
    def handle_event_processed(self, data):
        """Handle event processed notification."""
        print(f"Event processed: {data}")
        # Process the notification as needed
    
    def handle_error_occurred(self, data):
        """Handle error occurred notification."""
        print(f"Error occurred: {data}")
        # Handle the error as needed

webhook_handler = WebhookHandler("your_webhook_secret")

@app.route('/webhook', methods=['POST'])
def handle_webhook():
    payload = request.get_data()
    signature = request.headers.get('X-Signature')
    
    # Verify signature
    if not webhook_handler.verify_signature(payload, signature):
        return jsonify({"error": "Invalid signature"}), 401
    
    data = request.json
    event_type = data.get('event')
    
    if event_type == 'event_processed':
        webhook_handler.handle_event_processed(data.get('data'))
    elif event_type == 'error_occurred':
        webhook_handler.handle_error_occurred(data.get('data'))
    
    return jsonify({"status": "ok"}), 200

if __name__ == "__main__":
    app.run(debug=True, port=5000)
```

## Configuration Examples

### 1. Environment Configuration

```python
# config.py
import os
from typing import Optional

class AnalyticsConfig:
    def __init__(self):
        self.api_url = os.getenv('REDIS_ANALYTICS_API_URL', 'https://api.redis-analytics.com')
        self.api_key = os.getenv('REDIS_ANALYTICS_API_KEY')
        self.batch_size = int(os.getenv('REDIS_ANALYTICS_BATCH_SIZE', '1000'))
        self.flush_interval = int(os.getenv('REDIS_ANALYTICS_FLUSH_INTERVAL', '30'))
        self.enable_tracking = os.getenv('REDIS_ANALYTICS_ENABLE_TRACKING', 'true').lower() == 'true'
    
    def validate(self):
        """Validate configuration."""
        if not self.api_key:
            raise ValueError("REDIS_ANALYTICS_API_KEY is required")
        
        if not self.api_url:
            raise ValueError("REDIS_ANALYTICS_API_URL is required")

# Usage
config = AnalyticsConfig()
config.validate()

analytics = AnalyticsTracker(
    api_url=config.api_url,
    api_key=config.api_key
)
```

### 2. Docker Integration

```dockerfile
# Dockerfile for application with analytics
FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

ENV REDIS_ANALYTICS_API_URL=https://api.redis-analytics.com
ENV REDIS_ANALYTICS_API_KEY=your_api_key
ENV REDIS_ANALYTICS_BATCH_SIZE=1000
ENV REDIS_ANALYTICS_FLUSH_INTERVAL=30
ENV REDIS_ANALYTICS_ENABLE_TRACKING=true

EXPOSE 5000

CMD ["python", "app.py"]
```

### 3. Kubernetes Integration

```yaml
# k8s/analytics-config.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: analytics-config
data:
  REDIS_ANALYTICS_API_URL: "https://api.redis-analytics.com"
  REDIS_ANALYTICS_BATCH_SIZE: "1000"
  REDIS_ANALYTICS_FLUSH_INTERVAL: "30"
  REDIS_ANALYTICS_ENABLE_TRACKING: "true"

---
apiVersion: v1
kind: Secret
metadata:
  name: analytics-secret
type: Opaque
data:
  REDIS_ANALYTICS_API_KEY: <base64-encoded-api-key>

---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-app-with-analytics
spec:
  replicas: 3
  selector:
    matchLabels:
      app: my-app
  template:
    metadata:
      labels:
        app: my-app
    spec:
      containers:
      - name: my-app
        image: my-app:latest
        envFrom:
        - configMapRef:
            name: analytics-config
        - secretRef:
            name: analytics-secret
        ports:
        - containerPort: 5000
```

## Best Practices

### 1. Error Handling

```python
import logging
from typing import Optional

logger = logging.getLogger(__name__)

class SafeAnalyticsTracker:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
    
    def track_event(self, event_data) -> Optional[dict]:
        """Safely track event with error handling."""
        try:
            response = requests.post(
                f"{self.api_url}/events",
                json=event_data,
                headers=self.headers,
                timeout=5
            )
            response.raise_for_status()
            return response.json()
        
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to track event: {e}")
            return None
        
        except Exception as e:
            logger.error(f"Unexpected error tracking event: {e}")
            return None
```

### 2. Performance Optimization

```python
import asyncio
import aiohttp
from typing import List

class AsyncAnalyticsTracker:
    def __init__(self, api_url, api_key):
        self.api_url = api_url
        self.headers = {'Authorization': f'Bearer {api_key}'}
        self.session = None
    
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def track_events_batch(self, events: List[dict]):
        """Track multiple events efficiently."""
        if not events:
            return []
        
        batch_data = {"events": events}
        
        async with self.session.post(
            f"{self.api_url}/events/batch",
            json=batch_data,
            headers=self.headers
        ) as response:
            return await response.json()
    
    async def track_event(self, event_data: dict):
        """Track single event."""
        async with self.session.post(
            f"{self.api_url}/events",
            json=event_data,
            headers=self.headers
        ) as response:
            return await response.json()

# Usage
async def track_multiple_events():
    events = [
        {"event_type": "page_view", "user_id": "user1", "data": {"url": "/page1"}},
        {"event_type": "page_view", "user_id": "user2", "data": {"url": "/page2"}},
        {"event_type": "click", "user_id": "user1", "data": {"element": "button1"}}
    ]
    
    async with AsyncAnalyticsTracker(
        api_url="https://api.redis-analytics.com",
        api_key="your_api_key"
    ) as tracker:
        result = await tracker.track_events_batch(events)
        print(f"Batch result: {result}")

if __name__ == "__main__":
    asyncio.run(track_multiple_events())
```

This integration guide provides comprehensive examples for integrating the Redis Analytics Pipeline with various systems and use cases. The examples cover web applications, mobile apps, e-commerce platforms, IoT devices, and real-time dashboards, along with best practices for error handling and performance optimization. 