# Redis Analytics Pipeline - Use Cases Guide

## Overview

This guide demonstrates how to use the Redis Analytics Pipeline for various real-world scenarios and industry applications.

## E-commerce Analytics

### Product Performance Tracking

```python
from src.utils.redis_analytics_client import RedisAnalyticsClient
from datetime import datetime, timedelta

class EcommerceAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    def track_product_view(self, user_id: str, product_id: str, category: str):
        """Track product view event."""
        event = {
            "event_type": "product_view",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "product_id": product_id,
                "category": category,
                "session_id": self._get_session_id()
            }
        }
        return self.client.submit_event(event)
    
    def track_purchase(self, user_id: str, order_id: str, items: list, total: float):
        """Track purchase event."""
        event = {
            "event_type": "purchase",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "order_id": order_id,
                "items": items,
                "total_amount": total,
                "currency": "USD"
            }
        }
        return self.client.submit_event(event)
    
    def get_product_analytics(self, product_id: str, days: int = 30):
        """Get analytics for specific product."""
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=days)
        
        return self.client.get_analytics(
            start_time=start_date,
            end_time=end_date,
            filters={"product_id": product_id}
        )

# Usage
analytics = EcommerceAnalytics("your_api_key")

# Track product view
analytics.track_product_view("user123", "prod456", "Electronics")

# Track purchase
items = [{"product_id": "prod456", "quantity": 2, "price": 99.99}]
analytics.track_purchase("user123", "order789", items, 199.98)

# Get product analytics
product_analytics = analytics.get_product_analytics("prod456", days=7)
```

## Web Application Analytics

### User Behavior Tracking

```python
class WebAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    def track_page_view(self, user_id: str, page_url: str, referrer: str = None):
        """Track page view event."""
        event = {
            "event_type": "page_view",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "url": page_url,
                "referrer": referrer,
                "user_agent": self._get_user_agent()
            }
        }
        return self.client.submit_event(event)
    
    def track_user_action(self, user_id: str, action: str, element_id: str = None):
        """Track user action event."""
        event = {
            "event_type": "user_action",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "action": action,
                "element_id": element_id,
                "page_url": self._get_current_page()
            }
        }
        return self.client.submit_event(event)
    
    def get_user_journey(self, user_id: str, days: int = 7):
        """Get user journey analytics."""
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=days)
        
        return self.client.get_events(
            user_id=user_id,
            start_time=start_date,
            end_time=end_date
        )

# Usage
web_analytics = WebAnalytics("your_api_key")

# Track page view
web_analytics.track_page_view("user123", "/products", "https://google.com")

# Track user action
web_analytics.track_user_action("user123", "click", "add-to-cart-button")

# Get user journey
journey = web_analytics.get_user_journey("user123")
```

## IoT Device Analytics

### Sensor Data Processing

```python
import asyncio
from typing import Dict, Any

class IoTAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    async def track_sensor_reading(self, device_id: str, sensor_type: str, value: float, unit: str):
        """Track sensor reading event."""
        event = {
            "event_type": "sensor_reading",
            "user_id": device_id,  # Use device_id as user_id
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "sensor_type": sensor_type,
                "value": value,
                "unit": unit,
                "device_id": device_id
            }
        }
        return await self.client.submit_event_async(event)
    
    async def track_device_status(self, device_id: str, status: str, battery_level: int = None):
        """Track device status event."""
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
        return await self.client.submit_event_async(event)
    
    async def get_device_analytics(self, device_id: str, hours: int = 24):
        """Get device analytics."""
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(hours=hours)
        
        return await self.client.get_analytics_async(
            start_time=start_date,
            end_time=end_date,
            filters={"device_id": device_id}
        )

# Usage
async def main():
    iot_analytics = IoTAnalytics("your_api_key")
    
    # Track temperature reading
    await iot_analytics.track_sensor_reading(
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
    
    # Get device analytics
    analytics = await iot_analytics.get_device_analytics("sensor001", hours=24)

if __name__ == "__main__":
    asyncio.run(main())
```

## Mobile App Analytics

### App Usage Tracking

```python
class MobileAppAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    def track_app_open(self, user_id: str, app_version: str, device_info: Dict[str, Any]):
        """Track app open event."""
        event = {
            "event_type": "app_open",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "app_version": app_version,
                "device_type": device_info.get("type"),
                "os_version": device_info.get("os_version"),
                "screen_resolution": device_info.get("screen_resolution")
            }
        }
        return self.client.submit_event(event)
    
    def track_screen_view(self, user_id: str, screen_name: str, duration: int = None):
        """Track screen view event."""
        event = {
            "event_type": "screen_view",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "screen_name": screen_name,
                "duration_seconds": duration
            }
        }
        return self.client.submit_event(event)
    
    def track_feature_usage(self, user_id: str, feature_name: str, usage_data: Dict[str, Any] = None):
        """Track feature usage event."""
        event = {
            "event_type": "feature_usage",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "feature_name": feature_name,
                "usage_data": usage_data or {}
            }
        }
        return self.client.submit_event(event)

# Usage
mobile_analytics = MobileAppAnalytics("your_api_key")

# Track app open
device_info = {
    "type": "iPhone",
    "os_version": "iOS 15.0",
    "screen_resolution": "1170x2532"
}
mobile_analytics.track_app_open("user123", "1.0.0", device_info)

# Track screen view
mobile_analytics.track_screen_view("user123", "ProductDetail", 45)

# Track feature usage
mobile_analytics.track_feature_usage("user123", "search", {
    "query": "widget",
    "results_count": 15
})
```

## Real-time Dashboard

### Live Analytics Dashboard

```python
import asyncio
from datetime import datetime, timedelta

class RealTimeDashboard:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    async def get_realtime_metrics(self):
        """Get real-time metrics for dashboard."""
        end_time = datetime.utcnow()
        start_time = end_time - timedelta(hours=1)
        
        return await self.client.get_analytics_async(
            start_time=start_time,
            end_time=end_time,
            window_type="1m"
        )
    
    async def get_user_activity(self, user_id: str):
        """Get user activity for specific user."""
        end_time = datetime.utcnow()
        start_time = end_time - timedelta(days=1)
        
        return await self.client.get_events_async(
            user_id=user_id,
            start_time=start_time,
            end_time=end_time
        )
    
    async def get_system_health(self):
        """Get system health metrics."""
        return await self.client.get_health_async()

# Usage
async def update_dashboard():
    dashboard = RealTimeDashboard("your_api_key")
    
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

## Batch Processing

### High-Volume Data Processing

```python
class BatchAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
        self.batch_size = 1000
        self.current_batch = []
    
    def add_event(self, event: Dict[str, Any]):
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
        result = self.client.submit_batch_events(batch_data)
        
        self.current_batch = []
        return result
    
    def __del__(self):
        """Flush remaining events on cleanup."""
        if self.current_batch:
            self.flush_batch()

# Usage
batch_analytics = BatchAnalytics("your_api_key")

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

## Custom Analytics

### Business-Specific Metrics

```python
class CustomAnalytics:
    def __init__(self, api_key: str):
        self.client = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key=api_key
        )
    
    def track_custom_metric(self, metric_name: str, value: float, tags: Dict[str, str] = None):
        """Track custom business metric."""
        event = {
            "event_type": "custom_metric",
            "user_id": "system",  # System-level metric
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "metric_name": metric_name,
                "value": value,
                "tags": tags or {}
            }
        }
        return self.client.submit_event(event)
    
    def track_business_event(self, event_name: str, user_id: str, event_data: Dict[str, Any]):
        """Track business-specific event."""
        event = {
            "event_type": "business_event",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "event_name": event_name,
                **event_data
            }
        }
        return self.client.submit_event(event)
    
    def get_custom_analytics(self, metric_name: str, start_date: datetime, end_date: datetime):
        """Get analytics for custom metric."""
        return self.client.get_analytics(
            start_time=start_date,
            end_time=end_date,
            filters={"metric_name": metric_name}
        )

# Usage
custom_analytics = CustomAnalytics("your_api_key")

# Track custom metric
custom_analytics.track_custom_metric(
    metric_name="revenue_per_user",
    value=25.50,
    tags={"region": "US", "product": "premium"}
)

# Track business event
custom_analytics.track_business_event(
    event_name="subscription_renewed",
    user_id="user123",
    event_data={
        "plan": "premium",
        "amount": 99.99,
        "renewal_count": 3
    }
)

# Get custom analytics
end_date = datetime.utcnow()
start_date = end_date - timedelta(days=30)
analytics = custom_analytics.get_custom_analytics("revenue_per_user", start_date, end_date)
```

## Integration Examples

### Flask Web Application

```python
from flask import Flask, request, jsonify
from src.utils.redis_analytics_client import RedisAnalyticsClient

app = Flask(__name__)

# Initialize analytics client
analytics = RedisAnalyticsClient(
    base_url="https://api.redis-analytics.com",
    api_key="your_api_key"
)

@app.route('/track', methods=['POST'])
def track_event():
    """Track event from web application."""
    data = request.json
    user_id = data.get('user_id')
    event_type = data.get('event_type')
    
    event = {
        "event_type": event_type,
        "user_id": user_id,
        "timestamp": datetime.utcnow().isoformat(),
        "data": data.get('data', {}),
        "session_id": request.cookies.get('session_id')
    }
    
    result = analytics.submit_event(event)
    return jsonify(result)

@app.route('/analytics', methods=['GET'])
def get_analytics():
    """Get analytics data."""
    days = int(request.args.get('days', 7))
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=days)
    
    analytics_data = analytics.get_analytics(
        start_time=start_date,
        end_time=end_date
    )
    
    return jsonify(analytics_data)

if __name__ == "__main__":
    app.run(debug=True, port=5000)
```

### Django Middleware

```python
# middleware.py
from django.utils.deprecation import MiddlewareMixin
from src.utils.redis_analytics_client import RedisAnalyticsClient
from datetime import datetime

class AnalyticsMiddleware(MiddlewareMixin):
    def __init__(self, get_response):
        super().__init__(get_response)
        self.analytics = RedisAnalyticsClient(
            base_url="https://api.redis-analytics.com",
            api_key="your_api_key"
        )
    
    def process_request(self, request):
        """Track page view on request."""
        if request.user.is_authenticated:
            event = {
                "event_type": "page_view",
                "user_id": str(request.user.id),
                "timestamp": datetime.utcnow().isoformat(),
                "data": {
                    "url": request.path,
                    "method": request.method,
                    "user_agent": request.META.get('HTTP_USER_AGENT', '')
                }
            }
            
            # Submit event asynchronously
            self.analytics.submit_event_async(event)
        
        return None
```

This use cases guide demonstrates how to integrate and use the Redis Analytics Pipeline for various real-world scenarios, from e-commerce and web applications to IoT devices and mobile apps. Each example shows practical implementation patterns that can be adapted to your specific needs. 