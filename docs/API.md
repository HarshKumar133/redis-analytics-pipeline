# Redis Analytics Pipeline - API Documentation

## Overview

The Redis Analytics Pipeline provides a comprehensive REST API for managing and monitoring the analytics pipeline, querying processed data, and generating real-time insights. The API is built using FastAPI and provides both synchronous and asynchronous endpoints.

## Base URL

```
Production: https://api.redis-analytics.com
Staging: https://staging-api.redis-analytics.com
Development: http://localhost:8000
```

## Authentication

### API Key Authentication
Most endpoints require an API key to be included in the request header:

```bash
Authorization: Bearer YOUR_API_KEY
```

### Service Account Authentication
For service-to-service communication, use service account credentials:

```bash
Authorization: Bearer $(gcloud auth print-access-token)
```

## API Endpoints

### Health and Status

#### GET /health
Check the overall health status of the pipeline.

**Response:**
```json
{
  "status": "healthy",
  "timestamp": "2023-12-01T10:30:00Z",
  "version": "1.0.0",
  "components": {
    "redis": "healthy",
    "bigquery": "healthy",
    "prometheus": "healthy"
  }
}
```

#### GET /health/redis
Check Redis connection and health.

**Response:**
```json
{
  "status": "healthy",
  "connection": {
    "host": "redis-host",
    "port": 6379,
    "latency_ms": 0.5
  },
  "streams": {
    "total_streams": 5,
    "total_messages": 1500000
  }
}
```

#### GET /health/bigquery
Check BigQuery connection and health.

**Response:**
```json
{
  "status": "healthy",
  "connection": {
    "project_id": "your-project",
    "dataset": "analytics",
    "latency_ms": 25.3
  },
  "tables": {
    "events": {
      "row_count": 5000000,
      "size_bytes": 1073741824
    },
    "aggregations": {
      "row_count": 100000,
      "size_bytes": 536870912
    }
  }
}
```

### Metrics and Monitoring

#### GET /metrics
Get Prometheus-formatted metrics.

**Response:**
```text
# HELP redis_analytics_events_processed_total Total number of events processed
# TYPE redis_analytics_events_processed_total counter
redis_analytics_events_processed_total{event_type="page_view"} 2500000
redis_analytics_events_processed_total{event_type="click"} 1500000
redis_analytics_events_processed_total{event_type="api_call"} 1000000

# HELP redis_analytics_processing_latency_seconds Event processing latency
# TYPE redis_analytics_processing_latency_seconds histogram
redis_analytics_processing_latency_seconds_bucket{le="0.001"} 1000
redis_analytics_processing_latency_seconds_bucket{le="0.01"} 5000
redis_analytics_processing_latency_seconds_bucket{le="0.1"} 10000
```

#### GET /metrics/summary
Get a summary of key metrics.

**Response:**
```json
{
  "events_processed": {
    "total": 5000000,
    "per_minute": 50000,
    "per_hour": 3000000
  },
  "latency": {
    "average_ms": 25.5,
    "p95_ms": 45.2,
    "p99_ms": 78.9
  },
  "errors": {
    "total": 150,
    "rate_percent": 0.003
  },
  "throughput": {
    "current_events_per_second": 833,
    "peak_events_per_second": 1200
  }
}
```

### Event Management

#### POST /events
Submit a single event to the pipeline.

**Request Body:**
```json
{
  "event_type": "page_view",
  "user_id": "user123",
  "session_id": "session456",
  "timestamp": "2023-12-01T10:30:00Z",
  "data": {
    "url": "https://example.com/page",
    "referrer": "https://google.com",
    "user_agent": "Mozilla/5.0...",
    "ip_address": "192.168.1.1"
  }
}
```

**Response:**
```json
{
  "event_id": "evt_abc123",
  "status": "accepted",
  "timestamp": "2023-12-01T10:30:00Z",
  "processing_time_ms": 5.2
}
```

#### POST /events/batch
Submit multiple events in a batch.

**Request Body:**
```json
{
  "events": [
    {
      "event_type": "page_view",
      "user_id": "user123",
      "session_id": "session456",
      "data": {
        "url": "https://example.com/page1"
      }
    },
    {
      "event_type": "click",
      "user_id": "user123",
      "session_id": "session456",
      "data": {
        "element_id": "button1",
        "coordinates": {"x": 100, "y": 200}
      }
    }
  ]
}
```

**Response:**
```json
{
  "batch_id": "batch_xyz789",
  "events_processed": 2,
  "status": "accepted",
  "timestamp": "2023-12-01T10:30:00Z"
}
```

### Data Querying

#### GET /events
Query processed events with filtering and pagination.

**Query Parameters:**
- `event_type`: Filter by event type
- `user_id`: Filter by user ID
- `start_time`: Start timestamp (ISO 8601)
- `end_time`: End timestamp (ISO 8601)
- `limit`: Number of results (max 1000)
- `offset`: Pagination offset

**Example Request:**
```bash
GET /events?event_type=page_view&start_time=2023-12-01T00:00:00Z&limit=100
```

**Response:**
```json
{
  "events": [
    {
      "event_id": "evt_abc123",
      "event_type": "page_view",
      "user_id": "user123",
      "session_id": "session456",
      "timestamp": "2023-12-01T10:30:00Z",
      "data": {
        "url": "https://example.com/page",
        "referrer": "https://google.com"
      }
    }
  ],
  "pagination": {
    "total": 5000000,
    "limit": 100,
    "offset": 0,
    "has_more": true
  }
}
```

#### GET /aggregations
Query aggregated analytics data.

**Query Parameters:**
- `aggregation_type`: Type of aggregation (hourly, daily, weekly)
- `metric`: Metric to aggregate (events, users, sessions)
- `start_time`: Start timestamp (ISO 8601)
- `end_time`: End timestamp (ISO 8601)
- `group_by`: Group by field (event_type, user_id, etc.)

**Example Request:**
```bash
GET /aggregations?aggregation_type=hourly&metric=events&start_time=2023-12-01T00:00:00Z&end_time=2023-12-01T23:59:59Z
```

**Response:**
```json
{
  "aggregations": [
    {
      "timestamp": "2023-12-01T10:00:00Z",
      "metric": "events",
      "value": 50000,
      "event_type": "page_view"
    },
    {
      "timestamp": "2023-12-01T10:00:00Z",
      "metric": "events",
      "value": 30000,
      "event_type": "click"
    }
  ],
  "summary": {
    "total_events": 800000,
    "unique_users": 15000,
    "unique_sessions": 25000
  }
}
```

### Analytics and Insights

#### GET /analytics/overview
Get high-level analytics overview.

**Response:**
```json
{
  "timeframe": {
    "start": "2023-12-01T00:00:00Z",
    "end": "2023-12-01T23:59:59Z"
  },
  "metrics": {
    "total_events": 5000000,
    "unique_users": 150000,
    "unique_sessions": 250000,
    "avg_session_duration_minutes": 8.5
  },
  "event_distribution": {
    "page_view": 2500000,
    "click": 1500000,
    "api_call": 800000,
    "error": 200000
  },
  "top_pages": [
    {
      "url": "/home",
      "views": 500000,
      "unique_users": 75000
    },
    {
      "url": "/products",
      "views": 300000,
      "unique_users": 45000
    }
  ]
}
```

#### GET /analytics/trends
Get trend analysis for specified metrics.

**Query Parameters:**
- `metric`: Metric to analyze (events, users, sessions)
- `period`: Time period (hour, day, week, month)
- `start_time`: Start timestamp (ISO 8601)
- `end_time`: End timestamp (ISO 8601)

**Response:**
```json
{
  "metric": "events",
  "period": "hour",
  "trends": [
    {
      "timestamp": "2023-12-01T10:00:00Z",
      "value": 50000,
      "change_percent": 5.2
    },
    {
      "timestamp": "2023-12-01T11:00:00Z",
      "value": 52000,
      "change_percent": 4.0
    }
  ],
  "analysis": {
    "trend_direction": "increasing",
    "avg_growth_rate": 3.6,
    "seasonality": "daily_peak"
  }
}
```

#### GET /analytics/performance
Get performance analytics and bottlenecks.

**Response:**
```json
{
  "system_performance": {
    "redis_latency_ms": {
      "avg": 0.5,
      "p95": 1.2,
      "p99": 2.1
    },
    "bigquery_latency_ms": {
      "avg": 25.3,
      "p95": 45.8,
      "p99": 78.9
    },
    "processing_latency_ms": {
      "avg": 15.2,
      "p95": 35.6,
      "p99": 65.4
    }
  },
  "throughput": {
    "events_per_second": 833,
    "events_per_minute": 50000,
    "peak_throughput": 1200
  },
  "bottlenecks": [
    {
      "component": "bigquery_writes",
      "severity": "medium",
      "description": "Batch writes occasionally exceed 100ms"
    }
  ]
}
```

### Pipeline Management

#### GET /pipeline/status
Get current pipeline status and configuration.

**Response:**
```json
{
  "status": "running",
  "uptime_seconds": 86400,
  "components": {
    "producers": {
      "status": "active",
      "count": 3,
      "events_per_second": 833
    },
    "consumers": {
      "status": "active",
      "count": 5,
      "lag_seconds": 0.5
    },
    "aggregators": {
      "status": "active",
      "count": 2,
      "last_aggregation": "2023-12-01T10:29:30Z"
    }
  },
  "configuration": {
    "batch_size": 1000,
    "flush_interval_seconds": 30,
    "max_retries": 3
  }
}
```

#### POST /pipeline/scale
Scale pipeline components.

**Request Body:**
```json
{
  "component": "consumers",
  "replicas": 10,
  "reason": "high_load"
}
```

**Response:**
```json
{
  "status": "scaling",
  "component": "consumers",
  "current_replicas": 5,
  "target_replicas": 10,
  "estimated_duration_seconds": 30
}
```

#### POST /pipeline/pause
Pause event processing.

**Response:**
```json
{
  "status": "paused",
  "timestamp": "2023-12-01T10:30:00Z",
  "reason": "maintenance"
}
```

#### POST /pipeline/resume
Resume event processing.

**Response:**
```json
{
  "status": "running",
  "timestamp": "2023-12-01T10:35:00Z"
}
```

### Error Management

#### GET /errors
Get error logs and statistics.

**Query Parameters:**
- `severity`: Error severity (error, warning, info)
- `component`: Component that generated the error
- `start_time`: Start timestamp (ISO 8601)
- `end_time`: End timestamp (ISO 8601)
- `limit`: Number of results (max 1000)

**Response:**
```json
{
  "errors": [
    {
      "error_id": "err_xyz123",
      "timestamp": "2023-12-01T10:30:00Z",
      "severity": "error",
      "component": "bigquery_client",
      "message": "Connection timeout",
      "details": {
        "operation": "insert_rows",
        "retry_count": 3,
        "latency_ms": 5000
      }
    }
  ],
  "statistics": {
    "total_errors": 150,
    "error_rate_percent": 0.003,
    "most_common_error": "connection_timeout"
  }
}
```

## Error Responses

### Standard Error Format
```json
{
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "Invalid event data",
    "details": {
      "field": "event_type",
      "value": "invalid_type",
      "allowed_values": ["page_view", "click", "api_call"]
    }
  },
  "timestamp": "2023-12-01T10:30:00Z",
  "request_id": "req_abc123"
}
```

### Common Error Codes
- `VALIDATION_ERROR`: Invalid request data
- `AUTHENTICATION_ERROR`: Invalid or missing authentication
- `AUTHORIZATION_ERROR`: Insufficient permissions
- `RATE_LIMIT_EXCEEDED`: Too many requests
- `SERVICE_UNAVAILABLE`: Service temporarily unavailable
- `INTERNAL_ERROR`: Internal server error

## Rate Limiting

### Limits
- **Standard API**: 1000 requests per minute
- **Batch API**: 100 requests per minute
- **Admin API**: 100 requests per minute

### Headers
```
X-RateLimit-Limit: 1000
X-RateLimit-Remaining: 950
X-RateLimit-Reset: 1640995200
```

## Webhooks

### Event Processing Webhooks
Configure webhooks to receive real-time notifications about event processing.

#### POST /webhooks/configure
Configure webhook endpoints.

**Request Body:**
```json
{
  "url": "https://your-app.com/webhook",
  "events": ["event_processed", "error_occurred"],
  "secret": "webhook_secret_123"
}
```

**Response:**
```json
{
  "webhook_id": "webhook_abc123",
  "status": "active",
  "url": "https://your-app.com/webhook",
  "events": ["event_processed", "error_occurred"]
}
```

### Webhook Payload Format
```json
{
  "event": "event_processed",
  "timestamp": "2023-12-01T10:30:00Z",
  "data": {
    "event_id": "evt_abc123",
    "event_type": "page_view",
    "processing_time_ms": 15.2
  },
  "signature": "sha256=abc123..."
}
```

## SDKs and Libraries

### Python SDK
```python
from redis_analytics import AnalyticsClient

client = AnalyticsClient(api_key="your_api_key")

# Submit event
event = {
    "event_type": "page_view",
    "user_id": "user123",
    "data": {"url": "https://example.com"}
}
response = client.submit_event(event)

# Query analytics
analytics = client.get_analytics(
    start_time="2023-12-01T00:00:00Z",
    end_time="2023-12-01T23:59:59Z"
)
```

### JavaScript SDK
```javascript
import { AnalyticsClient } from '@redis-analytics/sdk';

const client = new AnalyticsClient({ apiKey: 'your_api_key' });

// Submit event
const event = {
    event_type: 'page_view',
    user_id: 'user123',
    data: { url: 'https://example.com' }
};
const response = await client.submitEvent(event);

// Query analytics
const analytics = await client.getAnalytics({
    startTime: '2023-12-01T00:00:00Z',
    endTime: '2023-12-01T23:59:59Z'
});
```

## OpenAPI Specification

The complete OpenAPI 3.0 specification is available at:

```
GET /openapi.json
```

This provides interactive documentation and allows for automatic client generation.

## Support and Documentation

- **API Documentation**: https://docs.redis-analytics.com/api
- **SDK Documentation**: https://docs.redis-analytics.com/sdk
- **Support**: support@redis-analytics.com
- **Status Page**: https://status.redis-analytics.com 