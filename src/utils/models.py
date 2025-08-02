"""
Data models and event schemas for the Redis Analytics Pipeline.
Provides type-safe data structures with validation and serialization.
"""

import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any, Union
from enum import Enum

from pydantic import BaseModel, Field, validator, root_validator
import numpy as np


class EventType(str, Enum):
    """Enumeration of supported event types."""
    PAGE_VIEW = "page_view"
    CLICK = "click"
    SCROLL = "scroll"
    FORM_SUBMIT = "form_submit"
    API_CALL = "api_call"
    ERROR = "error"
    PERFORMANCE = "performance"
    USER_ACTION = "user_action"
    SYSTEM_EVENT = "system_event"
    CUSTOM = "custom"


class EventPriority(str, Enum):
    """Event priority levels."""
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    CRITICAL = "critical"


class EventStatus(str, Enum):
    """Event processing status."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRY = "retry"


class BaseEvent(BaseModel):
    """Base event model with common fields."""
    
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    correlation_id: Optional[str] = None
    session_id: Optional[str] = None
    user_id: Optional[str] = None
    version: str = Field(default="1.0.0")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            np.ndarray: lambda v: v.tolist(),
            np.integer: lambda v: int(v),
            np.floating: lambda v: float(v),
        }
    
    @validator('timestamp', pre=True)
    def parse_timestamp(cls, v):
        """Parse timestamp from various formats."""
        if isinstance(v, str):
            return datetime.fromisoformat(v.replace('Z', '+00:00'))
        return v
    
    @root_validator
    def validate_event(cls, values):
        """Validate event data."""
        if values.get('timestamp') and values['timestamp'].tzinfo is None:
            values['timestamp'] = values['timestamp'].replace(tzinfo=timezone.utc)
        return values


class PageViewEvent(BaseEvent):
    """Page view event model."""
    
    event_type: EventType = EventType.PAGE_VIEW
    url: str
    referrer: Optional[str] = None
    title: Optional[str] = None
    load_time: Optional[float] = None
    user_agent: Optional[str] = None
    ip_address: Optional[str] = None
    geo_location: Optional[Dict[str, Any]] = None
    
    @validator('url')
    def validate_url(cls, v):
        """Validate URL format."""
        if not v.startswith(('http://', 'https://', '/')):
            raise ValueError('URL must start with http://, https://, or /')
        return v


class ClickEvent(BaseEvent):
    """Click event model."""
    
    event_type: EventType = EventType.CLICK
    element_id: Optional[str] = None
    element_class: Optional[str] = None
    element_tag: Optional[str] = None
    element_text: Optional[str] = None
    coordinates: Optional[Dict[str, int]] = None
    page_url: str
    
    @validator('coordinates')
    def validate_coordinates(cls, v):
        """Validate coordinate format."""
        if v and not all(key in v for key in ['x', 'y']):
            raise ValueError('Coordinates must contain x and y values')
        return v


class ScrollEvent(BaseEvent):
    """Scroll event model."""
    
    event_type: EventType = EventType.SCROLL
    scroll_depth: float = Field(ge=0, le=100)
    scroll_direction: str = Field(regex='^(up|down)$')
    page_url: str
    element_id: Optional[str] = None


class FormSubmitEvent(BaseEvent):
    """Form submission event model."""
    
    event_type: EventType = EventType.FORM_SUBMIT
    form_id: str
    form_action: str
    form_method: str = Field(regex='^(GET|POST|PUT|DELETE)$')
    field_count: int = Field(ge=0)
    success: bool
    validation_errors: Optional[List[str]] = None


class ApiCallEvent(BaseEvent):
    """API call event model."""
    
    event_type: EventType = EventType.API_CALL
    endpoint: str
    method: str = Field(regex='^(GET|POST|PUT|DELETE|PATCH)$')
    status_code: int
    response_time: float
    request_size: Optional[int] = None
    response_size: Optional[int] = None
    error_message: Optional[str] = None
    
    @validator('status_code')
    def validate_status_code(cls, v):
        """Validate HTTP status code."""
        if not 100 <= v <= 599:
            raise ValueError('Status code must be between 100 and 599')
        return v


class ErrorEvent(BaseEvent):
    """Error event model."""
    
    event_type: EventType = EventType.ERROR
    error_type: str
    error_message: str
    stack_trace: Optional[str] = None
    severity: EventPriority = EventPriority.NORMAL
    component: Optional[str] = None
    page_url: Optional[str] = None


class PerformanceEvent(BaseEvent):
    """Performance event model."""
    
    event_type: EventType = EventType.PERFORMANCE
    metric_name: str
    metric_value: float
    unit: str
    page_url: Optional[str] = None
    component: Optional[str] = None
    
    @validator('metric_value')
    def validate_metric_value(cls, v):
        """Validate metric value is numeric."""
        if not isinstance(v, (int, float)):
            raise ValueError('Metric value must be numeric')
        return float(v)


class UserActionEvent(BaseEvent):
    """User action event model."""
    
    event_type: EventType = EventType.USER_ACTION
    action_name: str
    action_data: Optional[Dict[str, Any]] = None
    page_url: str
    element_id: Optional[str] = None
    element_class: Optional[str] = None


class SystemEvent(BaseEvent):
    """System event model."""
    
    event_type: EventType = EventType.SYSTEM_EVENT
    component: str
    event_name: str
    event_data: Optional[Dict[str, Any]] = None
    severity: EventPriority = EventPriority.NORMAL


class CustomEvent(BaseEvent):
    """Custom event model for user-defined events."""
    
    event_type: EventType = EventType.CUSTOM
    custom_type: str
    custom_data: Dict[str, Any] = Field(default_factory=dict)
    
    @validator('custom_type')
    def validate_custom_type(cls, v):
        """Validate custom type is not empty."""
        if not v.strip():
            raise ValueError('Custom type cannot be empty')
        return v.strip()


class EventMetadata(BaseModel):
    """Metadata for events."""
    
    source: str
    version: str
    environment: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    tags: List[str] = Field(default_factory=list)
    attributes: Dict[str, Any] = Field(default_factory=dict)


class ProcessedEvent(BaseModel):
    """Processed event with additional metadata."""
    
    event: BaseEvent
    metadata: EventMetadata
    processing_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    status: EventStatus = EventStatus.PENDING
    retry_count: int = 0
    error_message: Optional[str] = None
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
        }


class BatchEvent(BaseModel):
    """Batch of events for processing."""
    
    batch_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    events: List[ProcessedEvent]
    batch_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_stream: str
    consumer_name: str
    
    @validator('events')
    def validate_events(cls, v):
        """Validate batch has events."""
        if not v:
            raise ValueError('Batch must contain at least one event')
        return v


class AggregationResult(BaseModel):
    """Result of data aggregation."""
    
    aggregation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    aggregation_type: str
    time_window: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metrics: Dict[str, Union[int, float, str]]
    dimensions: Dict[str, Any]
    event_count: int
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            np.ndarray: lambda v: v.tolist(),
            np.integer: lambda v: int(v),
            np.floating: lambda v: float(v),
        }


class HealthCheck(BaseModel):
    """Health check response model."""
    
    status: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    version: str
    uptime: float
    components: Dict[str, Dict[str, Any]]
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
        }


class MetricsResponse(BaseModel):
    """Metrics response model."""
    
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metrics: Dict[str, Any]
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
        }


# Event factory functions
def create_page_view_event(
    url: str,
    user_id: Optional[str] = None,
    session_id: Optional[str] = None,
    **kwargs
) -> PageViewEvent:
    """Create a page view event."""
    return PageViewEvent(
        url=url,
        user_id=user_id,
        session_id=session_id,
        **kwargs
    )


def create_click_event(
    page_url: str,
    user_id: Optional[str] = None,
    session_id: Optional[str] = None,
    **kwargs
) -> ClickEvent:
    """Create a click event."""
    return ClickEvent(
        page_url=page_url,
        user_id=user_id,
        session_id=session_id,
        **kwargs
    )


def create_api_call_event(
    endpoint: str,
    method: str,
    status_code: int,
    response_time: float,
    user_id: Optional[str] = None,
    **kwargs
) -> ApiCallEvent:
    """Create an API call event."""
    return ApiCallEvent(
        endpoint=endpoint,
        method=method,
        status_code=status_code,
        response_time=response_time,
        user_id=user_id,
        **kwargs
    )


def create_error_event(
    error_type: str,
    error_message: str,
    user_id: Optional[str] = None,
    **kwargs
) -> ErrorEvent:
    """Create an error event."""
    return ErrorEvent(
        error_type=error_type,
        error_message=error_message,
        user_id=user_id,
        **kwargs
    )


def create_custom_event(
    custom_type: str,
    custom_data: Dict[str, Any],
    user_id: Optional[str] = None,
    **kwargs
) -> CustomEvent:
    """Create a custom event."""
    return CustomEvent(
        custom_type=custom_type,
        custom_data=custom_data,
        user_id=user_id,
        **kwargs
    )


# Event validation functions
def validate_event_data(event_data: Dict[str, Any]) -> BaseEvent:
    """Validate and create event from dictionary data."""
    event_type = event_data.get('event_type')
    
    if not event_type:
        raise ValueError('Event type is required')
    
    event_classes = {
        EventType.PAGE_VIEW: PageViewEvent,
        EventType.CLICK: ClickEvent,
        EventType.SCROLL: ScrollEvent,
        EventType.FORM_SUBMIT: FormSubmitEvent,
        EventType.API_CALL: ApiCallEvent,
        EventType.ERROR: ErrorEvent,
        EventType.PERFORMANCE: PerformanceEvent,
        EventType.USER_ACTION: UserActionEvent,
        EventType.SYSTEM_EVENT: SystemEvent,
        EventType.CUSTOM: CustomEvent,
    }
    
    event_class = event_classes.get(event_type)
    if not event_class:
        raise ValueError(f'Unknown event type: {event_type}')
    
    return event_class(**event_data)


def serialize_event(event: BaseEvent) -> Dict[str, Any]:
    """Serialize event to dictionary."""
    return event.dict()


def deserialize_event(event_data: Dict[str, Any]) -> BaseEvent:
    """Deserialize event from dictionary."""
    return validate_event_data(event_data) 