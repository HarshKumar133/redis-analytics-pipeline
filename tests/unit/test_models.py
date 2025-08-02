"""
Unit tests for data models and event schemas.
"""

import pytest
from datetime import datetime, timezone
from src.utils.models import (
    BaseEvent, PageViewEvent, ClickEvent, ApiCallEvent, ErrorEvent,
    PerformanceEvent, CustomEvent, EventType, EventPriority, EventStatus,
    create_page_view_event, create_click_event, create_api_call_event,
    create_error_event, create_custom_event, validate_event_data
)


class TestBaseEvent:
    """Test BaseEvent model."""
    
    def test_base_event_creation(self):
        """Test creating a base event."""
        event = BaseEvent(
            event_type=EventType.PAGE_VIEW,
            user_id="user123",
            session_id="session456"
        )
        
        assert event.event_type == EventType.PAGE_VIEW
        assert event.user_id == "user123"
        assert event.session_id == "session456"
        assert event.timestamp is not None
        assert event.event_id is not None
    
    def test_base_event_validation(self):
        """Test base event validation."""
        # Valid event
        event = BaseEvent(event_type=EventType.PAGE_VIEW)
        assert event.event_type == EventType.PAGE_VIEW
        
        # Invalid event type should raise error
        with pytest.raises(ValueError):
            BaseEvent(event_type="invalid_type")


class TestPageViewEvent:
    """Test PageViewEvent model."""
    
    def test_page_view_event_creation(self):
        """Test creating a page view event."""
        event = create_page_view_event(
            url="https://example.com",
            user_id="user123",
            session_id="session456"
        )
        
        assert event.event_type == EventType.PAGE_VIEW
        assert event.url == "https://example.com"
        assert event.user_id == "user123"
        assert event.session_id == "session456"
    
    def test_page_view_event_url_validation(self):
        """Test URL validation in page view events."""
        # Valid URLs
        valid_urls = [
            "https://example.com",
            "http://example.com",
            "/relative/path"
        ]
        
        for url in valid_urls:
            event = create_page_view_event(url=url)
            assert event.url == url
        
        # Invalid URL should raise error
        with pytest.raises(ValueError):
            create_page_view_event(url="invalid-url")


class TestClickEvent:
    """Test ClickEvent model."""
    
    def test_click_event_creation(self):
        """Test creating a click event."""
        event = create_click_event(
            page_url="https://example.com",
            user_id="user123",
            element_id="btn-submit",
            coordinates={"x": 100, "y": 200}
        )
        
        assert event.event_type == EventType.CLICK
        assert event.page_url == "https://example.com"
        assert event.element_id == "btn-submit"
        assert event.coordinates == {"x": 100, "y": 200}
    
    def test_click_event_coordinates_validation(self):
        """Test coordinate validation in click events."""
        # Valid coordinates
        event = create_click_event(
            page_url="https://example.com",
            coordinates={"x": 100, "y": 200}
        )
        assert event.coordinates == {"x": 100, "y": 200}
        
        # Invalid coordinates should raise error
        with pytest.raises(ValueError):
            create_click_event(
                page_url="https://example.com",
                coordinates={"x": 100}  # Missing y
            )


class TestApiCallEvent:
    """Test ApiCallEvent model."""
    
    def test_api_call_event_creation(self):
        """Test creating an API call event."""
        event = create_api_call_event(
            endpoint="/api/users",
            method="GET",
            status_code=200,
            response_time=0.5,
            user_id="user123"
        )
        
        assert event.event_type == EventType.API_CALL
        assert event.endpoint == "/api/users"
        assert event.method == "GET"
        assert event.status_code == 200
        assert event.response_time == 0.5
    
    def test_api_call_event_status_code_validation(self):
        """Test status code validation in API call events."""
        # Valid status codes
        valid_codes = [200, 201, 400, 404, 500]
        for code in valid_codes:
            event = create_api_call_event(
                endpoint="/api/test",
                method="GET",
                status_code=code,
                response_time=0.1
            )
            assert event.status_code == code
        
        # Invalid status code should raise error
        with pytest.raises(ValueError):
            create_api_call_event(
                endpoint="/api/test",
                method="GET",
                status_code=999,  # Invalid
                response_time=0.1
            )


class TestErrorEvent:
    """Test ErrorEvent model."""
    
    def test_error_event_creation(self):
        """Test creating an error event."""
        event = create_error_event(
            error_type="ValidationError",
            error_message="Invalid input data",
            user_id="user123",
            severity=EventPriority.HIGH
        )
        
        assert event.event_type == EventType.ERROR
        assert event.error_type == "ValidationError"
        assert event.error_message == "Invalid input data"
        assert event.severity == EventPriority.HIGH


class TestPerformanceEvent:
    """Test PerformanceEvent model."""
    
    def test_performance_event_creation(self):
        """Test creating a performance event."""
        event = PerformanceEvent(
            metric_name="page_load_time",
            metric_value=2.5,
            unit="ms",
            page_url="https://example.com"
        )
        
        assert event.event_type == EventType.PERFORMANCE
        assert event.metric_name == "page_load_time"
        assert event.metric_value == 2.5
        assert event.unit == "ms"
    
    def test_performance_event_metric_validation(self):
        """Test metric value validation in performance events."""
        # Valid metric values
        valid_values = [0.1, 1.0, 100.5, 1000]
        for value in valid_values:
            event = PerformanceEvent(
                metric_name="test_metric",
                metric_value=value,
                unit="ms"
            )
            assert event.metric_value == float(value)
        
        # Invalid metric value should raise error
        with pytest.raises(ValueError):
            PerformanceEvent(
                metric_name="test_metric",
                metric_value="invalid",  # Not numeric
                unit="ms"
            )


class TestCustomEvent:
    """Test CustomEvent model."""
    
    def test_custom_event_creation(self):
        """Test creating a custom event."""
        event = create_custom_event(
            custom_type="user_preference",
            custom_data={"theme": "dark", "language": "en"},
            user_id="user123"
        )
        
        assert event.event_type == EventType.CUSTOM
        assert event.custom_type == "user_preference"
        assert event.custom_data == {"theme": "dark", "language": "en"}
    
    def test_custom_event_type_validation(self):
        """Test custom type validation."""
        # Valid custom type
        event = create_custom_event(
            custom_type="valid_type",
            custom_data={}
        )
        assert event.custom_type == "valid_type"
        
        # Empty custom type should raise error
        with pytest.raises(ValueError):
            create_custom_event(
                custom_type="",  # Empty
                custom_data={}
            )
        
        # Whitespace-only custom type should raise error
        with pytest.raises(ValueError):
            create_custom_event(
                custom_type="   ",  # Whitespace only
                custom_data={}
            )


class TestEventValidation:
    """Test event validation functions."""
    
    def test_validate_event_data(self):
        """Test event data validation."""
        # Valid page view event data
        event_data = {
            "event_type": "page_view",
            "url": "https://example.com",
            "user_id": "user123"
        }
        
        event = validate_event_data(event_data)
        assert isinstance(event, PageViewEvent)
        assert event.url == "https://example.com"
    
    def test_validate_event_data_missing_type(self):
        """Test validation with missing event type."""
        event_data = {
            "url": "https://example.com"
        }
        
        with pytest.raises(ValueError, match="Event type is required"):
            validate_event_data(event_data)
    
    def test_validate_event_data_invalid_type(self):
        """Test validation with invalid event type."""
        event_data = {
            "event_type": "invalid_type",
            "url": "https://example.com"
        }
        
        with pytest.raises(ValueError, match="Unknown event type"):
            validate_event_data(event_data)


class TestEventSerialization:
    """Test event serialization and deserialization."""
    
    def test_event_serialization(self):
        """Test event serialization to dictionary."""
        event = create_page_view_event(
            url="https://example.com",
            user_id="user123"
        )
        
        event_dict = event.dict()
        
        assert event_dict["event_type"] == "page_view"
        assert event_dict["url"] == "https://example.com"
        assert event_dict["user_id"] == "user123"
        assert "timestamp" in event_dict
        assert "event_id" in event_dict
    
    def test_event_deserialization(self):
        """Test event deserialization from dictionary."""
        event_data = {
            "event_type": "click",
            "page_url": "https://example.com",
            "element_id": "btn-submit",
            "user_id": "user123"
        }
        
        event = validate_event_data(event_data)
        assert isinstance(event, ClickEvent)
        assert event.page_url == "https://example.com"
        assert event.element_id == "btn-submit"


class TestEventTimestamps:
    """Test event timestamp handling."""
    
    def test_timestamp_parsing(self):
        """Test timestamp parsing from various formats."""
        # ISO format string
        timestamp_str = "2023-01-01T12:00:00Z"
        event = BaseEvent(
            event_type=EventType.PAGE_VIEW,
            timestamp=timestamp_str
        )
        
        assert isinstance(event.timestamp, datetime)
        assert event.timestamp.tzinfo is not None
    
    def test_timestamp_timezone_handling(self):
        """Test timezone handling in timestamps."""
        # Naive datetime should be converted to UTC
        naive_dt = datetime(2023, 1, 1, 12, 0, 0)
        event = BaseEvent(
            event_type=EventType.PAGE_VIEW,
            timestamp=naive_dt
        )
        
        assert event.timestamp.tzinfo == timezone.utc 