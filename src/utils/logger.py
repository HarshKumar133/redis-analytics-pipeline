"""
Structured logging configuration for the Redis Analytics Pipeline.
Provides correlation IDs, structured output, and integration with monitoring systems.
"""

import logging
import sys
import uuid
from contextvars import ContextVar
from typing import Any, Dict, Optional
from datetime import datetime

import structlog
from structlog.stdlib import LoggerFactory


# Context variable for correlation ID
correlation_id: ContextVar[Optional[str]] = ContextVar("correlation_id", default=None)


def get_correlation_id() -> str:
    """Get the current correlation ID or generate a new one."""
    current_id = correlation_id.get()
    if current_id is None:
        current_id = str(uuid.uuid4())
        correlation_id.set(current_id)
    return current_id


def set_correlation_id(corr_id: str) -> None:
    """Set the correlation ID for the current context."""
    correlation_id.set(corr_id)


class CorrelationIdProcessor:
    """Structlog processor to add correlation ID to log entries."""
    
    def __call__(self, logger, method_name, event_dict):
        event_dict["correlation_id"] = get_correlation_id()
        return event_dict


class TimestampProcessor:
    """Structlog processor to add ISO timestamp to log entries."""
    
    def __call__(self, logger, method_name, event_dict):
        event_dict["timestamp"] = datetime.utcnow().isoformat()
        return event_dict


def setup_logging(
    log_level: str = "INFO",
    service_name: str = "redis-analytics-pipeline",
    service_version: str = "1.0.0",
    environment: str = "development"
) -> None:
    """
    Setup structured logging with correlation IDs and monitoring integration.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        service_name: Name of the service for logging
        service_version: Version of the service
        environment: Environment (development, staging, production)
    """
    
    # Configure structlog
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            TimestampProcessor(),
            CorrelationIdProcessor(),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.processors.JSONRenderer() if environment == "production" else structlog.dev.ConsoleRenderer()
        ],
        context_class=dict,
        logger_factory=LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    
    # Configure standard library logging
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, log_level.upper()),
    )
    
    # Create root logger
    logger = structlog.get_logger()
    logger.info(
        "Logging initialized",
        service_name=service_name,
        service_version=service_version,
        environment=environment,
        log_level=log_level
    )


def get_logger(name: str = None) -> structlog.BoundLogger:
    """
    Get a structured logger instance.
    
    Args:
        name: Logger name (optional)
        
    Returns:
        Configured structlog logger
    """
    return structlog.get_logger(name)


class LoggerMixin:
    """Mixin class to add logging capabilities to any class."""
    
    @property
    def logger(self) -> structlog.BoundLogger:
        """Get a logger instance for this class."""
        return get_logger(self.__class__.__name__)


def log_function_call(func):
    """Decorator to log function calls with parameters and timing."""
    def wrapper(*args, **kwargs):
        logger = get_logger(func.__module__)
        
        # Log function entry
        logger.info(
            "Function called",
            function_name=func.__name__,
            args_count=len(args),
            kwargs_count=len(kwargs)
        )
        
        try:
            result = func(*args, **kwargs)
            logger.info(
                "Function completed successfully",
                function_name=func.__name__
            )
            return result
        except Exception as e:
            logger.error(
                "Function failed",
                function_name=func.__name__,
                error=str(e),
                error_type=type(e).__name__
            )
            raise
    
    return wrapper


def log_performance(func):
    """Decorator to log function performance metrics."""
    import time
    
    def wrapper(*args, **kwargs):
        logger = get_logger(func.__module__)
        start_time = time.time()
        
        try:
            result = func(*args, **kwargs)
            execution_time = time.time() - start_time
            
            logger.info(
                "Function performance",
                function_name=func.__name__,
                execution_time_ms=execution_time * 1000
            )
            
            return result
        except Exception as e:
            execution_time = time.time() - start_time
            
            logger.error(
                "Function performance (failed)",
                function_name=func.__name__,
                execution_time_ms=execution_time * 1000,
                error=str(e)
            )
            raise
    
    return wrapper


# Initialize logging with default configuration
setup_logging() 