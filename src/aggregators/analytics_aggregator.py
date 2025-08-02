"""
Analytics Aggregator - Advanced data aggregation and analytics processing.

This module provides comprehensive analytics aggregation capabilities including:
- Real-time event aggregation
- Statistical analysis
- Time-series aggregations
- User behavior analytics
- Performance metrics
- Custom aggregation functions
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple, Union
from collections import defaultdict, Counter
import numpy as np
import pandas as pd
from dataclasses import dataclass, field

from src.utils.models import (
    BaseEvent, ProcessedEvent, AggregationResult, EventType, EventStatus
)
from src.utils.metrics import metrics_manager
from src.utils.logger import get_logger, LoggerMixin
from src.utils.bigquery_client import get_bigquery_client

logger = get_logger(__name__)


@dataclass
class AggregationConfig:
    """Configuration for aggregation operations."""
    
    # Time windows for aggregations
    time_windows: List[str] = field(default_factory=lambda: ["1m", "5m", "15m", "1h", "1d"])
    
    # Batch processing settings
    batch_size: int = 1000
    flush_interval_seconds: int = 30
    
    # Aggregation types to perform
    aggregation_types: List[str] = field(default_factory=lambda: [
        "event_counts", "user_activity", "performance_metrics", 
        "error_analysis", "custom_metrics"
    ])
    
    # Statistical calculations
    percentiles: List[float] = field(default_factory=lambda: [50, 75, 90, 95, 99])
    
    # Memory management
    max_memory_mb: int = 512
    cleanup_interval_seconds: int = 300


@dataclass
class AggregationWindow:
    """Represents a time window for aggregation."""
    
    start_time: datetime
    end_time: datetime
    window_type: str  # "1m", "5m", "15m", "1h", "1d"
    
    def __post_init__(self):
        self.key = f"{self.window_type}_{self.start_time.isoformat()}"
    
    def contains(self, timestamp: datetime) -> bool:
        """Check if timestamp falls within this window."""
        return self.start_time <= timestamp < self.end_time


class AnalyticsAggregator(LoggerMixin):
    """
    Advanced analytics aggregator for processing events and generating insights.
    
    This aggregator performs various types of real-time and batch aggregations
    including event counting, user activity analysis, performance metrics,
    error analysis, and custom business metrics.
    """
    
    def __init__(self, config: Optional[AggregationConfig] = None):
        """Initialize the analytics aggregator."""
        self.config = config or AggregationConfig()
        self.bigquery_client = get_bigquery_client()
        
        # In-memory storage for aggregations
        self.aggregations: Dict[str, Dict] = defaultdict(dict)
        self.event_buffers: Dict[str, List[ProcessedEvent]] = defaultdict(list)
        self.user_sessions: Dict[str, Dict] = defaultdict(dict)
        
        # Performance tracking
        self.stats = {
            "events_processed": 0,
            "aggregations_generated": 0,
            "errors": 0,
            "last_cleanup": datetime.utcnow()
        }
        
        # Background tasks
        self.flush_task: Optional[asyncio.Task] = None
        self.cleanup_task: Optional[asyncio.Task] = None
        self.running = False
        
        self.logger.info("Analytics aggregator initialized", extra={
            "config": self.config.__dict__,
            "aggregation_types": self.config.aggregation_types
        })
    
    async def start(self):
        """Start the aggregator background tasks."""
        if self.running:
            return
        
        self.running = True
        self.flush_task = asyncio.create_task(self._flush_loop())
        self.cleanup_task = asyncio.create_task(self._cleanup_loop())
        
        self.logger.info("Analytics aggregator started")
    
    async def stop(self):
        """Stop the aggregator and flush remaining data."""
        if not self.running:
            return
        
        self.running = False
        
        # Cancel background tasks
        if self.flush_task:
            self.flush_task.cancel()
        if self.cleanup_task:
            self.cleanup_task.cancel()
        
        # Final flush
        await self._flush_all_aggregations()
        
        self.logger.info("Analytics aggregator stopped", extra={
            "final_stats": self.stats
        })
    
    async def process_event(self, event: ProcessedEvent):
        """Process a single event and update aggregations."""
        try:
            # Add to event buffer
            window_key = self._get_current_window_key()
            self.event_buffers[window_key].append(event)
            
            # Update real-time aggregations
            await self._update_real_time_aggregations(event)
            
            # Update user session tracking
            await self._update_user_sessions(event)
            
            # Check if buffer is full
            if len(self.event_buffers[window_key]) >= self.config.batch_size:
                await self._process_batch(window_key)
            
            self.stats["events_processed"] += 1
            metrics_manager.increment_counter("events_processed_total", {"component": "aggregator"})
            
        except Exception as e:
            self.stats["errors"] += 1
            self.logger.error("Error processing event", extra={
                "event_id": event.event_id,
                "error": str(e)
            })
            metrics_manager.increment_counter("aggregator_errors_total")
    
    async def _update_real_time_aggregations(self, event: ProcessedEvent):
        """Update real-time aggregations for the event."""
        window_key = self._get_current_window_key()
        
        # Event type counts
        event_type = event.event_type.value
        self.aggregations[window_key]["event_counts"][event_type] = \
            self.aggregations[window_key]["event_counts"].get(event_type, 0) + 1
        
        # User activity
        user_id = event.user_id
        if user_id:
            if user_id not in self.aggregations[window_key]["user_activity"]:
                self.aggregations[window_key]["user_activity"][user_id] = {
                    "event_count": 0,
                    "first_seen": event.timestamp,
                    "last_seen": event.timestamp,
                    "event_types": set()
                }
            
            user_activity = self.aggregations[window_key]["user_activity"][user_id]
            user_activity["event_count"] += 1
            user_activity["last_seen"] = event.timestamp
            user_activity["event_types"].add(event_type)
        
        # Performance metrics (if applicable)
        if hasattr(event, 'processing_time_ms'):
            processing_time = event.processing_time_ms
            if "performance_metrics" not in self.aggregations[window_key]:
                self.aggregations[window_key]["performance_metrics"] = {
                    "processing_times": [],
                    "latency_stats": {}
                }
            
            self.aggregations[window_key]["performance_metrics"]["processing_times"].append(processing_time)
        
        # Error tracking
        if event.status == EventStatus.ERROR:
            if "error_analysis" not in self.aggregations[window_key]:
                self.aggregations[window_key]["error_analysis"] = {
                    "error_count": 0,
                    "error_types": Counter()
                }
            
            self.aggregations[window_key]["error_analysis"]["error_count"] += 1
            error_type = getattr(event, 'error_type', 'unknown')
            self.aggregations[window_key]["error_analysis"]["error_types"][error_type] += 1
    
    async def _update_user_sessions(self, event: ProcessedEvent):
        """Update user session tracking."""
        user_id = event.user_id
        session_id = event.session_id
        
        if not user_id or not session_id:
            return
        
        session_key = f"{user_id}_{session_id}"
        
        if session_key not in self.user_sessions:
            self.user_sessions[session_key] = {
                "user_id": user_id,
                "session_id": session_id,
                "start_time": event.timestamp,
                "last_activity": event.timestamp,
                "event_count": 0,
                "event_types": set(),
                "pages_visited": set(),
                "total_duration": timedelta(0)
            }
        
        session = self.user_sessions[session_key]
        session["last_activity"] = event.timestamp
        session["event_count"] += 1
        session["event_types"].add(event.event_type.value)
        
        # Track page visits for page view events
        if event.event_type == EventType.PAGE_VIEW:
            url = getattr(event, 'url', '')
            if url:
                session["pages_visited"].add(url)
    
    async def _process_batch(self, window_key: str):
        """Process a batch of events for the given window."""
        if window_key not in self.event_buffers:
            return
        
        events = self.event_buffers[window_key]
        if not events:
            return
        
        try:
            # Convert to DataFrame for efficient processing
            df = pd.DataFrame([event.dict() for event in events])
            
            # Perform batch aggregations
            batch_aggregations = await self._compute_batch_aggregations(df, window_key)
            
            # Merge with existing aggregations
            self._merge_aggregations(window_key, batch_aggregations)
            
            # Clear processed events
            self.event_buffers[window_key] = []
            
            self.logger.debug("Processed batch", extra={
                "window_key": window_key,
                "event_count": len(events),
                "aggregations": list(batch_aggregations.keys())
            })
            
        except Exception as e:
            self.logger.error("Error processing batch", extra={
                "window_key": window_key,
                "error": str(e)
            })
            metrics_manager.increment_counter("batch_processing_errors_total")
    
    async def _compute_batch_aggregations(self, df: pd.DataFrame, window_key: str) -> Dict:
        """Compute aggregations for a batch of events."""
        aggregations = {}
        
        # Event type distribution
        if not df.empty:
            event_type_counts = df['event_type'].value_counts().to_dict()
            aggregations["event_counts"] = event_type_counts
            
            # User activity metrics
            if 'user_id' in df.columns:
                user_activity = df.groupby('user_id').agg({
                    'timestamp': ['count', 'min', 'max'],
                    'event_type': 'nunique'
                }).round(2)
                
                aggregations["user_activity_summary"] = {
                    "unique_users": len(user_activity),
                    "avg_events_per_user": user_activity[('timestamp', 'count')].mean(),
                    "max_events_per_user": user_activity[('timestamp', 'count')].max()
                }
            
            # Performance metrics
            if 'processing_time_ms' in df.columns:
                processing_times = df['processing_time_ms'].dropna()
                if not processing_times.empty:
                    aggregations["performance_metrics"] = {
                        "avg_latency_ms": processing_times.mean(),
                        "p50_latency_ms": processing_times.quantile(0.5),
                        "p95_latency_ms": processing_times.quantile(0.95),
                        "p99_latency_ms": processing_times.quantile(0.99),
                        "min_latency_ms": processing_times.min(),
                        "max_latency_ms": processing_times.max()
                    }
            
            # Error analysis
            if 'status' in df.columns:
                error_events = df[df['status'] == EventStatus.ERROR]
                if not error_events.empty:
                    aggregations["error_analysis"] = {
                        "error_count": len(error_events),
                        "error_rate": len(error_events) / len(df),
                        "error_types": error_events.get('error_type', pd.Series(['unknown'])).value_counts().to_dict()
                    }
        
        return aggregations
    
    def _merge_aggregations(self, window_key: str, new_aggregations: Dict):
        """Merge new aggregations with existing ones."""
        if window_key not in self.aggregations:
            self.aggregations[window_key] = {}
        
        for agg_type, agg_data in new_aggregations.items():
            if agg_type not in self.aggregations[window_key]:
                self.aggregations[window_key][agg_type] = agg_data
            else:
                # Merge based on aggregation type
                if agg_type == "event_counts":
                    for event_type, count in agg_data.items():
                        self.aggregations[window_key][agg_type][event_type] = \
                            self.aggregations[window_key][agg_type].get(event_type, 0) + count
                elif agg_type == "performance_metrics":
                    # For performance metrics, we need to recalculate statistics
                    existing_times = self.aggregations[window_key][agg_type].get("processing_times", [])
                    new_times = agg_data.get("processing_times", [])
                    all_times = existing_times + new_times
                    
                    if all_times:
                        times_series = pd.Series(all_times)
                        self.aggregations[window_key][agg_type] = {
                            "avg_latency_ms": times_series.mean(),
                            "p50_latency_ms": times_series.quantile(0.5),
                            "p95_latency_ms": times_series.quantile(0.95),
                            "p99_latency_ms": times_series.quantile(0.99),
                            "min_latency_ms": times_series.min(),
                            "max_latency_ms": times_series.max(),
                            "processing_times": all_times[-1000:]  # Keep last 1000 for memory management
                        }
                else:
                    # For other types, update with new data
                    self.aggregations[window_key][agg_type].update(agg_data)
    
    async def _flush_loop(self):
        """Background task to periodically flush aggregations."""
        while self.running:
            try:
                await asyncio.sleep(self.config.flush_interval_seconds)
                await self._flush_all_aggregations()
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error("Error in flush loop", extra={"error": str(e)})
    
    async def _flush_all_aggregations(self):
        """Flush all aggregations to BigQuery."""
        if not self.aggregations:
            return
        
        try:
            # Process each window
            for window_key, window_aggregations in self.aggregations.items():
                await self._flush_window_aggregations(window_key, window_aggregations)
            
            # Clear processed aggregations
            self.aggregations.clear()
            
            self.stats["aggregations_generated"] += 1
            metrics_manager.increment_counter("aggregations_flushed_total")
            
            self.logger.debug("Flushed aggregations", extra={
                "windows_processed": len(self.aggregations)
            })
            
        except Exception as e:
            self.logger.error("Error flushing aggregations", extra={"error": str(e)})
            metrics_manager.increment_counter("flush_errors_total")
    
    async def _flush_window_aggregations(self, window_key: str, aggregations: Dict):
        """Flush aggregations for a specific window to BigQuery."""
        try:
            # Parse window key
            window_type, start_time_str = window_key.split("_", 1)
            start_time = datetime.fromisoformat(start_time_str)
            
            # Create aggregation result
            aggregation_result = AggregationResult(
                window_type=window_type,
                start_time=start_time,
                end_time=start_time + self._get_window_duration(window_type),
                aggregations=aggregations,
                event_count=self._get_total_event_count(aggregations),
                created_at=datetime.utcnow()
            )
            
            # Insert into BigQuery
            await self.bigquery_client.insert_row(
                table_id="aggregations",
                row=aggregation_result.dict()
            )
            
            self.logger.debug("Flushed window aggregations", extra={
                "window_key": window_key,
                "event_count": aggregation_result.event_count
            })
            
        except Exception as e:
            self.logger.error("Error flushing window aggregations", extra={
                "window_key": window_key,
                "error": str(e)
            })
    
    async def _cleanup_loop(self):
        """Background task to periodically cleanup old data."""
        while self.running:
            try:
                await asyncio.sleep(self.config.cleanup_interval_seconds)
                await self._cleanup_old_data()
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error("Error in cleanup loop", extra={"error": str(e)})
    
    async def _cleanup_old_data(self):
        """Cleanup old data to manage memory usage."""
        try:
            cutoff_time = datetime.utcnow() - timedelta(hours=24)
            
            # Cleanup old user sessions
            expired_sessions = [
                session_key for session_key, session in self.user_sessions.items()
                if session["last_activity"] < cutoff_time
            ]
            
            for session_key in expired_sessions:
                del self.user_sessions[session_key]
            
            # Cleanup old event buffers
            expired_windows = [
                window_key for window_key in self.event_buffers.keys()
                if self._parse_window_start(window_key) < cutoff_time
            ]
            
            for window_key in expired_windows:
                del self.event_buffers[window_key]
            
            self.stats["last_cleanup"] = datetime.utcnow()
            
            if expired_sessions or expired_windows:
                self.logger.info("Cleaned up old data", extra={
                    "expired_sessions": len(expired_sessions),
                    "expired_windows": len(expired_windows)
                })
            
        except Exception as e:
            self.logger.error("Error during cleanup", extra={"error": str(e)})
    
    def _get_current_window_key(self) -> str:
        """Get the current window key based on the smallest time window."""
        now = datetime.utcnow()
        window_type = self.config.time_windows[0]  # Use smallest window
        window_start = self._get_window_start(now, window_type)
        return f"{window_type}_{window_start.isoformat()}"
    
    def _get_window_start(self, timestamp: datetime, window_type: str) -> datetime:
        """Get the start of the window containing the timestamp."""
        if window_type == "1m":
            return timestamp.replace(second=0, microsecond=0)
        elif window_type == "5m":
            minutes = (timestamp.minute // 5) * 5
            return timestamp.replace(minute=minutes, second=0, microsecond=0)
        elif window_type == "15m":
            minutes = (timestamp.minute // 15) * 15
            return timestamp.replace(minute=minutes, second=0, microsecond=0)
        elif window_type == "1h":
            return timestamp.replace(minute=0, second=0, microsecond=0)
        elif window_type == "1d":
            return timestamp.replace(hour=0, minute=0, second=0, microsecond=0)
        else:
            raise ValueError(f"Unsupported window type: {window_type}")
    
    def _get_window_duration(self, window_type: str) -> timedelta:
        """Get the duration of a window type."""
        if window_type == "1m":
            return timedelta(minutes=1)
        elif window_type == "5m":
            return timedelta(minutes=5)
        elif window_type == "15m":
            return timedelta(minutes=15)
        elif window_type == "1h":
            return timedelta(hours=1)
        elif window_type == "1d":
            return timedelta(days=1)
        else:
            raise ValueError(f"Unsupported window type: {window_type}")
    
    def _parse_window_start(self, window_key: str) -> datetime:
        """Parse the start time from a window key."""
        window_type, start_time_str = window_key.split("_", 1)
        return datetime.fromisoformat(start_time_str)
    
    def _get_total_event_count(self, aggregations: Dict) -> int:
        """Get the total event count from aggregations."""
        if "event_counts" in aggregations:
            return sum(aggregations["event_counts"].values())
        return 0
    
    async def get_aggregation_summary(self, window_type: str = "1h", 
                                    start_time: Optional[datetime] = None,
                                    end_time: Optional[datetime] = None) -> Dict:
        """Get a summary of aggregations for the specified time range."""
        try:
            if not start_time:
                start_time = datetime.utcnow() - timedelta(hours=1)
            if not end_time:
                end_time = datetime.utcnow()
            
            # Query BigQuery for aggregations
            query = f"""
            SELECT 
                window_type,
                start_time,
                end_time,
                event_count,
                aggregations
            FROM `{self.bigquery_client.project_id}.analytics.aggregations`
            WHERE window_type = '{window_type}'
              AND start_time >= TIMESTAMP('{start_time.isoformat()}')
              AND end_time <= TIMESTAMP('{end_time.isoformat()}')
            ORDER BY start_time DESC
            """
            
            results = await self.bigquery_client.execute_query(query)
            
            # Process results
            summary = {
                "window_type": window_type,
                "start_time": start_time,
                "end_time": end_time,
                "total_windows": len(results),
                "total_events": sum(row["event_count"] for row in results),
                "aggregations": {}
            }
            
            # Merge aggregations from all windows
            for row in results:
                aggregations = row["aggregations"]
                for agg_type, agg_data in aggregations.items():
                    if agg_type not in summary["aggregations"]:
                        summary["aggregations"][agg_type] = agg_data
                    else:
                        # Merge based on type
                        if agg_type == "event_counts":
                            for event_type, count in agg_data.items():
                                summary["aggregations"][agg_type][event_type] = \
                                    summary["aggregations"][agg_type].get(event_type, 0) + count
            
            return summary
            
        except Exception as e:
            self.logger.error("Error getting aggregation summary", extra={"error": str(e)})
            return {}
    
    def get_stats(self) -> Dict:
        """Get current aggregator statistics."""
        return {
            **self.stats,
            "active_windows": len(self.aggregations),
            "buffered_events": sum(len(events) for events in self.event_buffers.values()),
            "active_sessions": len(self.user_sessions),
            "memory_usage_mb": self._estimate_memory_usage()
        }
    
    def _estimate_memory_usage(self) -> float:
        """Estimate memory usage in MB."""
        # Rough estimation
        total_size = 0
        
        # Aggregations
        for window_aggs in self.aggregations.values():
            total_size += len(str(window_aggs)) * 2  # Rough estimate
        
        # Event buffers
        for events in self.event_buffers.values():
            total_size += len(events) * 1000  # ~1KB per event
        
        # User sessions
        total_size += len(self.user_sessions) * 500  # ~500B per session
        
        return total_size / (1024 * 1024)  # Convert to MB


# Factory function for creating aggregator instances
def create_analytics_aggregator(config: Optional[AggregationConfig] = None) -> AnalyticsAggregator:
    """Create and configure an analytics aggregator instance."""
    return AnalyticsAggregator(config)


# Convenience function for common aggregation types
async def create_custom_aggregator(aggregation_types: List[str], 
                                 time_windows: List[str] = ["1h", "1d"]) -> AnalyticsAggregator:
    """Create an aggregator with custom configuration."""
    config = AggregationConfig(
        aggregation_types=aggregation_types,
        time_windows=time_windows
    )
    return create_analytics_aggregator(config) 