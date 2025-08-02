"""
Integration tests for the Redis Analytics Pipeline.

These tests verify the end-to-end functionality of the pipeline including:
- Event production and consumption
- Redis Streams integration
- BigQuery data storage
- Aggregation processing
- Error handling and recovery
"""

import asyncio
import pytest
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any

from src.producers.event_producer import EventProducer, BatchEventProducer
from src.consumers.stream_consumer import StreamConsumer, MultiStreamConsumer
from src.aggregators.analytics_aggregator import AnalyticsAggregator, AggregationConfig
from src.utils.redis_client import get_redis_client
from src.utils.bigquery_client import get_bigquery_client
from src.utils.models import (
    BaseEvent, ProcessedEvent, EventType, EventStatus,
    create_page_view_event, create_click_event, create_api_call_event
)
from src.utils.config import get_config
from src.utils.logger import get_logger

logger = get_logger(__name__)


class TestPipelineIntegration:
    """Integration tests for the complete pipeline."""
    
    @pytest.fixture(autouse=True)
    async def setup_teardown(self):
        """Setup and teardown for each test."""
        # Setup
        self.redis_client = get_redis_client()
        self.bigquery_client = get_bigquery_client()
        self.config = get_config()
        
        # Clean up any existing data
        await self._cleanup_test_data()
        
        yield
        
        # Teardown
        await self._cleanup_test_data()
        await self.redis_client.close()
        await self.bigquery_client.close()
    
    async def _cleanup_test_data(self):
        """Clean up test data from Redis and BigQuery."""
        try:
            # Clean Redis streams
            streams = await self.redis_client.xinfo_stream("test_events")
            if streams:
                await self.redis_client.delete("test_events")
            
            # Clean BigQuery test data
            await self.bigquery_client.execute_query(
                "DELETE FROM `analytics.events` WHERE event_id LIKE 'test_%'"
            )
            await self.bigquery_client.execute_query(
                "DELETE FROM `analytics.aggregations` WHERE window_type = 'test'"
            )
        except Exception as e:
            logger.warning(f"Cleanup error (ignored): {e}")
    
    @pytest.mark.asyncio
    async def test_end_to_end_event_processing(self):
        """Test complete end-to-end event processing pipeline."""
        # Create test components
        producer = EventProducer(
            redis_client=self.redis_client,
            stream_name="test_events",
            events_per_second=10
        )
        
        consumer = StreamConsumer(
            redis_client=self.redis_client,
            bigquery_client=self.bigquery_client,
            stream_name="test_events",
            consumer_group="test_group",
            consumer_name="test_consumer"
        )
        
        aggregator = AnalyticsAggregator(
            config=AggregationConfig(
                time_windows=["1m"],
                batch_size=5,
                flush_interval_seconds=5
            )
        )
        
        try:
            # Start components
            await aggregator.start()
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            # Produce events
            events_produced = 0
            start_time = time.time()
            
            for _ in range(20):  # Produce 20 events
                event = create_page_view_event(
                    user_id=f"test_user_{_ % 5}",
                    session_id=f"test_session_{_ % 3}",
                    url=f"https://example.com/page_{_}",
                    referrer="https://google.com"
                )
                await producer.produce_event(event)
                events_produced += 1
                
                # Process with aggregator
                processed_event = ProcessedEvent(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    user_id=event.user_id,
                    session_id=event.session_id,
                    timestamp=event.timestamp,
                    data=event.data,
                    status=EventStatus.SUCCESS,
                    processing_time_ms=15.5
                )
                await aggregator.process_event(processed_event)
                
                await asyncio.sleep(0.1)  # Small delay
            
            # Wait for processing
            await asyncio.sleep(10)
            
            # Stop components
            consumer_task.cancel()
            await aggregator.stop()
            
            # Verify results
            end_time = time.time()
            processing_time = end_time - start_time
            
            # Check Redis
            stream_info = await self.redis_client.xinfo_stream("test_events")
            assert stream_info is not None
            assert stream_info["length"] >= events_produced
            
            # Check BigQuery events
            events_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.events` WHERE event_id LIKE 'test_%'"
            )
            assert len(events_result) > 0
            assert events_result[0]["count"] >= events_produced
            
            # Check BigQuery aggregations
            aggregations_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.aggregations` WHERE window_type = '1m'"
            )
            assert len(aggregations_result) > 0
            assert aggregations_result[0]["count"] > 0
            
            logger.info(f"Integration test completed: {events_produced} events in {processing_time:.2f}s")
            
        except Exception as e:
            logger.error(f"Integration test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_batch_event_processing(self):
        """Test batch event processing with multiple event types."""
        # Create batch producer
        batch_producer = BatchEventProducer(
            redis_client=self.redis_client,
            stream_name="test_batch_events",
            batch_size=10,
            events_per_second=50
        )
        
        # Create consumer
        consumer = StreamConsumer(
            redis_client=self.redis_client,
            bigquery_client=self.bigquery_client,
            stream_name="test_batch_events",
            consumer_group="test_batch_group",
            consumer_name="test_batch_consumer"
        )
        
        try:
            # Start consumer
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            # Produce batch events
            start_time = time.time()
            await batch_producer.start_production(duration_minutes=0.5)  # 30 seconds
            
            # Wait for processing
            await asyncio.sleep(35)
            
            # Stop consumer
            consumer_task.cancel()
            
            # Verify batch processing
            end_time = time.time()
            processing_time = end_time - start_time
            
            # Check that events were processed
            events_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.events` WHERE event_id LIKE 'test_%'"
            )
            assert len(events_result) > 0
            assert events_result[0]["count"] > 0
            
            # Check event type distribution
            event_types_result = await self.bigquery_client.execute_query(
                """
                SELECT event_type, COUNT(*) as count 
                FROM `analytics.events` 
                WHERE event_id LIKE 'test_%' 
                GROUP BY event_type
                """
            )
            assert len(event_types_result) > 0
            
            # Verify we have multiple event types
            event_types = [row["event_type"] for row in event_types_result]
            assert len(event_types) >= 3  # page_view, click, api_call
            
            logger.info(f"Batch processing test completed: {event_types_result}")
            
        except Exception as e:
            logger.error(f"Batch processing test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_error_handling_and_recovery(self):
        """Test error handling and recovery mechanisms."""
        # Create producer with invalid events
        producer = EventProducer(
            redis_client=self.redis_client,
            stream_name="test_error_events",
            events_per_second=5
        )
        
        # Create consumer
        consumer = StreamConsumer(
            redis_client=self.redis_client,
            bigquery_client=self.bigquery_client,
            stream_name="test_error_events",
            consumer_group="test_error_group",
            consumer_name="test_error_consumer"
        )
        
        try:
            # Start consumer
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            # Produce some valid events
            for i in range(5):
                event = create_page_view_event(
                    user_id=f"valid_user_{i}",
                    session_id=f"valid_session_{i}",
                    url="https://example.com/valid"
                )
                await producer.produce_event(event)
                await asyncio.sleep(0.1)
            
            # Produce some events that will cause processing errors
            for i in range(3):
                # Create event with invalid data that will cause processing errors
                event = create_page_view_event(
                    user_id="",  # Invalid empty user_id
                    session_id="",
                    url="invalid_url"
                )
                await producer.produce_event(event)
                await asyncio.sleep(0.1)
            
            # Wait for processing
            await asyncio.sleep(10)
            
            # Stop consumer
            consumer_task.cancel()
            
            # Verify error handling
            # Check that valid events were processed
            valid_events_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.events` WHERE user_id LIKE 'valid_%'"
            )
            assert len(valid_events_result) > 0
            assert valid_events_result[0]["count"] >= 5
            
            # Check that error events were handled
            error_events_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.events` WHERE status = 'ERROR'"
            )
            assert len(error_events_result) > 0
            
            logger.info("Error handling test completed successfully")
            
        except Exception as e:
            logger.error(f"Error handling test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_aggregation_processing(self):
        """Test aggregation processing and storage."""
        # Create aggregator
        aggregator = AnalyticsAggregator(
            config=AggregationConfig(
                time_windows=["1m", "5m"],
                batch_size=5,
                flush_interval_seconds=5,
                aggregation_types=["event_counts", "user_activity", "performance_metrics"]
            )
        )
        
        try:
            # Start aggregator
            await aggregator.start()
            
            # Create and process test events
            for i in range(20):
                processed_event = ProcessedEvent(
                    event_id=f"test_agg_{i}",
                    event_type=EventType.PAGE_VIEW if i % 2 == 0 else EventType.CLICK,
                    user_id=f"user_{i % 5}",
                    session_id=f"session_{i % 3}",
                    timestamp=datetime.utcnow(),
                    data={"url": f"https://example.com/page_{i}"},
                    status=EventStatus.SUCCESS,
                    processing_time_ms=10.0 + (i % 10)
                )
                await aggregator.process_event(processed_event)
                await asyncio.sleep(0.1)
            
            # Wait for aggregation processing
            await asyncio.sleep(15)
            
            # Stop aggregator
            await aggregator.stop()
            
            # Verify aggregations
            aggregations_result = await self.bigquery_client.execute_query(
                """
                SELECT window_type, event_count, aggregations
                FROM `analytics.aggregations` 
                WHERE window_type IN ('1m', '5m')
                ORDER BY start_time DESC
                LIMIT 10
                """
            )
            
            assert len(aggregations_result) > 0
            
            # Check aggregation content
            for row in aggregations_result:
                assert row["event_count"] > 0
                assert "event_counts" in row["aggregations"]
                
                event_counts = row["aggregations"]["event_counts"]
                assert "page_view" in event_counts
                assert "click" in event_counts
            
            # Get aggregation summary
            summary = await aggregator.get_aggregation_summary(
                window_type="1m",
                start_time=datetime.utcnow() - timedelta(minutes=10),
                end_time=datetime.utcnow()
            )
            
            assert summary["total_events"] > 0
            assert "event_counts" in summary["aggregations"]
            
            logger.info(f"Aggregation test completed: {len(aggregations_result)} aggregations")
            
        except Exception as e:
            logger.error(f"Aggregation test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_concurrent_processing(self):
        """Test concurrent event processing with multiple consumers."""
        # Create multiple consumers
        consumers = []
        consumer_tasks = []
        
        for i in range(3):
            consumer = StreamConsumer(
                redis_client=self.redis_client,
                bigquery_client=self.bigquery_client,
                stream_name="test_concurrent_events",
                consumer_group="test_concurrent_group",
                consumer_name=f"consumer_{i}"
            )
            consumers.append(consumer)
            task = asyncio.create_task(consumer.start_consuming())
            consumer_tasks.append(task)
        
        # Create producer
        producer = EventProducer(
            redis_client=self.redis_client,
            stream_name="test_concurrent_events",
            events_per_second=20
        )
        
        try:
            # Produce events
            start_time = time.time()
            events_produced = 0
            
            for _ in range(50):
                event = create_page_view_event(
                    user_id=f"concurrent_user_{_ % 10}",
                    session_id=f"concurrent_session_{_ % 5}",
                    url=f"https://example.com/concurrent_{_}"
                )
                await producer.produce_event(event)
                events_produced += 1
                await asyncio.sleep(0.05)
            
            # Wait for processing
            await asyncio.sleep(15)
            
            # Stop consumers
            for task in consumer_tasks:
                task.cancel()
            
            # Verify concurrent processing
            end_time = time.time()
            processing_time = end_time - start_time
            
            # Check that events were distributed across consumers
            events_result = await self.bigquery_client.execute_query(
                """
                SELECT consumer_name, COUNT(*) as count 
                FROM `analytics.events` 
                WHERE event_id LIKE 'test_%' 
                GROUP BY consumer_name
                """
            )
            
            assert len(events_result) > 0
            
            # Verify load distribution (should be roughly equal)
            counts = [row["count"] for row in events_result]
            avg_count = sum(counts) / len(counts)
            
            for count in counts:
                # Each consumer should have processed at least some events
                assert count > 0
                # Distribution should be reasonably balanced (within 50% of average)
                assert count >= avg_count * 0.5
            
            logger.info(f"Concurrent processing test completed: {events_result}")
            
        except Exception as e:
            logger.error(f"Concurrent processing test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_data_consistency(self):
        """Test data consistency across the pipeline."""
        # Create test events with known data
        test_events = []
        for i in range(10):
            event = create_page_view_event(
                user_id=f"consistency_user_{i}",
                session_id=f"consistency_session_{i}",
                url=f"https://example.com/consistency_{i}",
                referrer="https://consistency-test.com"
            )
            test_events.append(event)
        
        # Create producer and consumer
        producer = EventProducer(
            redis_client=self.redis_client,
            stream_name="test_consistency_events",
            events_per_second=5
        )
        
        consumer = StreamConsumer(
            redis_client=self.redis_client,
            bigquery_client=self.bigquery_client,
            stream_name="test_consistency_events",
            consumer_group="test_consistency_group",
            consumer_name="test_consistency_consumer"
        )
        
        try:
            # Start consumer
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            # Produce test events
            for event in test_events:
                await producer.produce_event(event)
                await asyncio.sleep(0.1)
            
            # Wait for processing
            await asyncio.sleep(10)
            
            # Stop consumer
            consumer_task.cancel()
            
            # Verify data consistency
            for event in test_events:
                # Check that event exists in BigQuery
                result = await self.bigquery_client.execute_query(
                    f"SELECT * FROM `analytics.events` WHERE event_id = '{event.event_id}'"
                )
                
                assert len(result) == 1
                stored_event = result[0]
                
                # Verify all fields match
                assert stored_event["event_id"] == event.event_id
                assert stored_event["event_type"] == event.event_type.value
                assert stored_event["user_id"] == event.user_id
                assert stored_event["session_id"] == event.session_id
                assert stored_event["data"]["url"] == event.data["url"]
                assert stored_event["data"]["referrer"] == event.data["referrer"]
                assert stored_event["status"] == EventStatus.SUCCESS.value
            
            logger.info("Data consistency test completed successfully")
            
        except Exception as e:
            logger.error(f"Data consistency test failed: {e}")
            raise
    
    @pytest.mark.asyncio
    async def test_performance_under_load(self):
        """Test pipeline performance under high load."""
        # Create high-throughput producer
        producer = EventProducer(
            redis_client=self.redis_client,
            stream_name="test_performance_events",
            events_per_second=100  # High load
        )
        
        # Create consumer
        consumer = StreamConsumer(
            redis_client=self.redis_client,
            bigquery_client=self.bigquery_client,
            stream_name="test_performance_events",
            consumer_group="test_performance_group",
            consumer_name="test_performance_consumer"
        )
        
        try:
            # Start consumer
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            # Produce events under load
            start_time = time.time()
            events_produced = 0
            
            for _ in range(200):  # Produce 200 events
                event = create_page_view_event(
                    user_id=f"perf_user_{_ % 20}",
                    session_id=f"perf_session_{_ % 10}",
                    url=f"https://example.com/perf_{_}"
                )
                await producer.produce_event(event)
                events_produced += 1
                
                if _ % 50 == 0:
                    await asyncio.sleep(0.1)  # Small breaks
            
            # Wait for processing
            await asyncio.sleep(20)
            
            # Stop consumer
            consumer_task.cancel()
            
            # Verify performance
            end_time = time.time()
            total_time = end_time - start_time
            
            # Check throughput
            throughput = events_produced / total_time
            assert throughput >= 5  # At least 5 events per second
            
            # Check that all events were processed
            events_result = await self.bigquery_client.execute_query(
                "SELECT COUNT(*) as count FROM `analytics.events` WHERE event_id LIKE 'test_%'"
            )
            assert len(events_result) > 0
            processed_count = events_result[0]["count"]
            
            # Allow for some processing delay
            assert processed_count >= events_produced * 0.8
            
            logger.info(f"Performance test completed: {throughput:.2f} events/sec, {processed_count}/{events_produced} processed")
            
        except Exception as e:
            logger.error(f"Performance test failed: {e}")
            raise


# Utility functions for integration testing
async def run_integration_test_suite():
    """Run the complete integration test suite."""
    test_suite = TestPipelineIntegration()
    
    # Setup
    await test_suite.setup_teardown()
    
    try:
        # Run all tests
        await test_suite.test_end_to_end_event_processing()
        await test_suite.test_batch_event_processing()
        await test_suite.test_error_handling_and_recovery()
        await test_suite.test_aggregation_processing()
        await test_suite.test_concurrent_processing()
        await test_suite.test_data_consistency()
        await test_suite.test_performance_under_load()
        
        logger.info("All integration tests passed!")
        
    except Exception as e:
        logger.error(f"Integration test suite failed: {e}")
        raise
    
    finally:
        # Teardown
        await test_suite.setup_teardown()


if __name__ == "__main__":
    # Run integration tests
    asyncio.run(run_integration_test_suite()) 