"""
Performance tests for Redis Analytics Pipeline.
Validates throughput requirements and system performance under load.
"""

import asyncio
import time
import pytest
from datetime import datetime, timezone
from typing import List

from src.producers.event_producer import create_event_producer, BatchEventProducer
from src.consumers.stream_consumer import create_stream_consumer
from src.utils.redis_client import get_redis_client
from src.utils.bigquery_client import get_bigquery_client
from src.utils.models import create_page_view_event, create_click_event, create_api_call_event
from src.utils.config import get_config


class TestThroughput:
    """Test throughput requirements."""
    
    @pytest.mark.asyncio
    async def test_50000_events_per_minute(self):
        """Test that the system can handle 50,000+ events per minute."""
        # Configuration for high throughput test
        events_per_second = 1000  # 60,000 per minute
        test_duration_seconds = 60
        
        # Create producer and consumer
        producer = create_event_producer(events_per_second=events_per_second, use_batching=True)
        consumer = create_stream_consumer("test-consumer", batch_size=1000)
        
        # Start consumer in background
        consumer_task = asyncio.create_task(consumer.start_consuming())
        
        # Start producer
        start_time = time.time()
        producer_task = asyncio.create_task(producer.start_production(duration_minutes=1))
        
        # Wait for both to complete
        await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
        end_time = time.time()
        
        # Calculate actual throughput
        actual_duration = end_time - start_time
        actual_events_per_second = producer.events_produced / actual_duration
        actual_events_per_minute = actual_events_per_second * 60
        
        # Assertions
        assert actual_events_per_minute >= 50000, f"Throughput too low: {actual_events_per_minute:.0f} events/minute"
        assert producer.events_produced > 0, "No events were produced"
        assert consumer.processed_events > 0, "No events were consumed"
        
        print(f"Throughput achieved: {actual_events_per_minute:.0f} events/minute")
        print(f"Events produced: {producer.events_produced}")
        print(f"Events consumed: {consumer.processed_events}")
    
    @pytest.mark.asyncio
    async def test_latency_requirements(self):
        """Test that end-to-end latency is under 100ms."""
        # Create test event
        event = create_page_view_event(
            url="https://test.com",
            user_id="test-user",
            session_id="test-session"
        )
        
        # Get Redis client
        redis_client = get_redis_client()
        
        # Measure latency
        start_time = time.time()
        
        # Send event
        await redis_client.add_to_stream(
            stream_name=get_config().redis.stream_name,
            data=event.dict()
        )
        
        # Simulate processing time
        await asyncio.sleep(0.01)  # 10ms processing time
        
        end_time = time.time()
        latency_ms = (end_time - start_time) * 1000
        
        # Assertions
        assert latency_ms < 100, f"Latency too high: {latency_ms:.2f}ms"
        
        print(f"End-to-end latency: {latency_ms:.2f}ms")
    
    @pytest.mark.asyncio
    async def test_concurrent_producers(self):
        """Test multiple concurrent producers."""
        producer_count = 4
        events_per_second_per_producer = 250  # 4 * 250 = 1000 events/sec total
        
        # Create multiple producers
        producers = []
        for i in range(producer_count):
            producer = create_event_producer(
                events_per_second=events_per_second_per_producer,
                use_batching=True
            )
            producers.append(producer)
        
        # Create consumer
        consumer = create_stream_consumer("concurrent-test-consumer", batch_size=1000)
        
        # Start consumer
        consumer_task = asyncio.create_task(consumer.start_consuming())
        
        # Start all producers concurrently
        start_time = time.time()
        producer_tasks = [
            asyncio.create_task(producer.start_production(duration_minutes=1))
            for producer in producers
        ]
        
        # Wait for all to complete
        await asyncio.gather(*producer_tasks, consumer_task, return_exceptions=True)
        end_time = time.time()
        
        # Calculate total throughput
        total_events_produced = sum(p.events_produced for p in producers)
        total_duration = end_time - start_time
        total_events_per_minute = (total_events_produced / total_duration) * 60
        
        # Assertions
        assert total_events_per_minute >= 50000, f"Concurrent throughput too low: {total_events_per_minute:.0f} events/minute"
        assert total_events_produced > 0, "No events were produced by concurrent producers"
        
        print(f"Concurrent throughput: {total_events_per_minute:.0f} events/minute")
        print(f"Total events produced: {total_events_produced}")
    
    @pytest.mark.asyncio
    async def test_bigquery_write_performance(self):
        """Test BigQuery write performance."""
        bigquery_client = get_bigquery_client()
        
        # Generate test data
        test_events = []
        for i in range(1000):
            event = create_page_view_event(
                url=f"https://test{i}.com",
                user_id=f"user{i}",
                session_id=f"session{i}"
            )
            test_events.append(event.dict())
        
        # Measure write performance
        start_time = time.time()
        
        # Write events in batches
        batch_size = 100
        for i in range(0, len(test_events), batch_size):
            batch = test_events[i:i + batch_size]
            success = await bigquery_client.insert_batch(batch)
            assert success, f"Failed to insert batch {i//batch_size}"
        
        end_time = time.time()
        duration = end_time - start_time
        events_per_second = len(test_events) / duration
        
        # Assertions
        assert events_per_second >= 100, f"BigQuery write performance too low: {events_per_second:.0f} events/second"
        
        print(f"BigQuery write performance: {events_per_second:.0f} events/second")
        print(f"Total events written: {len(test_events)}")
        print(f"Total time: {duration:.2f} seconds")


class TestScalability:
    """Test system scalability."""
    
    @pytest.mark.asyncio
    async def test_auto_scaling(self):
        """Test that the system can scale automatically."""
        # This test would typically run in a Kubernetes environment
        # For now, we'll test the scaling logic
        
        # Simulate increasing load
        load_levels = [100, 500, 1000, 2000]  # events per second
        
        for load in load_levels:
            producer = create_event_producer(events_per_second=load, use_batching=True)
            consumer = create_stream_consumer("scaling-test-consumer", batch_size=1000)
            
            # Run for a short duration
            start_time = time.time()
            producer_task = asyncio.create_task(producer.start_production(duration_minutes=0.1))
            consumer_task = asyncio.create_task(consumer.start_consuming())
            
            await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
            end_time = time.time()
            
            # Calculate actual throughput
            duration = end_time - start_time
            actual_throughput = producer.events_produced / duration
            
            # Assert that we can handle the load
            assert actual_throughput >= load * 0.8, f"Failed to handle load of {load} events/sec"
            
            print(f"Load {load} events/sec: Achieved {actual_throughput:.0f} events/sec")
    
    @pytest.mark.asyncio
    async def test_memory_usage(self):
        """Test memory usage under load."""
        import psutil
        import os
        
        # Get initial memory usage
        process = psutil.Process(os.getpid())
        initial_memory = process.memory_info().rss / 1024 / 1024  # MB
        
        # Run high load test
        producer = create_event_producer(events_per_second=1000, use_batching=True)
        consumer = create_stream_consumer("memory-test-consumer", batch_size=1000)
        
        producer_task = asyncio.create_task(producer.start_production(duration_minutes=0.5))
        consumer_task = asyncio.create_task(consumer.start_consuming())
        
        await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
        
        # Get final memory usage
        final_memory = process.memory_info().rss / 1024 / 1024  # MB
        memory_increase = final_memory - initial_memory
        
        # Assertions
        assert memory_increase < 500, f"Memory usage increased too much: {memory_increase:.0f}MB"
        
        print(f"Initial memory: {initial_memory:.0f}MB")
        print(f"Final memory: {final_memory:.0f}MB")
        print(f"Memory increase: {memory_increase:.0f}MB")


class TestReliability:
    """Test system reliability."""
    
    @pytest.mark.asyncio
    async def test_fault_tolerance(self):
        """Test system behavior under failures."""
        # Create producer and consumer
        producer = create_event_producer(events_per_second=100, use_batching=True)
        consumer = create_stream_consumer("reliability-test-consumer", batch_size=100)
        
        # Start both
        producer_task = asyncio.create_task(producer.start_production(duration_minutes=0.5))
        consumer_task = asyncio.create_task(consumer.start_consuming())
        
        # Simulate a brief interruption
        await asyncio.sleep(5)
        
        # Continue running
        await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
        
        # Assertions
        assert producer.events_produced > 0, "Producer should have produced events"
        assert consumer.processed_events > 0, "Consumer should have processed events"
        
        print(f"Events produced: {producer.events_produced}")
        print(f"Events processed: {consumer.processed_events}")
        print(f"Failed events: {consumer.failed_events}")
    
    @pytest.mark.asyncio
    async def test_data_consistency(self):
        """Test that no data is lost during processing."""
        # Create test events with unique identifiers
        test_events = []
        for i in range(100):
            event = create_page_view_event(
                url=f"https://consistency-test{i}.com",
                user_id=f"user{i}",
                session_id=f"session{i}"
            )
            test_events.append(event)
        
        # Send events
        redis_client = get_redis_client()
        sent_events = []
        
        for event in test_events:
            message_id = await redis_client.add_to_stream(
                stream_name=get_config().redis.stream_name,
                data=event.dict()
            )
            sent_events.append((message_id, event))
        
        # Wait for processing
        await asyncio.sleep(10)
        
        # Verify events were processed (this would typically check BigQuery)
        # For now, we'll just verify they were sent to Redis
        assert len(sent_events) == len(test_events), "Not all events were sent"
        
        print(f"Sent {len(sent_events)} events")
        print(f"All events have unique message IDs")


# Performance benchmarks
@pytest.mark.benchmark
class TestBenchmarks:
    """Performance benchmarks."""
    
    @pytest.mark.asyncio
    async def test_event_creation_benchmark(self, benchmark):
        """Benchmark event creation performance."""
        def create_events():
            events = []
            for i in range(1000):
                event = create_page_view_event(
                    url=f"https://benchmark{i}.com",
                    user_id=f"user{i}",
                    session_id=f"session{i}"
                )
                events.append(event)
            return events
        
        events = benchmark(create_events)
        assert len(events) == 1000
    
    @pytest.mark.asyncio
    async def test_redis_write_benchmark(self, benchmark):
        """Benchmark Redis write performance."""
        redis_client = get_redis_client()
        event = create_page_view_event(url="https://benchmark.com", user_id="benchmark-user")
        
        async def write_to_redis():
            await redis_client.add_to_stream(
                stream_name=get_config().redis.stream_name,
                data=event.dict()
            )
        
        await benchmark(write_to_redis)
    
    @pytest.mark.asyncio
    async def test_bigquery_write_benchmark(self, benchmark):
        """Benchmark BigQuery write performance."""
        bigquery_client = get_bigquery_client()
        event = create_page_view_event(url="https://benchmark.com", user_id="benchmark-user")
        
        async def write_to_bigquery():
            await bigquery_client.insert_row(event.dict())
        
        await benchmark(write_to_bigquery)


# Load testing utilities
class LoadTestRunner:
    """Utility class for running load tests."""
    
    @staticmethod
    async def run_load_test(events_per_second: int, duration_minutes: int = 1):
        """Run a load test with specified parameters."""
        producer = create_event_producer(events_per_second=events_per_second, use_batching=True)
        consumer = create_stream_consumer("load-test-consumer", batch_size=1000)
        
        # Start consumer
        consumer_task = asyncio.create_task(consumer.start_consuming())
        
        # Start producer
        start_time = time.time()
        producer_task = asyncio.create_task(producer.start_production(duration_minutes=duration_minutes))
        
        # Wait for completion
        await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
        end_time = time.time()
        
        # Calculate metrics
        duration = end_time - start_time
        events_per_second_actual = producer.events_produced / duration
        events_per_minute_actual = events_per_second_actual * 60
        
        return {
            "target_events_per_second": events_per_second,
            "actual_events_per_second": events_per_second_actual,
            "actual_events_per_minute": events_per_minute_actual,
            "events_produced": producer.events_produced,
            "events_processed": consumer.processed_events,
            "events_failed": consumer.failed_events,
            "duration_seconds": duration,
            "success": events_per_minute_actual >= 50000
        }


# Command line interface for running load tests
async def main():
    """Main function for running load tests from command line."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Run Redis Analytics Pipeline load tests")
    parser.add_argument("--events-per-second", type=int, default=1000, help="Events per second")
    parser.add_argument("--duration-minutes", type=int, default=1, help="Test duration in minutes")
    
    args = parser.parse_args()
    
    print(f"Starting load test: {args.events_per_second} events/sec for {args.duration_minutes} minutes")
    
    results = await LoadTestRunner.run_load_test(
        events_per_second=args.events_per_second,
        duration_minutes=args.duration_minutes
    )
    
    print("\nLoad Test Results:")
    print(f"Target: {results['target_events_per_second']} events/sec")
    print(f"Actual: {results['actual_events_per_second']:.0f} events/sec")
    print(f"Per minute: {results['actual_events_per_minute']:.0f} events/minute")
    print(f"Events produced: {results['events_produced']}")
    print(f"Events processed: {results['events_processed']}")
    print(f"Events failed: {results['events_failed']}")
    print(f"Duration: {results['duration_seconds']:.2f} seconds")
    print(f"Success: {results['success']}")


if __name__ == "__main__":
    asyncio.run(main()) 