"""
Redis client for the analytics pipeline with connection pooling and metrics integration.
Provides high-performance Redis Streams operations with comprehensive error handling.
"""

import asyncio
import json
import time
from typing import Dict, List, Optional, Any, Tuple
from contextlib import asynccontextmanager
import redis.asyncio as redis
from redis.asyncio import ConnectionPool
from redis.exceptions import RedisError, ConnectionError, TimeoutError

from .config import get_config
from .logger import get_logger, LoggerMixin
from .metrics import get_metrics_manager, metrics_decorator


class RedisClient(LoggerMixin):
    """High-performance Redis client with connection pooling and metrics."""
    
    def __init__(self, config=None):
        """Initialize Redis client with configuration."""
        self.config = config or get_config().redis
        self.logger.info("Initializing Redis client", host=self.config.host, port=self.config.port)
        
        # Connection pool
        self.pool = ConnectionPool(
            host=self.config.host,
            port=self.config.port,
            password=self.config.password,
            db=self.config.db,
            max_connections=20,
            retry_on_timeout=True,
            socket_keepalive=True,
            socket_keepalive_options={},
            health_check_interval=30
        )
        
        # Redis client
        self.client = redis.Redis(connection_pool=self.pool)
        self.metrics = get_metrics_manager()
        
        # Health check
        self._health_check_task = None
        self._is_healthy = False
        
        self.logger.info("Redis client initialized")
    
    async def connect(self) -> bool:
        """Establish connection to Redis and verify health."""
        try:
            await self.client.ping()
            self._is_healthy = True
            self.metrics.set_health_status("redis", "connection", True)
            self.logger.info("Redis connection established")
            return True
        except Exception as e:
            self._is_healthy = False
            self.metrics.set_health_status("redis", "connection", False)
            self.metrics.record_error("redis", "connection_error", "unknown")
            self.logger.error("Failed to connect to Redis", error=str(e))
            return False
    
    async def disconnect(self):
        """Close Redis connection."""
        try:
            await self.client.close()
            await self.pool.disconnect()
            self._is_healthy = False
            self.logger.info("Redis connection closed")
        except Exception as e:
            self.logger.error("Error closing Redis connection", error=str(e))
    
    @asynccontextmanager
    async def get_connection(self):
        """Context manager for Redis connections with error handling."""
        start_time = time.time()
        try:
            yield self.client
            duration = time.time() - start_time
            self.metrics.record_redis_operation("connection", duration, "success")
        except Exception as e:
            duration = time.time() - start_time
            self.metrics.record_redis_operation("connection", duration, "error")
            self.metrics.record_error("redis", type(e).__name__, "unknown")
            raise
    
    @metrics_decorator("stream_add", "redis")
    async def add_to_stream(self, stream_name: str, data: Dict[str, Any], max_len: int = 10000) -> str:
        """
        Add data to Redis Stream.
        
        Args:
            stream_name: Name of the stream
            data: Data to add (will be JSON serialized)
            max_len: Maximum length of the stream
            
        Returns:
            Message ID of the added entry
        """
        try:
            # Serialize data to JSON
            serialized_data = {k: json.dumps(v) if isinstance(v, (dict, list)) else str(v) 
                             for k, v in data.items()}
            
            # Add to stream with max length
            message_id = await self.client.xadd(
                stream_name,
                serialized_data,
                maxlen=max_len,
                approximate=True
            )
            
            self.logger.debug("Added to stream", stream_name=stream_name, message_id=message_id)
            return message_id
            
        except Exception as e:
            self.logger.error("Failed to add to stream", stream_name=stream_name, error=str(e))
            raise
    
    @metrics_decorator("stream_read", "redis")
    async def read_stream(
        self,
        stream_name: str,
        consumer_group: str,
        consumer_name: str,
        count: int = 100,
        block: int = 1000,
        last_id: str = ">"
    ) -> List[Tuple[str, List[Tuple[str, Dict[str, str]]]]]:
        """
        Read messages from Redis Stream using consumer group.
        
        Args:
            stream_name: Name of the stream
            consumer_group: Consumer group name
            consumer_name: Consumer name
            count: Maximum number of messages to read
            block: Block timeout in milliseconds
            last_id: Last message ID to read from
            
        Returns:
            List of (message_id, [(field, value), ...]) tuples
        """
        try:
            # Ensure consumer group exists
            await self._ensure_consumer_group(stream_name, consumer_group)
            
            # Read messages
            messages = await self.client.xreadgroup(
                consumer_group,
                consumer_name,
                {stream_name: last_id},
                count=count,
                block=block
            )
            
            if messages:
                self.logger.debug(
                    "Read messages from stream",
                    stream_name=stream_name,
                    count=len(messages[0][1])
                )
            
            return messages
            
        except Exception as e:
            self.logger.error("Failed to read from stream", stream_name=stream_name, error=str(e))
            raise
    
    @metrics_decorator("stream_ack", "redis")
    async def acknowledge_message(self, stream_name: str, consumer_group: str, message_id: str) -> int:
        """
        Acknowledge a message in the consumer group.
        
        Args:
            stream_name: Name of the stream
            consumer_group: Consumer group name
            message_id: Message ID to acknowledge
            
        Returns:
            Number of acknowledged messages
        """
        try:
            result = await self.client.xack(stream_name, consumer_group, message_id)
            self.logger.debug("Acknowledged message", stream_name=stream_name, message_id=message_id)
            return result
        except Exception as e:
            self.logger.error("Failed to acknowledge message", stream_name=stream_name, message_id=message_id, error=str(e))
            raise
    
    @metrics_decorator("stream_pending", "redis")
    async def get_pending_messages(
        self,
        stream_name: str,
        consumer_group: str,
        consumer_name: str = None,
        count: int = 100
    ) -> List[Tuple[str, str, int, int]]:
        """
        Get pending messages for a consumer group.
        
        Args:
            stream_name: Name of the stream
            consumer_group: Consumer group name
            consumer_name: Consumer name (optional filter)
            count: Maximum number of pending messages to return
            
        Returns:
            List of (message_id, consumer_name, idle_time, delivery_count) tuples
        """
        try:
            pending = await self.client.xpending_range(
                stream_name,
                consumer_group,
                min="-",
                max="+",
                count=count,
                consumer=consumer_name
            )
            
            self.logger.debug("Got pending messages", stream_name=stream_name, count=len(pending))
            return pending
            
        except Exception as e:
            self.logger.error("Failed to get pending messages", stream_name=stream_name, error=str(e))
            raise
    
    @metrics_decorator("stream_claim", "redis")
    async def claim_pending_messages(
        self,
        stream_name: str,
        consumer_group: str,
        consumer_name: str,
        min_idle_time: int = 60000,
        message_ids: List[str] = None
    ) -> List[Tuple[str, List[Tuple[str, str]]]]:
        """
        Claim pending messages for a consumer.
        
        Args:
            stream_name: Name of the stream
            consumer_group: Consumer group name
            consumer_name: Consumer name to claim for
            min_idle_time: Minimum idle time in milliseconds
            message_ids: Specific message IDs to claim (optional)
            
        Returns:
            List of claimed messages
        """
        try:
            if message_ids:
                claimed = await self.client.xclaim(
                    stream_name,
                    consumer_group,
                    consumer_name,
                    min_idle_time,
                    message_ids
                )
            else:
                claimed = await self.client.xautoclaim(
                    stream_name,
                    consumer_group,
                    consumer_name,
                    min_idle_time,
                    "0-0"
                )
            
            self.logger.debug("Claimed messages", stream_name=stream_name, count=len(claimed))
            return claimed
            
        except Exception as e:
            self.logger.error("Failed to claim messages", stream_name=stream_name, error=str(e))
            raise
    
    @metrics_decorator("stream_info", "redis")
    async def get_stream_info(self, stream_name: str) -> Dict[str, Any]:
        """
        Get information about a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            Stream information dictionary
        """
        try:
            info = await self.client.xinfo_stream(stream_name)
            return info
        except Exception as e:
            self.logger.error("Failed to get stream info", stream_name=stream_name, error=str(e))
            raise
    
    @metrics_decorator("stream_groups", "redis")
    async def get_consumer_groups(self, stream_name: str) -> List[Dict[str, Any]]:
        """
        Get consumer groups for a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            List of consumer group information
        """
        try:
            groups = await self.client.xinfo_groups(stream_name)
            return groups
        except Exception as e:
            self.logger.error("Failed to get consumer groups", stream_name=stream_name, error=str(e))
            raise
    
    async def _ensure_consumer_group(self, stream_name: str, consumer_group: str):
        """Ensure consumer group exists, create if it doesn't."""
        try:
            # Try to create consumer group (will fail if it already exists)
            await self.client.xgroup_create(stream_name, consumer_group, id="0", mkstream=True)
            self.logger.info("Created consumer group", stream_name=stream_name, group=consumer_group)
        except redis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                # Group already exists
                self.logger.debug("Consumer group already exists", stream_name=stream_name, group=consumer_group)
            else:
                raise
    
    async def health_check(self) -> bool:
        """Perform health check on Redis connection."""
        try:
            await self.client.ping()
            self._is_healthy = True
            self.metrics.set_health_status("redis", "ping", True)
            return True
        except Exception as e:
            self._is_healthy = False
            self.metrics.set_health_status("redis", "ping", False)
            self.metrics.record_error("redis", "health_check_failed", "unknown")
            self.logger.error("Redis health check failed", error=str(e))
            return False
    
    @property
    def is_healthy(self) -> bool:
        """Check if Redis connection is healthy."""
        return self._is_healthy
    
    async def get_connection_count(self) -> int:
        """Get current number of active connections."""
        try:
            info = await self.client.info("clients")
            return int(info.get("connected_clients", 0))
        except Exception as e:
            self.logger.error("Failed to get connection count", error=str(e))
            return 0
    
    async def start_health_monitoring(self, interval: int = 30):
        """Start periodic health monitoring."""
        async def health_monitor():
            while True:
                await self.health_check()
                connection_count = await self.get_connection_count()
                self.metrics.set_redis_connections(connection_count)
                await asyncio.sleep(interval)
        
        self._health_check_task = asyncio.create_task(health_monitor())
        self.logger.info("Started Redis health monitoring", interval=interval)
    
    async def stop_health_monitoring(self):
        """Stop health monitoring."""
        if self._health_check_task:
            self._health_check_task.cancel()
            try:
                await self._health_check_task
            except asyncio.CancelledError:
                pass
            self.logger.info("Stopped Redis health monitoring")


# Global Redis client instance
_redis_client: Optional[RedisClient] = None


def get_redis_client() -> RedisClient:
    """Get the global Redis client instance."""
    global _redis_client
    if _redis_client is None:
        _redis_client = RedisClient()
    return _redis_client


async def init_redis_client() -> RedisClient:
    """Initialize and connect the global Redis client."""
    client = get_redis_client()
    await client.connect()
    await client.start_health_monitoring()
    return client


async def close_redis_client():
    """Close the global Redis client."""
    global _redis_client
    if _redis_client:
        await _redis_client.stop_health_monitoring()
        await _redis_client.disconnect()
        _redis_client = None 