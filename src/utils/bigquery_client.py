"""
BigQuery client for the analytics pipeline with batch operations and metrics integration.
Provides high-performance data storage with automatic schema management and error handling.
"""

import asyncio
import json
import time
from typing import Dict, List, Optional, Any, Union
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

from google.cloud import bigquery
from google.cloud.bigquery import SchemaField, Table
from google.api_core import exceptions as google_exceptions
from google.auth.exceptions import GoogleAuthError

from .config import get_config
from .logger import get_logger, LoggerMixin
from .metrics import get_metrics_manager, metrics_decorator


class BigQueryClient(LoggerMixin):
    """High-performance BigQuery client with batch operations and metrics."""
    
    def __init__(self, config=None):
        """Initialize BigQuery client with configuration."""
        self.config = config or get_config().bigquery
        self.logger.info("Initializing BigQuery client", project_id=self.config.project_id)
        
        # BigQuery client
        self.client = bigquery.Client(project=self.config.project_id)
        self.metrics = get_metrics_manager()
        
        # Thread pool for async operations
        self.executor = ThreadPoolExecutor(max_workers=10)
        
        # Batch processing
        self.batch_size = self.config.batch_size
        self.pending_rows = []
        self.last_flush_time = time.time()
        
        # Health check
        self._is_healthy = False
        
        self.logger.info("BigQuery client initialized")
    
    @metrics_decorator("connection_test", "bigquery")
    async def test_connection(self) -> bool:
        """Test BigQuery connection and permissions."""
        try:
            # Test basic operations
            dataset_ref = self.client.dataset(self.config.dataset_id)
            dataset = self.client.get_dataset(dataset_ref)
            
            self._is_healthy = True
            self.metrics.set_health_status("bigquery", "connection", True)
            self.logger.info("BigQuery connection test successful")
            return True
            
        except Exception as e:
            self._is_healthy = False
            self.metrics.set_health_status("bigquery", "connection", False)
            self.metrics.record_error("bigquery", "connection_error", "unknown")
            self.logger.error("BigQuery connection test failed", error=str(e))
            return False
    
    @metrics_decorator("dataset_create", "bigquery")
    async def create_dataset_if_not_exists(self) -> bool:
        """Create BigQuery dataset if it doesn't exist."""
        try:
            dataset_ref = self.client.dataset(self.config.dataset_id)
            
            try:
                self.client.get_dataset(dataset_ref)
                self.logger.info("Dataset already exists", dataset_id=self.config.dataset_id)
                return True
            except google_exceptions.NotFound:
                # Create dataset
                dataset = bigquery.Dataset(dataset_ref)
                dataset.location = self.config.location
                
                await asyncio.get_event_loop().run_in_executor(
                    self.executor,
                    self.client.create_dataset,
                    dataset,
                    timeout=30
                )
                
                self.logger.info("Created dataset", dataset_id=self.config.dataset_id)
                return True
                
        except Exception as e:
            self.logger.error("Failed to create dataset", dataset_id=self.config.dataset_id, error=str(e))
            raise
    
    @metrics_decorator("table_create", "bigquery")
    async def create_table_if_not_exists(self, schema: List[SchemaField] = None) -> bool:
        """Create BigQuery table if it doesn't exist."""
        try:
            table_ref = self.client.dataset(self.config.dataset_id).table(self.config.table_id)
            
            try:
                self.client.get_table(table_ref)
                self.logger.info("Table already exists", table_id=self.config.table_id)
                return True
            except google_exceptions.NotFound:
                # Create table with schema
                if schema is None:
                    schema = self._get_default_schema()
                
                table = Table(table_ref, schema=schema)
                
                await asyncio.get_event_loop().run_in_executor(
                    self.executor,
                    self.client.create_table,
                    table,
                    timeout=30
                )
                
                self.logger.info("Created table", table_id=self.config.table_id)
                return True
                
        except Exception as e:
            self.logger.error("Failed to create table", table_id=self.config.table_id, error=str(e))
            raise
    
    def _get_default_schema(self) -> List[SchemaField]:
        """Get default schema for analytics events."""
        return [
            SchemaField("event_id", "STRING", mode="REQUIRED"),
            SchemaField("event_type", "STRING", mode="REQUIRED"),
            SchemaField("user_id", "STRING", mode="NULLABLE"),
            SchemaField("session_id", "STRING", mode="NULLABLE"),
            SchemaField("timestamp", "TIMESTAMP", mode="REQUIRED"),
            SchemaField("data", "JSON", mode="NULLABLE"),
            SchemaField("metadata", "JSON", mode="NULLABLE"),
            SchemaField("processed_at", "TIMESTAMP", mode="REQUIRED"),
            SchemaField("correlation_id", "STRING", mode="NULLABLE"),
            SchemaField("version", "STRING", mode="NULLABLE"),
        ]
    
    @metrics_decorator("row_insert", "bigquery")
    async def insert_row(self, row_data: Dict[str, Any]) -> bool:
        """
        Insert a single row into BigQuery.
        
        Args:
            row_data: Row data dictionary
            
        Returns:
            True if successful
        """
        try:
            # Add metadata
            row_data["processed_at"] = datetime.now(timezone.utc)
            
            # Insert row
            table_ref = self.client.dataset(self.config.dataset_id).table(self.config.table_id)
            
            errors = await asyncio.get_event_loop().run_in_executor(
                self.executor,
                self.client.insert_rows_json,
                table_ref,
                [row_data],
                timeout=30
            )
            
            if errors:
                self.logger.error("Failed to insert row", errors=errors)
                self.metrics.record_error("bigquery", "insert_error", self.config.table_id)
                return False
            
            self.logger.debug("Inserted row", event_id=row_data.get("event_id"))
            return True
            
        except Exception as e:
            self.logger.error("Failed to insert row", error=str(e))
            self.metrics.record_error("bigquery", "insert_exception", self.config.table_id)
            raise
    
    @metrics_decorator("batch_insert", "bigquery")
    async def insert_batch(self, rows: List[Dict[str, Any]]) -> bool:
        """
        Insert multiple rows into BigQuery in a single operation.
        
        Args:
            rows: List of row data dictionaries
            
        Returns:
            True if successful
        """
        if not rows:
            return True
        
        try:
            # Add metadata to all rows
            processed_at = datetime.now(timezone.utc)
            for row in rows:
                row["processed_at"] = processed_at
            
            # Insert batch
            table_ref = self.client.dataset(self.config.dataset_id).table(self.config.table_id)
            
            errors = await asyncio.get_event_loop().run_in_executor(
                self.executor,
                self.client.insert_rows_json,
                table_ref,
                rows,
                timeout=60
            )
            
            if errors:
                self.logger.error("Failed to insert batch", error_count=len(errors), errors=errors[:5])
                self.metrics.record_error("bigquery", "batch_insert_error", self.config.table_id)
                return False
            
            self.logger.info("Inserted batch", row_count=len(rows))
            return True
            
        except Exception as e:
            self.logger.error("Failed to insert batch", error=str(e))
            self.metrics.record_error("bigquery", "batch_insert_exception", self.config.table_id)
            raise
    
    async def add_to_batch(self, row_data: Dict[str, Any]) -> bool:
        """
        Add a row to the pending batch. Flush if batch is full or timeout reached.
        
        Args:
            row_data: Row data dictionary
            
        Returns:
            True if successfully added to batch
        """
        self.pending_rows.append(row_data)
        
        # Check if we should flush
        should_flush = (
            len(self.pending_rows) >= self.batch_size or
            time.time() - self.last_flush_time >= 30  # 30 second timeout
        )
        
        if should_flush:
            return await self.flush_batch()
        
        return True
    
    async def flush_batch(self) -> bool:
        """Flush pending rows to BigQuery."""
        if not self.pending_rows:
            return True
        
        try:
            rows_to_flush = self.pending_rows.copy()
            self.pending_rows.clear()
            self.last_flush_time = time.time()
            
            success = await self.insert_batch(rows_to_flush)
            
            if success:
                self.metrics.record_batch_metrics(
                    "bigquery", "batch_writer", len(rows_to_flush), time.time() - self.last_flush_time
                )
            
            return success
            
        except Exception as e:
            self.logger.error("Failed to flush batch", error=str(e))
            # Put rows back in pending queue for retry
            self.pending_rows.extend(rows_to_flush)
            return False
    
    @metrics_decorator("query_execute", "bigquery")
    async def execute_query(self, query: str, use_legacy_sql: bool = False) -> List[Dict[str, Any]]:
        """
        Execute a BigQuery SQL query.
        
        Args:
            query: SQL query string
            use_legacy_sql: Whether to use legacy SQL
            
        Returns:
            List of result rows as dictionaries
        """
        try:
            job_config = bigquery.QueryJobConfig(use_legacy_sql=use_legacy_sql)
            
            query_job = await asyncio.get_event_loop().run_in_executor(
                self.executor,
                self.client.query,
                query,
                job_config=job_config,
                timeout=300
            )
            
            # Wait for job to complete
            await asyncio.get_event_loop().run_in_executor(
                self.executor,
                query_job.result
            )
            
            # Convert results to list of dictionaries
            results = []
            for row in query_job:
                results.append(dict(row.items()))
            
            self.logger.info("Query executed successfully", row_count=len(results))
            return results
            
        except Exception as e:
            self.logger.error("Failed to execute query", error=str(e))
            self.metrics.record_error("bigquery", "query_error", "unknown")
            raise
    
    @metrics_decorator("table_info", "bigquery")
    async def get_table_info(self) -> Dict[str, Any]:
        """Get information about the BigQuery table."""
        try:
            table_ref = self.client.dataset(self.config.dataset_id).table(self.config.table_id)
            table = await asyncio.get_event_loop().run_in_executor(
                self.executor,
                self.client.get_table,
                table_ref
            )
            
            return {
                "table_id": table.table_id,
                "dataset_id": table.dataset_id,
                "project_id": table.project,
                "num_rows": table.num_rows,
                "num_bytes": table.num_bytes,
                "created": table.created.isoformat() if table.created else None,
                "modified": table.modified.isoformat() if table.modified else None,
                "schema": [field.to_api_repr() for field in table.schema]
            }
            
        except Exception as e:
            self.logger.error("Failed to get table info", error=str(e))
            raise
    
    @metrics_decorator("table_stats", "bigquery")
    async def get_table_stats(self) -> Dict[str, Any]:
        """Get statistics about the BigQuery table."""
        try:
            query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(DISTINCT DATE(timestamp)) as days_with_data,
                MIN(timestamp) as earliest_timestamp,
                MAX(timestamp) as latest_timestamp,
                COUNT(DISTINCT user_id) as unique_users,
                COUNT(DISTINCT session_id) as unique_sessions
            FROM `{self.config.project_id}.{self.config.dataset_id}.{self.config.table_id}`
            """
            
            results = await self.execute_query(query)
            return results[0] if results else {}
            
        except Exception as e:
            self.logger.error("Failed to get table stats", error=str(e))
            raise
    
    async def health_check(self) -> bool:
        """Perform health check on BigQuery connection."""
        try:
            # Test with a simple query
            query = "SELECT 1 as test"
            await self.execute_query(query)
            
            self._is_healthy = True
            self.metrics.set_health_status("bigquery", "ping", True)
            return True
            
        except Exception as e:
            self._is_healthy = False
            self.metrics.set_health_status("bigquery", "ping", False)
            self.metrics.record_error("bigquery", "health_check_failed", "unknown")
            self.logger.error("BigQuery health check failed", error=str(e))
            return False
    
    @property
    def is_healthy(self) -> bool:
        """Check if BigQuery connection is healthy."""
        return self._is_healthy
    
    async def close(self):
        """Close BigQuery client and flush any pending data."""
        try:
            # Flush any pending rows
            if self.pending_rows:
                await self.flush_batch()
            
            # Close executor
            self.executor.shutdown(wait=True)
            
            self.logger.info("BigQuery client closed")
            
        except Exception as e:
            self.logger.error("Error closing BigQuery client", error=str(e))


# Global BigQuery client instance
_bigquery_client: Optional[BigQueryClient] = None


def get_bigquery_client() -> BigQueryClient:
    """Get the global BigQuery client instance."""
    global _bigquery_client
    if _bigquery_client is None:
        _bigquery_client = BigQueryClient()
    return _bigquery_client


async def init_bigquery_client() -> BigQueryClient:
    """Initialize and test the global BigQuery client."""
    client = get_bigquery_client()
    
    # Test connection
    await client.test_connection()
    
    # Create dataset and table if they don't exist
    await client.create_dataset_if_not_exists()
    await client.create_table_if_not_exists()
    
    return client


async def close_bigquery_client():
    """Close the global BigQuery client."""
    global _bigquery_client
    if _bigquery_client:
        await _bigquery_client.close()
        _bigquery_client = None 