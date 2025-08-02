"""
Configuration management for the Redis Analytics Pipeline.
Uses Pydantic settings for type-safe configuration with environment variable support.
"""

import os
from typing import Optional
from pydantic import BaseSettings, Field, validator
from pydantic_settings import BaseSettings


class RedisConfig(BaseSettings):
    """Redis configuration settings."""
    
    host: str = Field(default="localhost", env="REDIS_HOST")
    port: int = Field(default=6379, env="REDIS_PORT")
    password: Optional[str] = Field(default=None, env="REDIS_PASSWORD")
    db: int = Field(default=0, env="REDIS_DB")
    stream_name: str = Field(default="analytics_events", env="REDIS_STREAM_NAME")
    consumer_group: str = Field(default="analytics_consumers", env="REDIS_CONSUMER_GROUP")
    consumer_name: str = Field(default="consumer-1", env="REDIS_CONSUMER_NAME")
    batch_size: int = Field(default=1000, env="REDIS_BATCH_SIZE")
    poll_timeout: int = Field(default=1000, env="REDIS_POLL_TIMEOUT")
    
    class Config:
        env_prefix = "REDIS_"


class BigQueryConfig(BaseSettings):
    """BigQuery configuration settings."""
    
    project_id: str = Field(..., env="BIGQUERY_PROJECT_ID")
    dataset_id: str = Field(default="analytics_data", env="BIGQUERY_DATASET_ID")
    table_id: str = Field(default="events", env="BIGQUERY_TABLE_ID")
    location: str = Field(default="US", env="BIGQUERY_LOCATION")
    batch_size: int = Field(default=1000, env="BIGQUERY_BATCH_SIZE")
    
    class Config:
        env_prefix = "BIGQUERY_"


class KafkaConfig(BaseSettings):
    """Kafka configuration settings."""
    
    bootstrap_servers: str = Field(default="localhost:9092", env="KAFKA_BOOTSTRAP_SERVERS")
    topic: str = Field(default="analytics_events", env="KAFKA_TOPIC")
    group_id: str = Field(default="analytics_consumers", env="KAFKA_GROUP_ID")
    auto_offset_reset: str = Field(default="earliest", env="KAFKA_AUTO_OFFSET_RESET")
    
    class Config:
        env_prefix = "KAFKA_"


class MonitoringConfig(BaseSettings):
    """Monitoring and observability configuration."""
    
    prometheus_port: int = Field(default=8000, env="PROMETHEUS_PORT")
    metrics_path: str = Field(default="/metrics", env="METRICS_PATH")
    log_level: str = Field(default="INFO", env="LOG_LEVEL")
    enable_tracing: bool = Field(default=True, env="ENABLE_TRACING")
    
    class Config:
        env_prefix = "MONITORING_"


class ProcessingConfig(BaseSettings):
    """Data processing configuration."""
    
    num_workers: int = Field(default=4, env="NUM_WORKERS")
    batch_timeout: int = Field(default=30, env="BATCH_TIMEOUT")
    max_retries: int = Field(default=3, env="MAX_RETRIES")
    retry_delay: int = Field(default=1, env="RETRY_DELAY")
    
    class Config:
        env_prefix = "PROCESSING_"


class AppConfig(BaseSettings):
    """Main application configuration."""
    
    # Environment
    environment: str = Field(default="development", env="ENVIRONMENT")
    debug: bool = Field(default=False, env="DEBUG")
    
    # Service configuration
    service_name: str = Field(default="redis-analytics-pipeline", env="SERVICE_NAME")
    service_version: str = Field(default="1.0.0", env="SERVICE_VERSION")
    
    # API configuration
    api_host: str = Field(default="0.0.0.0", env="API_HOST")
    api_port: int = Field(default=8080, env="API_PORT")
    
    # Sub-configurations
    redis: RedisConfig = RedisConfig()
    bigquery: BigQueryConfig = BigQueryConfig()
    kafka: KafkaConfig = KafkaConfig()
    monitoring: MonitoringConfig = MonitoringConfig()
    processing: ProcessingConfig = ProcessingConfig()
    
    @validator("environment")
    def validate_environment(cls, v):
        allowed = ["development", "staging", "production"]
        if v not in allowed:
            raise ValueError(f"Environment must be one of {allowed}")
        return v
    
    @validator("log_level")
    def validate_log_level(cls, v):
        allowed = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if v.upper() not in allowed:
            raise ValueError(f"Log level must be one of {allowed}")
        return v.upper()
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False


# Global configuration instance
config = AppConfig()


def get_config() -> AppConfig:
    """Get the global configuration instance."""
    return config


def reload_config() -> AppConfig:
    """Reload configuration from environment variables."""
    global config
    config = AppConfig()
    return config 