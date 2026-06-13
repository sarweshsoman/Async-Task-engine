"""
Application configuration using Pydantic settings.
Centralizes all environment variables and configuration.
"""
from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", case_sensitive=True)

    # Redis configuration
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0
    REDIS_PASSWORD: Optional[str] = None

    # Worker configuration
    WORKER_CONCURRENCY: int = 4
    # Maximum retry attempts after the initial run (1 initial + MAX_RETRIES retries).
    MAX_RETRIES: int = 3
    STALE_JOB_TIMEOUT_SECONDS: int = 300
    SCHEDULER_CHECK_INTERVAL: float = 1.0

    # Application configuration
    LOG_LEVEL: str = "INFO"
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    MAX_PAYLOAD_BYTES: int = 65536


# Global settings instance
settings = Settings()
