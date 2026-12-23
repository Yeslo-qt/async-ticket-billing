from __future__ import annotations

from enum import Enum
from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class BookingStrategyName(str, Enum):
    PESSIMISTIC = "pessimistic"
    OPTIMISTIC = "optimistic"
    ATOMIC = "atomic"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_env: Literal["development", "test", "production"] = "development"
    database_url: SecretStr
    rabbitmq_url: SecretStr

    booking_strategy: BookingStrategyName = BookingStrategyName.ATOMIC
    db_pool_size: int = Field(default=20, ge=1, le=100)
    db_max_overflow: int = Field(default=10, ge=0, le=100)
    db_pool_timeout_seconds: float = Field(default=30.0, gt=0.0, le=300.0)
    retry_after_seconds: int = Field(default=1, ge=1, le=300)
    outbox_batch_size: int = Field(default=100, ge=1, le=1000)
    worker_poll_interval_seconds: float = Field(default=0.5, gt=0.0, le=60.0)
    worker_reconnect_initial_seconds: float = Field(default=1.0, gt=0.0, le=60.0)
    worker_reconnect_max_seconds: float = Field(default=30.0, gt=0.0, le=300.0)
    rabbitmq_publish_timeout_seconds: float = Field(default=10.0, gt=0.0, le=120.0)
    consumer_prefetch_count: int = Field(default=20, ge=1, le=1000)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL must use the postgresql+asyncpg:// scheme")
        return value

    @field_validator("rabbitmq_url")
    @classmethod
    def validate_rabbitmq_url(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().startswith(("amqp://", "amqps://")):
            raise ValueError("RABBITMQ_URL must use the amqp:// or amqps:// scheme")
        return value

    @property
    def database_dsn(self) -> str:
        return self.database_url.get_secret_value()

    @property
    def rabbitmq_dsn(self) -> str:
        return self.rabbitmq_url.get_secret_value()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
