from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Final

import asyncpg
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
ALEMBIC_INI: Final[Path] = PROJECT_ROOT / "alembic.ini"
TABLES_TO_TRUNCATE: Final[str] = (
    "order_notifications, processed_messages, outbox_events, orders, "
    "idempotency_keys, accounts, events"
)


class TestEnvironmentSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    test_database_url: SecretStr
    test_rabbitmq_url: SecretStr


def _build_alembic_config(database_url: str) -> Config:
    config = Config(str(ALEMBIC_INI))
    config.attributes["database_url"] = database_url
    return config


async def _ensure_database_exists(database_url: str) -> None:
    url = make_url(database_url)
    database = url.database
    if database is None:
        raise RuntimeError("TEST_DATABASE_URL must include a database name")
    if not database.endswith("_test"):
        raise RuntimeError("TEST_DATABASE_URL must point to a database ending with _test")

    admin_url = url.set(drivername="postgresql", database="postgres")
    connection = await asyncpg.connect(admin_url.render_as_string(hide_password=False))
    try:
        exists = await connection.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1",
            database,
        )
        if exists is None:
            quoted_database = '"' + database.replace('"', '""') + '"'
            await connection.execute(f"CREATE DATABASE {quoted_database}")
    finally:
        await connection.close()


@pytest.fixture(scope="session")
def test_database_url() -> str:
    return TestEnvironmentSettings().test_database_url.get_secret_value()


@pytest.fixture(scope="session")
def test_rabbitmq_url() -> str:
    return TestEnvironmentSettings().test_rabbitmq_url.get_secret_value()


@pytest.fixture(scope="session")
def alembic_config(test_database_url: str) -> Config:
    return _build_alembic_config(test_database_url)


@pytest.fixture(scope="session", autouse=True)
def migrated_database(test_database_url: str) -> None:
    asyncio.run(_ensure_database_exists(test_database_url))
    command.upgrade(_build_alembic_config(test_database_url), "head")


@pytest_asyncio.fixture
async def db_engine(test_database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(test_database_url, poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def clean_database(db_engine: AsyncEngine) -> AsyncIterator[None]:
    async with db_engine.begin() as connection:
        await connection.execute(text(f"TRUNCATE TABLE {TABLES_TO_TRUNCATE}"))
    yield


@pytest.fixture
def test_app_settings(test_database_url: str) -> Settings:
    return Settings(
        app_env="test",
        database_url=SecretStr(test_database_url),
        rabbitmq_url=SecretStr("amqp://test:test@127.0.0.1:5672/"),
        db_pool_timeout_seconds=1.0,
    )
