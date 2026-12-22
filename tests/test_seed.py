from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings
from app.models import Account, Event
from scripts.seed import (
    DEFAULT_CAPACITY,
    DEFAULT_EVENT_ID,
    DEFAULT_EVENT_TITLE,
    DEFAULT_INITIAL_BALANCE_MINOR,
    DEFAULT_PRICE_MINOR,
    DEFAULT_USER_COUNT,
    SeedConflictError,
    SeedOptions,
    SeedResetForbiddenError,
    load_user_id,
    seed_database,
)


async def test_default_seed_creates_event_and_5000_users(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    summary = await seed_database(test_app_settings, SeedOptions())

    assert summary.event_id == DEFAULT_EVENT_ID
    assert summary.event_title == DEFAULT_EVENT_TITLE
    assert summary.price_minor == DEFAULT_PRICE_MINOR
    assert summary.capacity == DEFAULT_CAPACITY
    assert summary.available == DEFAULT_CAPACITY
    assert summary.user_count == DEFAULT_USER_COUNT == 5_000
    assert summary.initial_balance_minor == DEFAULT_INITIAL_BALANCE_MINOR

    async with db_engine.connect() as connection:
        available = await connection.scalar(
            select(Event.available).where(Event.event_id == DEFAULT_EVENT_ID)
        )
        price_minor = await connection.scalar(
            select(Event.price_minor).where(Event.event_id == DEFAULT_EVENT_ID)
        )
        account_count = await connection.scalar(select(func.count()).select_from(Account))
        first_balance = await connection.scalar(
            select(Account.balance_minor).where(Account.user_id == load_user_id(1))
        )
        last_balance = await connection.scalar(
            select(Account.balance_minor).where(
                Account.user_id == load_user_id(DEFAULT_USER_COUNT)
            )
        )

    assert available == 10
    assert price_minor == DEFAULT_PRICE_MINOR
    assert account_count == 5_000
    assert first_balance == DEFAULT_INITIAL_BALANCE_MINOR
    assert last_balance == DEFAULT_INITIAL_BALANCE_MINOR


async def test_seed_is_idempotent_without_reset(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    options = SeedOptions(user_count=25)

    first = await seed_database(test_app_settings, options)
    second = await seed_database(test_app_settings, options)

    assert first.available == second.available == 10
    assert first.reset is False
    assert second.reset is False

    async with db_engine.connect() as connection:
        event_count = await connection.scalar(select(func.count()).select_from(Event))
        account_count = await connection.scalar(select(func.count()).select_from(Account))
    assert event_count == 1
    assert account_count == 25


async def test_seed_detects_drift_and_reset_restores_state(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    options = SeedOptions(user_count=5)
    await seed_database(test_app_settings, options)

    first_user_id = load_user_id(1)
    async with db_engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE events SET available = available - 1, version = version + 1 "
                "WHERE event_id = CAST(:event_id AS uuid)"
            ),
            {"event_id": DEFAULT_EVENT_ID},
        )
        await connection.execute(
            text(
                "UPDATE accounts SET balance_minor = balance_minor - :price, "
                "version = version + 1 WHERE user_id = CAST(:user_id AS uuid)"
            ),
            {"price": DEFAULT_PRICE_MINOR, "user_id": first_user_id},
        )

    with pytest.raises(SeedConflictError):
        await seed_database(test_app_settings, options)

    async with db_engine.connect() as connection:
        available_after_conflict = await connection.scalar(
            select(Event.available).where(Event.event_id == DEFAULT_EVENT_ID)
        )
        balance_after_conflict = await connection.scalar(
            select(Account.balance_minor).where(Account.user_id == first_user_id)
        )
    assert available_after_conflict == 9
    assert balance_after_conflict == DEFAULT_INITIAL_BALANCE_MINOR - DEFAULT_PRICE_MINOR

    extra_user_id = uuid4()
    async with db_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO accounts (user_id, balance_minor) "
                "VALUES (CAST(:user_id AS uuid), 777)"
            ),
            {"user_id": extra_user_id},
        )

    summary = await seed_database(test_app_settings, SeedOptions(user_count=7, reset=True))

    async with db_engine.connect() as connection:
        available = await connection.scalar(
            select(Event.available).where(Event.event_id == DEFAULT_EVENT_ID)
        )
        account_count = await connection.scalar(select(func.count()).select_from(Account))
        restored_balance = await connection.scalar(
            select(Account.balance_minor).where(Account.user_id == first_user_id)
        )
        extra_count = await connection.scalar(
            select(func.count()).select_from(Account).where(Account.user_id == extra_user_id)
        )

    assert summary.reset is True
    assert summary.available == 10
    assert available == 10
    assert account_count == 7
    assert restored_balance == DEFAULT_INITIAL_BALANCE_MINOR
    assert extra_count == 0


async def test_reset_is_forbidden_in_production(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    production_settings = test_app_settings.model_copy(update={"app_env": "production"})

    with pytest.raises(SeedResetForbiddenError):
        await seed_database(
            production_settings,
            SeedOptions(user_count=1, reset=True),
        )

    async with db_engine.connect() as connection:
        event_count = await connection.scalar(select(func.count()).select_from(Event))
        account_count = await connection.scalar(select(func.count()).select_from(Account))
    assert event_count == 0
    assert account_count == 0


@pytest.mark.parametrize(
    "overrides",
    [
        {"event_title": "   "},
        {"price_minor": 0},
        {"capacity": 0},
        {"user_count": 0},
        {"initial_balance_minor": 4_999},
    ],
)
def test_seed_options_reject_invalid_values(overrides: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        SeedOptions(**overrides)
