from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import BookingStrategyName, Settings
from app.errors import OptimisticConflictError
from app.main import create_app
from app.models import Account, Event, IdempotencyKey, Order, OutboxEvent

EVENT_ID = UUID("11111111-1111-4111-8111-111111111111")
SECOND_EVENT_ID = UUID("22222222-2222-4222-8222-222222222222")
UNKNOWN_EVENT_ID = UUID("33333333-3333-4333-8333-333333333333")
USER_ID = UUID("00000000-0000-4000-8000-000000000001")
OTHER_USER_ID = UUID("00000000-0000-4000-8000-000000000002")
PRICE_MINOR = 5000
CAPACITY = 10
INITIAL_BALANCE_MINOR = 100000
ALL_STRATEGIES = [
    BookingStrategyName.PESSIMISTIC,
    BookingStrategyName.OPTIMISTIC,
    BookingStrategyName.ATOMIC,
]


@asynccontextmanager
async def _open_client(
    settings: Settings,
) -> AsyncIterator[tuple[httpx.AsyncClient, FastAPI]]:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client, app


def _with_strategy(settings: Settings, strategy: BookingStrategyName) -> Settings:
    return settings.model_copy(update={"booking_strategy": strategy})


async def _insert_event(
    engine: AsyncEngine,
    *,
    event_id: UUID = EVENT_ID,
    price_minor: int = PRICE_MINOR,
    capacity: int = CAPACITY,
    available: int = CAPACITY,
) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            insert(Event).values(
                event_id=event_id,
                title="Test event",
                price_minor=price_minor,
                capacity=capacity,
                available=available,
            )
        )


async def _insert_account(
    engine: AsyncEngine,
    *,
    user_id: UUID = USER_ID,
    balance_minor: int = INITIAL_BALANCE_MINOR,
) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            insert(Account).values(user_id=user_id, balance_minor=balance_minor)
        )


async def _scalar(engine: AsyncEngine, statement: Any) -> Any:
    async with engine.connect() as connection:
        return (await connection.execute(statement)).scalar_one()


async def _account_state(engine: AsyncEngine, user_id: UUID = USER_ID) -> tuple[int, int]:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                select(Account.balance_minor, Account.version).where(
                    Account.user_id == user_id
                )
            )
        ).one()
        return row.balance_minor, row.version


async def _event_state(
    engine: AsyncEngine,
    event_id: UUID = EVENT_ID,
) -> tuple[int, int]:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                select(Event.available, Event.version).where(Event.event_id == event_id)
            )
        ).one()
        return row.available, row.version


async def _count(engine: AsyncEngine, model: type[Any]) -> int:
    async with engine.connect() as connection:
        return int(
            (
                await connection.execute(select(func.count()).select_from(model))
            ).scalar_one()
        )


async def _idempotency_row(
    engine: AsyncEngine,
    *,
    user_id: UUID = USER_ID,
    key: str,
) -> Any:
    async with engine.connect() as connection:
        return (
            await connection.execute(
                select(
                    IdempotencyKey.request_hash,
                    IdempotencyKey.response_status,
                    IdempotencyKey.response_body,
                ).where(
                    IdempotencyKey.user_id == user_id,
                    IdempotencyKey.key == key,
                )
            )
        ).one_or_none()


def _headers(
    *,
    key: str = "key-1",
    user_id: UUID = USER_ID,
) -> dict[str, str]:
    return {"Idempotency-Key": key, "X-User-Id": str(user_id)}


def _reserve_url(event_id: UUID = EVENT_ID) -> str:
    return f"/api/v1/events/{event_id}/reserve"


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_reserve_success_creates_order_and_outbox(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    settings = _with_strategy(test_app_settings, strategy)

    async with _open_client(settings) as (client, _):
        response = await client.post(_reserve_url(), headers=_headers())

    assert response.status_code == 201
    body = response.json()
    assert body["user_id"] == str(USER_ID)
    assert body["event_id"] == str(EVENT_ID)
    assert body["amount_minor"] == PRICE_MINOR
    assert UUID(body["order_id"])
    assert "Idempotent-Replayed" not in response.headers

    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR - PRICE_MINOR, 1)
    assert await _event_state(db_engine) == (CAPACITY - 1, 1)
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1
    key_row = await _idempotency_row(db_engine, key="key-1")
    assert key_row.response_status == 201
    assert key_row.response_body == body

    async with db_engine.connect() as connection:
        order_row = (
            await connection.execute(
                select(
                    Order.user_id,
                    Order.event_id,
                    Order.amount_minor,
                )
            )
        ).one()
        outbox_row = (
            await connection.execute(select(OutboxEvent.type, OutboxEvent.payload))
        ).one()
    assert order_row.user_id == USER_ID
    assert order_row.event_id == EVENT_ID
    assert order_row.amount_minor == PRICE_MINOR
    assert outbox_row.type == "order.created"
    assert outbox_row.payload["order_id"] == body["order_id"]
    assert outbox_row.payload["amount_minor"] == PRICE_MINOR

    async with _open_client(settings) as (client, _):
        order_response = await client.get(f"/api/v1/orders/{body['order_id']}")

    assert order_response.status_code == 200
    order_body = order_response.json()
    assert order_body["order_id"] == body["order_id"]
    assert order_body["user_id"] == str(USER_ID)
    assert order_body["event_id"] == str(EVENT_ID)
    assert order_body["amount_minor"] == PRICE_MINOR
    assert order_body["created_at"]


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_reserve_insufficient_funds_is_cached_without_side_effects(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine, balance_minor=PRICE_MINOR - 1)
    settings = _with_strategy(test_app_settings, strategy)

    async with _open_client(settings) as (client, _):
        first = await client.post(_reserve_url(), headers=_headers(key="poor-key"))
        replay = await client.post(_reserve_url(), headers=_headers(key="poor-key"))

    assert first.status_code == 402
    assert first.json() == {"detail": "insufficient_funds"}
    assert "Idempotent-Replayed" not in first.headers
    assert replay.status_code == 402
    assert replay.json() == first.json()
    assert replay.headers["Idempotent-Replayed"] == "true"

    assert await _account_state(db_engine) == (PRICE_MINOR - 1, 0)
    assert await _event_state(db_engine) == (CAPACITY, 0)
    assert await _count(db_engine, Order) == 0
    assert await _count(db_engine, OutboxEvent) == 0
    key_row = await _idempotency_row(db_engine, key="poor-key")
    assert key_row.response_status == 402
    assert key_row.response_body == {"detail": "insufficient_funds"}


async def test_reserve_unknown_user_returns_402_and_caches_key(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    await _insert_event(db_engine)

    async with _open_client(test_app_settings) as (client, _):
        first = await client.post(
            _reserve_url(),
            headers=_headers(key="ghost-key", user_id=OTHER_USER_ID),
        )
        replay = await client.post(
            _reserve_url(),
            headers=_headers(key="ghost-key", user_id=OTHER_USER_ID),
        )

    assert first.status_code == 402
    assert first.json() == {"detail": "insufficient_funds"}
    assert replay.status_code == 402
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert await _count(db_engine, Order) == 0
    assert await _count(db_engine, OutboxEvent) == 0
    assert await _event_state(db_engine) == (CAPACITY, 0)
    key_row = await _idempotency_row(db_engine, user_id=OTHER_USER_ID, key="ghost-key")
    assert key_row.response_status == 402


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_reserve_capacity_exhausted_is_cached_without_side_effects(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    await _insert_event(db_engine, available=0)
    await _insert_account(db_engine)
    settings = _with_strategy(test_app_settings, strategy)

    async with _open_client(settings) as (client, _):
        first = await client.post(_reserve_url(), headers=_headers(key="capacity-key"))
        replay = await client.post(_reserve_url(), headers=_headers(key="capacity-key"))

    assert first.status_code == 409
    assert first.json() == {"detail": "capacity_exhausted"}
    assert replay.status_code == 409
    assert replay.json() == first.json()
    assert replay.headers["Idempotent-Replayed"] == "true"

    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR, 0)
    assert await _event_state(db_engine) == (0, 0)
    assert await _count(db_engine, Order) == 0
    assert await _count(db_engine, OutboxEvent) == 0
    key_row = await _idempotency_row(db_engine, key="capacity-key")
    assert key_row.response_status == 409
    assert key_row.response_body == {"detail": "capacity_exhausted"}


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_reserve_replay_returns_original_response_once(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    settings = _with_strategy(test_app_settings, strategy)

    async with _open_client(settings) as (client, _):
        first = await client.post(_reserve_url(), headers=_headers(key="replay-key"))
        replay = await client.post(_reserve_url(), headers=_headers(key="replay-key"))

    assert first.status_code == 201
    assert replay.status_code == 201
    assert replay.json() == first.json()
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR - PRICE_MINOR, 1)
    assert await _event_state(db_engine) == (CAPACITY - 1, 1)
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1


async def test_reserve_same_key_other_event_returns_422_and_keeps_original(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    await _insert_event(db_engine)
    await _insert_event(db_engine, event_id=SECOND_EVENT_ID)
    await _insert_account(db_engine)

    async with _open_client(test_app_settings) as (client, _):
        original = await client.post(_reserve_url(), headers=_headers(key="shared-key"))
        conflict = await client.post(
            _reserve_url(SECOND_EVENT_ID),
            headers=_headers(key="shared-key"),
        )
        replay = await client.post(_reserve_url(), headers=_headers(key="shared-key"))

    assert original.status_code == 201
    assert conflict.status_code == 422
    assert conflict.json() == {
        "detail": "idempotency key reused with a different request"
    }
    assert "Idempotent-Replayed" not in conflict.headers
    assert replay.status_code == 201
    assert replay.json() == original.json()
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR - PRICE_MINOR, 1)
    assert await _event_state(db_engine) == (CAPACITY - 1, 1)
    assert await _event_state(db_engine, SECOND_EVENT_ID) == (CAPACITY, 0)
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1
    key_row = await _idempotency_row(db_engine, key="shared-key")
    assert key_row.response_status == 201
    assert key_row.response_body == original.json()


async def test_reserve_missing_or_invalid_headers_returns_400(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)

    async with _open_client(test_app_settings) as (client, _):
        missing_key = await client.post(
            _reserve_url(),
            headers={"X-User-Id": str(USER_ID)},
        )
        missing_user = await client.post(
            _reserve_url(),
            headers={"Idempotency-Key": "key-1"},
        )
        invalid_user = await client.post(
            _reserve_url(),
            headers={"Idempotency-Key": "key-1", "X-User-Id": "not-a-uuid"},
        )
        blank_key = await client.post(
            _reserve_url(),
            headers={"Idempotency-Key": "   ", "X-User-Id": str(USER_ID)},
        )

    assert missing_key.status_code == 400
    assert missing_key.json() == {"detail": "missing Idempotency-Key"}
    assert missing_user.status_code == 400
    assert missing_user.json() == {"detail": "missing X-User-Id"}
    assert invalid_user.status_code == 400
    assert invalid_user.json() == {"detail": "invalid X-User-Id"}
    assert blank_key.status_code == 400
    assert blank_key.json() == {"detail": "missing Idempotency-Key"}
    assert await _count(db_engine, IdempotencyKey) == 0
    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR, 0)


async def test_reserve_unknown_event_returns_404_and_does_not_cache_key(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    await _insert_account(db_engine)

    async with _open_client(test_app_settings) as (client, _):
        missing = await client.post(
            _reserve_url(UNKNOWN_EVENT_ID),
            headers=_headers(key="fresh-key"),
        )
        assert missing.status_code == 404
        assert missing.json() == {"detail": "event not found"}
        assert await _count(db_engine, IdempotencyKey) == 0

        await _insert_event(db_engine, event_id=UNKNOWN_EVENT_ID)
        retried = await client.post(
            _reserve_url(UNKNOWN_EVENT_ID),
            headers=_headers(key="fresh-key"),
        )

    assert retried.status_code == 201
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1


async def test_get_unknown_order_returns_404(
    test_app_settings: Settings,
) -> None:
    async with _open_client(test_app_settings) as (client, _):
        response = await client.get(
            "/api/v1/orders/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        )

    assert response.status_code == 404
    assert response.json() == {"detail": "order not found"}


async def test_reserve_pool_timeout_returns_503_and_does_not_cache_key(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    settings = test_app_settings.model_copy(
        update={
            "db_pool_size": 1,
            "db_max_overflow": 0,
            "db_pool_timeout_seconds": 0.2,
            "retry_after_seconds": 3,
        }
    )

    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            async with app.state.db_engine.connect() as held_connection:
                await held_connection.execute(text("SELECT 1"))
                overloaded = await client.post(
                    _reserve_url(),
                    headers=_headers(key="pool-key"),
                )
            assert overloaded.status_code == 503
            assert overloaded.json() == {"detail": "service unavailable"}
            assert overloaded.headers["Retry-After"] == "3"
            assert await _count(db_engine, IdempotencyKey) == 0
            assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR, 0)

            retried = await client.post(
                _reserve_url(),
                headers=_headers(key="pool-key"),
            )

    assert retried.status_code == 201
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1


async def test_optimistic_exhausted_retries_returns_503_and_rolls_back_key(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    settings = test_app_settings.model_copy(
        update={
            "booking_strategy": BookingStrategyName.OPTIMISTIC,
            "retry_after_seconds": 2,
        }
    )
    attempts = 0

    async def always_conflict(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        raise OptimisticConflictError

    async def no_sleep(delay: float) -> None:
        return None

    app = create_app(settings)
    async with app.router.lifespan_context(app):
        service = app.state.booking_service
        monkeypatch.setattr(service.strategy, "reserve", always_conflict)
        monkeypatch.setattr(service, "_sleep", no_sleep)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            response = await client.post(
                _reserve_url(),
                headers=_headers(key="retry-key"),
            )

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}
    assert response.headers["Retry-After"] == "2"
    assert attempts == 15
    assert await _count(db_engine, IdempotencyKey) == 0
    assert await _count(db_engine, Order) == 0
    assert await _count(db_engine, OutboxEvent) == 0
    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR, 0)
    assert await _event_state(db_engine) == (CAPACITY, 0)


async def test_optimistic_retry_releases_pool_connection_during_jitter(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    settings = test_app_settings.model_copy(
        update={
            "booking_strategy": BookingStrategyName.OPTIMISTIC,
            "db_pool_size": 1,
            "db_max_overflow": 0,
            "db_pool_timeout_seconds": 0.2,
        }
    )
    attempts = 0
    sleeps = 0

    app = create_app(settings)
    async with app.router.lifespan_context(app):
        service = app.state.booking_service
        original_reserve = service.strategy.reserve

        async def flaky_reserve(*args: Any, **kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OptimisticConflictError
            return await original_reserve(*args, **kwargs)

        async def checking_sleep(delay: float) -> None:
            nonlocal sleeps
            sleeps += 1
            async with app.state.db_engine.connect() as connection:
                await connection.execute(text("SELECT 1"))

        monkeypatch.setattr(service.strategy, "reserve", flaky_reserve)
        monkeypatch.setattr(service, "_sleep", checking_sleep)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            response = await client.post(
                _reserve_url(),
                headers=_headers(key="jitter-key"),
            )

    assert response.status_code == 201
    assert attempts == 2
    assert sleeps == 1
    assert await _count(db_engine, IdempotencyKey) == 1
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1
    assert await _account_state(db_engine) == (INITIAL_BALANCE_MINOR - PRICE_MINOR, 1)
    assert await _event_state(db_engine) == (CAPACITY - 1, 1)
