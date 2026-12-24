from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import BookingStrategyName, Settings
from app.main import create_app
from app.models import Account, Event, IdempotencyKey, Order, OutboxEvent

EVENT_ID = UUID("11111111-1111-4111-8111-111111111111")
PRICE_MINOR = 5000
CAPACITY = 10
ALL_STRATEGIES = [
    BookingStrategyName.PESSIMISTIC,
    BookingStrategyName.OPTIMISTIC,
    BookingStrategyName.ATOMIC,
]


def _user_id(index: int) -> UUID:
    return UUID(f"00000000-0000-4000-8000-{index:012x}")


@asynccontextmanager
async def _open_concurrent_client(
    settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        limits = httpx.Limits(max_connections=600, max_keepalive_connections=600)
        timeout = httpx.Timeout(120.0)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
            limits=limits,
            timeout=timeout,
        ) as client:
            yield client


def _concurrency_settings(
    settings: Settings,
    strategy: BookingStrategyName,
) -> Settings:
    return settings.model_copy(
        update={
            "booking_strategy": strategy,
            "db_pool_timeout_seconds": 30.0,
        }
    )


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
                title="Concurrency event",
                price_minor=price_minor,
                capacity=capacity,
                available=available,
            )
        )


async def _insert_accounts(
    engine: AsyncEngine,
    user_ids: Iterable[UUID],
    *,
    balance_minor: int,
) -> None:
    rows = [
        {"user_id": user_id, "balance_minor": balance_minor}
        for user_id in user_ids
    ]
    async with engine.begin() as connection:
        await connection.execute(insert(Account), rows)


async def _send_reservation(
    client: httpx.AsyncClient,
    *,
    event_id: UUID,
    idempotency_key: str,
    user_id: UUID,
) -> httpx.Response:
    return await client.post(
        f"/api/v1/events/{event_id}/reserve",
        headers={
            "Idempotency-Key": idempotency_key,
            "X-User-Id": str(user_id),
        },
    )


async def _send_concurrent_reservations(
    client: httpx.AsyncClient,
    *,
    event_id: UUID,
    requests: list[tuple[str, UUID]],
) -> list[httpx.Response]:
    tasks = [
        _send_reservation(
            client,
            event_id=event_id,
            idempotency_key=key,
            user_id=user_id,
        )
        for key, user_id in requests
    ]
    return list(await asyncio.gather(*tasks))


async def _scalar(engine: AsyncEngine, statement: Any) -> Any:
    async with engine.connect() as connection:
        return (await connection.execute(statement)).scalar_one()


async def _count(engine: AsyncEngine, model: type[Any]) -> int:
    return int(await _scalar(engine, select(func.count()).select_from(model)))


async def _event_available(engine: AsyncEngine, event_id: UUID = EVENT_ID) -> int:
    return int(
        await _scalar(
            engine,
            select(Event.available).where(Event.event_id == event_id),
        )
    )


async def _account_balances(engine: AsyncEngine) -> list[int]:
    async with engine.connect() as connection:
        return [
            int(balance)
            for balance in (await connection.scalars(select(Account.balance_minor))).all()
        ]


async def _idempotency_status_counts(engine: AsyncEngine) -> dict[int, int]:
    async with engine.connect() as connection:
        rows = (
            await connection.execute(
                select(IdempotencyKey.response_status, func.count()).group_by(
                    IdempotencyKey.response_status
                )
            )
        ).all()
    return {int(status): int(count) for status, count in rows if status is not None}


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_500_concurrent_reservations_consume_exact_capacity(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    request_count = 500
    initial_balance = 100_000
    user_ids = [_user_id(index) for index in range(1, request_count + 1)]
    await _insert_event(db_engine)
    await _insert_accounts(db_engine, user_ids, balance_minor=initial_balance)
    settings = _concurrency_settings(test_app_settings, strategy)
    requests = [(f"bulk-key-{index}", user_id) for index, user_id in enumerate(user_ids)]

    async with _open_concurrent_client(settings) as client:
        responses = await _send_concurrent_reservations(
            client,
            event_id=EVENT_ID,
            requests=requests,
        )

    statuses = [response.status_code for response in responses]
    assert statuses.count(201) == CAPACITY
    assert statuses.count(409) == request_count - CAPACITY
    assert set(statuses) == {201, 409}

    assert await _event_available(db_engine) == 0
    assert await _count(db_engine, Order) == CAPACITY
    assert await _count(db_engine, OutboxEvent) == CAPACITY
    assert await _count(db_engine, IdempotencyKey) == request_count
    amount_sum = int(
        await _scalar(db_engine, select(func.coalesce(func.sum(Order.amount_minor), 0)))
    )
    assert amount_sum == CAPACITY * PRICE_MINOR

    balances = await _account_balances(db_engine)
    assert len(balances) == request_count
    assert balances.count(initial_balance - PRICE_MINOR) == CAPACITY
    assert balances.count(initial_balance) == request_count - CAPACITY
    assert sum(balances) == request_count * initial_balance - CAPACITY * PRICE_MINOR
    assert await _idempotency_status_counts(db_engine) == {
        201: CAPACITY,
        409: request_count - CAPACITY,
    }


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_one_user_with_balance_for_three_units_reserves_exactly_three(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    request_count = 100
    units_affordable = 3
    user_id = _user_id(1)
    await _insert_event(db_engine)
    await _insert_accounts(
        db_engine,
        [user_id],
        balance_minor=units_affordable * PRICE_MINOR,
    )
    settings = _concurrency_settings(test_app_settings, strategy)
    requests = [(f"single-user-key-{index}", user_id) for index in range(request_count)]

    async with _open_concurrent_client(settings) as client:
        responses = await _send_concurrent_reservations(
            client,
            event_id=EVENT_ID,
            requests=requests,
        )

    statuses = [response.status_code for response in responses]
    assert statuses.count(201) == units_affordable
    assert statuses.count(402) == request_count - units_affordable
    assert set(statuses) == {201, 402}

    assert await _event_available(db_engine) == CAPACITY - units_affordable
    assert await _count(db_engine, Order) == units_affordable
    assert await _count(db_engine, OutboxEvent) == units_affordable
    assert await _count(db_engine, IdempotencyKey) == request_count
    amount_sum = int(
        await _scalar(db_engine, select(func.coalesce(func.sum(Order.amount_minor), 0)))
    )
    assert amount_sum == units_affordable * PRICE_MINOR
    assert await _account_balances(db_engine) == [0]
    assert await _idempotency_status_counts(db_engine) == {
        201: units_affordable,
        402: request_count - units_affordable,
    }


@pytest.mark.parametrize("strategy", ALL_STRATEGIES)
async def test_50_concurrent_same_key_return_single_order_and_replays(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    strategy: BookingStrategyName,
) -> None:
    request_count = 50
    initial_balance = 100_000
    user_id = _user_id(1)
    await _insert_event(db_engine)
    await _insert_accounts(db_engine, [user_id], balance_minor=initial_balance)
    settings = _concurrency_settings(test_app_settings, strategy)
    requests = [("same-key", user_id) for _ in range(request_count)]

    async with _open_concurrent_client(settings) as client:
        responses = await _send_concurrent_reservations(
            client,
            event_id=EVENT_ID,
            requests=requests,
        )

    assert all(response.status_code == 201 for response in responses)
    first_body = responses[0].json()
    assert all(response.json() == first_body for response in responses)
    replay_count = sum(
        1
        for response in responses
        if response.headers.get("Idempotent-Replayed") == "true"
    )
    assert replay_count == request_count - 1
    assert sum(
        1
        for response in responses
        if "Idempotent-Replayed" not in response.headers
    ) == 1

    assert await _event_available(db_engine) == CAPACITY - 1
    assert await _count(db_engine, Order) == 1
    assert await _count(db_engine, OutboxEvent) == 1
    assert await _count(db_engine, IdempotencyKey) == 1
    assert await _idempotency_status_counts(db_engine) == {201: 1}
    assert await _account_balances(db_engine) == [initial_balance - PRICE_MINOR]
    order_id = first_body["order_id"]
    assert await _scalar(
        db_engine,
        select(Order.id).where(Order.id == UUID(order_id)),
    ) == UUID(order_id)
