from __future__ import annotations

import asyncio
import json
import logging
import subprocess
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
from aio_pika import DeliveryMode, Message, connect_robust
from aio_pika.abc import AbstractIncomingMessage, AbstractQueue
from pydantic import SecretStr
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import BookingStrategyName, Settings
from app.db import create_database_engine, create_session_factory
from app.main import create_app
from app.models import (
    Account,
    Event,
    Order,
    OrderNotification,
    OutboxEvent,
    ProcessedMessage,
)
from app.repositories.uow import UnitOfWork
from app.services.notifications import NotificationService
from app.workers.backoff import ExponentialBackoff
from app.workers.consumer import ConsumerWorker, NotificationsConsumer
from app.workers.publisher import OutboxPublisher, PublisherWorker
from app.workers.topology import TopologyNames, declare_topology

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EVENT_ID = UUID("11111111-1111-4111-8111-111111111111")
USER_ID = UUID("00000000-0000-4000-8000-000000000001")
PRICE_MINOR = 5000
CAPACITY = 10
INITIAL_BALANCE_MINOR = 100000
POISON_REDELIVERY_LIMIT = 5
# RabbitMQ quorum queue x-delivery-limit allows the initial delivery plus
# the configured number of redeliveries, then dead-letters the next rejection.
POISON_FAILED_DELIVERIES = 1 + POISON_REDELIVERY_LIMIT
logger = logging.getLogger(__name__)


class TrackingNotificationService(NotificationService):
    """Real notification service that records consumer invocations for assertions."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        super().__init__(session_factory=session_factory)
        self.results: list[tuple[UUID, bool]] = []
        self.failures: list[UUID] = []

    async def process_order_event(
        self,
        *,
        message_id: UUID,
        event_type: str,
        payload: Any,
    ) -> bool:
        try:
            result = await super().process_order_event(
                message_id=message_id,
                event_type=event_type,
                payload=payload,
            )
        except Exception:
            self.failures.append(message_id)
            raise
        self.results.append((message_id, result))
        return result


class CrashAfterConfirmPublisher(OutboxPublisher):
    """Fails after broker confirm but before marking the outbox row published."""

    async def _mark_published(self, uow: UnitOfWork, outbox_id: UUID) -> None:
        raise RuntimeError("simulated crash after publisher confirm and before commit")


@asynccontextmanager
async def _open_client(settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            yield client


def _run_compose_sync(*arguments: str) -> None:
    result = subprocess.run(
        ["docker", "compose", *arguments],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"docker compose {' '.join(arguments)} failed: "
            f"{result.stdout}\n{result.stderr}"
        )


async def _compose(*arguments: str) -> None:
    await asyncio.to_thread(_run_compose_sync, *arguments)


async def _rabbitmq_accepts_connections(url: str, timeout: float = 0.5) -> bool:
    try:
        connection = await connect_robust(url, timeout=timeout)
    except Exception:
        return False
    await connection.close()
    return True


async def _wait_for_rabbitmq_ready(url: str, timeout: float = 60.0) -> None:
    await _wait_until(
        lambda: _rabbitmq_accepts_connections(url, timeout=1.0),
        timeout=timeout,
        interval=0.25,
        description="RabbitMQ to accept connections",
    )


async def _wait_until(
    predicate: Callable[[], Awaitable[bool]],
    *,
    timeout: float = 20.0,
    interval: float = 0.05,
    description: str = "condition",
) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            if await predicate():
                return
        except Exception as exc:
            last_error = exc
        await asyncio.sleep(interval)
    if last_error is not None:
        raise AssertionError(
            f"Timed out waiting for {description}: {last_error!r}"
        ) from last_error
    raise AssertionError(f"Timed out waiting for {description}")


async def _stop_worker(
    task: asyncio.Task[None] | None,
    stop_event: asyncio.Event,
) -> None:
    stop_event.set()
    if task is None:
        return
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except asyncio.TimeoutError:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception) as exc:
            logger.debug("test_worker_cancelled", extra={"error": repr(exc)})
    except Exception:
        logger.exception("test_worker_failed")


def _worker_settings(settings: Settings, rabbitmq_url: str) -> Settings:
    return settings.model_copy(
        update={
            "booking_strategy": BookingStrategyName.ATOMIC,
            "rabbitmq_url": SecretStr(rabbitmq_url),
            "db_pool_timeout_seconds": 30.0,
            "worker_poll_interval_seconds": 0.05,
            "worker_reconnect_initial_seconds": 0.1,
            "worker_reconnect_max_seconds": 0.4,
            "rabbitmq_publish_timeout_seconds": 2.0,
            "consumer_prefetch_count": 4,
            "outbox_batch_size": 100,
        }
    )


@pytest_asyncio.fixture
async def topology(test_rabbitmq_url: str) -> AsyncIterator[TopologyNames]:
    names = TopologyNames.with_prefix(f"billing_test_{uuid4().hex}")
    yield names
    connection = None
    try:
        connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
        channel = await connection.channel()
        for queue_name in (names.queue, names.dead_letter_queue):
            try:
                await channel.queue_delete(
                    queue_name,
                    if_unused=False,
                    if_empty=False,
                )
            except Exception:
                logger.debug("test_queue_cleanup_failed", exc_info=True)
        for exchange_name in (names.exchange, names.dead_letter_exchange):
            try:
                await channel.exchange_delete(exchange_name, if_unused=False)
            except Exception:
                logger.debug("test_exchange_cleanup_failed", exc_info=True)
    except Exception:
        logger.debug("test_rabbitmq_cleanup_failed", exc_info=True)
    finally:
        if connection is not None and not connection.is_closed:
            await connection.close()


@pytest_asyncio.fixture
async def worker_engine(
    test_app_settings: Settings,
    test_rabbitmq_url: str,
) -> AsyncIterator[AsyncEngine]:
    engine = create_database_engine(
        _worker_settings(test_app_settings, test_rabbitmq_url)
    )
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def worker_session_factory(
    worker_engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    return create_session_factory(worker_engine)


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
                title="Outbox event",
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


async def _create_reservation(
    db_engine: AsyncEngine,
    settings: Settings,
) -> tuple[UUID, OutboxEvent]:
    await _insert_event(db_engine)
    await _insert_account(db_engine)
    async with _open_client(settings) as client:
        response = await client.post(
            f"/api/v1/events/{EVENT_ID}/reserve",
            headers={
                "Idempotency-Key": "rabbitmq-test-key",
                "X-User-Id": str(USER_ID),
            },
        )
    assert response.status_code == 201
    order_id = UUID(response.json()["order_id"])
    async with db_engine.connect() as connection:
        outbox_id = (
            await connection.execute(select(OutboxEvent.id))
        ).scalar_one()
    outbox_row = await _outbox_row(db_engine, outbox_id)
    return order_id, outbox_row


async def _count(engine: AsyncEngine, model: type[Any]) -> int:
    async with engine.connect() as connection:
        return int(
            (
                await connection.execute(select(func.count()).select_from(model))
            ).scalar_one()
        )


async def _outbox_row(engine: AsyncEngine, outbox_id: UUID) -> Any:
    async with engine.connect() as connection:
        return (
            await connection.execute(
                select(
                    OutboxEvent.id,
                    OutboxEvent.type,
                    OutboxEvent.payload,
                    OutboxEvent.published_at,
                    OutboxEvent.attempts,
                    OutboxEvent.next_attempt_at,
                    OutboxEvent.created_at,
                ).where(OutboxEvent.id == outbox_id)
            )
        ).one()


async def _get_dead_letter(
    queue: AbstractQueue,
    *,
    timeout: float = 20.0,
) -> AbstractIncomingMessage:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = await queue.get(no_ack=False, fail=False, timeout=1.0)
        if message is not None:
            return message
        await asyncio.sleep(0.1)
    raise AssertionError("Timed out waiting for a dead-lettered message")


async def test_topology_declares_durable_quorum_queues_and_dead_lettering(
    topology: TopologyNames,
    test_rabbitmq_url: str,
) -> None:
    first_connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    second_connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    try:
        first_channel = await first_connection.channel()
        handles = await declare_topology(first_channel, topology)
        assert getattr(handles.exchange, "durable") is True
        assert getattr(handles.dead_letter_exchange, "durable") is True
        assert getattr(handles.queue, "durable") is True
        assert getattr(handles.queue, "arguments") == {
            "x-queue-type": "quorum",
            "x-delivery-limit": POISON_REDELIVERY_LIMIT,
            "x-dead-letter-exchange": topology.dead_letter_exchange,
            "x-dead-letter-routing-key": topology.dead_letter_routing_key,
        }
        assert getattr(handles.dead_letter_queue, "durable") is True
        assert getattr(handles.dead_letter_queue, "arguments") == {
            "x-queue-type": "quorum",
        }

        second_channel = await second_connection.channel()
        second_handles = await declare_topology(second_channel, topology)
        assert getattr(second_handles.queue, "arguments") == getattr(
            handles.queue,
            "arguments",
        )
    finally:
        await first_connection.close()
        await second_connection.close()


async def test_exponential_backoff_grows_and_caps() -> None:
    backoff = ExponentialBackoff(
        initial_seconds=1.0,
        multiplier=2.0,
        max_seconds=10.0,
    )
    assert [backoff.delay_for_attempt(attempt) for attempt in range(1, 7)] == [
        1.0,
        2.0,
        4.0,
        8.0,
        10.0,
        10.0,
    ]
    with pytest.raises(ValueError):
        backoff.delay_for_attempt(0)


async def test_publisher_marks_published_only_after_confirmed_routable_publish(
    db_engine: AsyncEngine,
    topology: TopologyNames,
    test_rabbitmq_url: str,
    worker_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    outbox_id = uuid4()
    unroutable_type = "order.unroutable"
    async with worker_session_factory() as session:
        async with session.begin():
            uow = UnitOfWork(session)
            await uow.outbox.add(
                outbox_id=outbox_id,
                event_type=unroutable_type,
                payload={"order_id": str(uuid4())},
            )

    connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    try:
        channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True,
        )
        handles = await declare_topology(channel, topology)
        publisher = OutboxPublisher(
            session_factory=worker_session_factory,
            exchange=handles.exchange,
            topology_names=topology,
            batch_size=10,
            backoff=ExponentialBackoff(initial_seconds=5.0, max_seconds=30.0),
            publish_timeout=2.0,
        )

        published_count = await publisher.publish_batch()
        assert published_count == 0
        failed_row = await _outbox_row(db_engine, outbox_id)
        assert failed_row.published_at is None
        assert failed_row.attempts == 1
        assert failed_row.next_attempt_at > failed_row.created_at
        assert failed_row.next_attempt_at > datetime.now(
            timezone.utc
        ) + timedelta(seconds=2.0)

        await handles.queue.bind(handles.exchange, routing_key=unroutable_type)
        async with db_engine.begin() as db_connection:
            await db_connection.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == outbox_id)
                .values(next_attempt_at=func.now())
            )

        published_count = await publisher.publish_batch()
        assert published_count == 1
        published_row = await _outbox_row(db_engine, outbox_id)
        assert published_row.published_at is not None
        assert published_row.attempts == 1
        declaration = await handles.queue.declare()
        assert declaration.message_count == 1
    finally:
        await connection.close()


async def test_reservation_succeeds_with_rabbitmq_stopped_and_delivers_after_start(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    test_rabbitmq_url: str,
    topology: TopologyNames,
    worker_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _worker_settings(test_app_settings, test_rabbitmq_url)
    publisher_stop = asyncio.Event()
    consumer_stop = asyncio.Event()
    publisher_task: asyncio.Task[None] | None = None
    consumer_task: asyncio.Task[None] | None = None

    await _compose("stop", "rabbitmq")
    try:
        await _wait_until(
            lambda: _rabbitmq_stopped(test_rabbitmq_url),
            timeout=20.0,
            interval=0.25,
            description="RabbitMQ to stop",
        )

        order_id, outbox_row = await _create_reservation(db_engine, settings)
        assert outbox_row.published_at is None
        assert await _count(db_engine, Order) == 1
        assert await _count(db_engine, OutboxEvent) == 1

        async with _open_client(settings) as client:
            health_response = await client.get("/health")
        assert health_response.status_code == 200
        assert health_response.json() == {"status": "ok", "database": "ok"}

        publisher_worker = PublisherWorker(
            settings=settings,
            session_factory=worker_session_factory,
            topology_names=topology,
            backoff=ExponentialBackoff(initial_seconds=0.05, max_seconds=0.2),
            poll_interval_seconds=0.05,
            connect_timeout=0.3,
        )
        publisher_task = asyncio.create_task(publisher_worker.run(publisher_stop))
        await asyncio.sleep(0.5)
        still_pending = await _outbox_row(db_engine, outbox_row.id)
        assert still_pending.published_at is None
        assert still_pending.attempts == 0

        await _compose("start", "rabbitmq")
        await _wait_for_rabbitmq_ready(test_rabbitmq_url)

        consumer_worker = ConsumerWorker(
            settings=settings,
            session_factory=worker_session_factory,
            topology_names=topology,
            backoff=ExponentialBackoff(initial_seconds=0.05, max_seconds=0.2),
            prefetch_count=2,
            connect_timeout=1.0,
        )
        consumer_task = asyncio.create_task(consumer_worker.run(consumer_stop))

        async def delivered() -> bool:
            published_row = await _outbox_row(db_engine, outbox_row.id)
            return (
                published_row.published_at is not None
                and await _count(db_engine, ProcessedMessage) == 1
                and await _count(db_engine, OrderNotification) == 1
            )

        await _wait_until(
            delivered,
            timeout=30.0,
            description="outbox event delivery after RabbitMQ start",
        )

        async with db_engine.connect() as connection:
            notification = (
                await connection.execute(
                    select(
                        OrderNotification.order_id,
                        OrderNotification.message_id,
                    )
                )
            ).one()
        assert notification.order_id == order_id
        assert notification.message_id == outbox_row.id
        assert await _count(db_engine, Order) == 1
        assert await _count(db_engine, OutboxEvent) == 1
        assert await _count(db_engine, ProcessedMessage) == 1
    finally:
        await _stop_worker(consumer_task, consumer_stop)
        await _stop_worker(publisher_task, publisher_stop)
        await _compose("start", "rabbitmq")
        await _wait_for_rabbitmq_ready(test_rabbitmq_url)


async def _rabbitmq_stopped(url: str) -> bool:
    return not await _rabbitmq_accepts_connections(url, timeout=0.3)


async def test_publisher_crash_after_confirm_redelivers_and_consumer_deduplicates(
    db_engine: AsyncEngine,
    test_app_settings: Settings,
    test_rabbitmq_url: str,
    topology: TopologyNames,
    worker_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = _worker_settings(test_app_settings, test_rabbitmq_url)
    order_id, outbox_row = await _create_reservation(db_engine, settings)
    tracking_service = TrackingNotificationService(
        session_factory=worker_session_factory
    )

    crash_connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    try:
        crash_channel = await crash_connection.channel(
            publisher_confirms=True,
            on_return_raises=True,
        )
        crash_handles = await declare_topology(crash_channel, topology)
        crashing_publisher = CrashAfterConfirmPublisher(
            session_factory=worker_session_factory,
            exchange=crash_handles.exchange,
            topology_names=topology,
            batch_size=10,
        )
        with pytest.raises(RuntimeError, match="simulated crash"):
            await crashing_publisher.publish_batch()
    finally:
        await crash_connection.close()

    rolled_back_row = await _outbox_row(db_engine, outbox_row.id)
    assert rolled_back_row.published_at is None
    assert rolled_back_row.attempts == 0

    consumer_connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    publisher_connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    try:
        consumer_channel = await consumer_connection.channel()
        consumer_handles = await declare_topology(consumer_channel, topology)
        consumer = NotificationsConsumer(notification_service=tracking_service)
        handled_messages: list[str | None] = []

        async def _handle(message: AbstractIncomingMessage) -> None:
            await consumer.handle_message(message)
            handled_messages.append(message.message_id)

        consumer_tag = await consumer_handles.queue.consume(
            _handle,
            no_ack=False,
        )
        try:
            await _wait_until(
                lambda: _is_true(len(handled_messages) >= 1),
                timeout=15.0,
                description="first confirmed message delivery",
            )
            assert tracking_service.results == [(outbox_row.id, True)]
            assert tracking_service.failures == []
            assert await _count(db_engine, ProcessedMessage) == 1
            assert await _count(db_engine, OrderNotification) == 1

            publisher_channel = await publisher_connection.channel(
                publisher_confirms=True,
                on_return_raises=True,
            )
            publisher_handles = await declare_topology(publisher_channel, topology)
            publisher = OutboxPublisher(
                session_factory=worker_session_factory,
                exchange=publisher_handles.exchange,
                topology_names=topology,
                batch_size=10,
            )
            assert await publisher.publish_batch() == 1
            republished_row = await _outbox_row(db_engine, outbox_row.id)
            assert republished_row.published_at is not None

            await _wait_until(
                lambda: _is_true(len(handled_messages) >= 2),
                timeout=15.0,
                description="duplicate message consumption",
            )
            assert len(handled_messages) == 2
            assert set(handled_messages) == {str(outbox_row.id)}
            assert tracking_service.results == [
                (outbox_row.id, True),
                (outbox_row.id, False),
            ]
            assert tracking_service.failures == []
            assert await _count(db_engine, ProcessedMessage) == 1
            assert await _count(db_engine, OrderNotification) == 1
            assert await _count(db_engine, Order) == 1
            async with db_engine.connect() as connection:
                notification = (
                    await connection.execute(
                        select(
                            OrderNotification.order_id,
                            OrderNotification.message_id,
                        )
                    )
                ).one()
            assert notification.order_id == order_id
            assert notification.message_id == outbox_row.id
        finally:
            await consumer_handles.queue.cancel(consumer_tag)
    finally:
        await publisher_connection.close()
        await consumer_connection.close()


async def _is_true(value: bool) -> bool:
    return value


async def test_poison_message_reaches_dlq_when_delivery_limit_is_exhausted(
    db_engine: AsyncEngine,
    test_rabbitmq_url: str,
    topology: TopologyNames,
    worker_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tracking_service = TrackingNotificationService(
        session_factory=worker_session_factory
    )
    poison_message_id = uuid4()
    poison_payload = {
        "order_id": str(uuid4()),
        "user_id": str(uuid4()),
        "amount_minor": PRICE_MINOR,
    }
    poison_body = json.dumps(poison_payload, sort_keys=True).encode("utf-8")

    connection = await connect_robust(test_rabbitmq_url, timeout=5.0)
    try:
        channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True,
        )
        handles = await declare_topology(channel, topology)
        await handles.exchange.publish(
            Message(
                body=poison_body,
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                message_id=str(poison_message_id),
                type="order.created",
            ),
            topology.routing_key,
            mandatory=True,
        )

        consumer = NotificationsConsumer(notification_service=tracking_service)
        handled_messages: list[str | None] = []

        async def _handle(message: AbstractIncomingMessage) -> None:
            await consumer.handle_message(message)
            handled_messages.append(message.message_id)

        consumer_tag = await handles.queue.consume(_handle, no_ack=False)
        try:
            dead_letter = await _get_dead_letter(
                handles.dead_letter_queue,
                timeout=20.0,
            )
            await dead_letter.ack()
        finally:
            await handles.queue.cancel(consumer_tag)

        assert dead_letter.message_id == str(poison_message_id)
        assert dead_letter.type == "order.created"
        assert json.loads(dead_letter.body) == poison_payload
        assert len(handled_messages) == POISON_FAILED_DELIVERIES
        assert tracking_service.failures == [poison_message_id] * (
            POISON_FAILED_DELIVERIES
        )
        assert tracking_service.results == []
        assert await _count(db_engine, ProcessedMessage) == 0
        assert await _count(db_engine, OrderNotification) == 0
        assert await _count(db_engine, Order) == 0
        headers = dead_letter.headers or {}
        deaths = headers["x-death"]
        assert len(deaths) == 1
        assert deaths[0]["reason"] == "delivery_limit"
        assert deaths[0]["queue"] == topology.queue
    finally:
        await connection.close()
