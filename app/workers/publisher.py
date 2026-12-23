from __future__ import annotations

import asyncio
import json
import logging
import signal
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from aio_pika import DeliveryMode, Message, connect_robust
from aio_pika.abc import AbstractConnection, AbstractExchange, AbstractRobustChannel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_database_engine, create_session_factory
from app.logging import configure_logging
from app.repositories.outbox import OutboxRecord
from app.repositories.uow import UnitOfWork
from app.workers.backoff import ExponentialBackoff
from app.workers.topology import (
    DEFAULT_TOPOLOGY,
    TopologyNames,
    declare_topology,
)

logger = logging.getLogger(__name__)


def build_outbox_message(record: OutboxRecord) -> Message:
    body = json.dumps(
        record.payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return Message(
        body=body,
        content_type="application/json",
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=str(record.outbox_id),
        type=record.event_type,
        timestamp=datetime.now(timezone.utc),
    )


class OutboxPublisher:
    """Publishes pending outbox rows in locked batches with publisher confirms."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        exchange: AbstractExchange,
        topology_names: TopologyNames = DEFAULT_TOPOLOGY,
        batch_size: int = 100,
        backoff: ExponentialBackoff | None = None,
        publish_timeout: float = 10.0,
    ) -> None:
        self._session_factory = session_factory
        self._exchange = exchange
        self._topology_names = topology_names
        self._batch_size = batch_size
        self._backoff = backoff if backoff is not None else ExponentialBackoff()
        self._publish_timeout = publish_timeout

    async def publish_batch(self) -> int:
        published_count = 0
        connection_lost = False
        async with self._session_factory() as session:
            async with session.begin():
                uow = UnitOfWork(session)
                records = await uow.outbox.claim_pending_batch(limit=self._batch_size)
                for record in records:
                    message = build_outbox_message(record)
                    try:
                        await self._exchange.publish(
                            message,
                            record.event_type,
                            mandatory=True,
                            timeout=self._publish_timeout,
                        )
                    except Exception as exc:
                        attempts = record.attempts + 1
                        delay_seconds = self._backoff.delay_for_attempt(attempts)
                        next_attempt_at = datetime.now(timezone.utc) + timedelta(
                            seconds=delay_seconds
                        )
                        await uow.outbox.mark_failed(
                            record.outbox_id,
                            attempts=attempts,
                            next_attempt_at=next_attempt_at,
                        )
                        logger.warning(
                            "outbox_publish_failed",
                            extra={
                                "outbox_id": str(record.outbox_id),
                                "attempts": attempts,
                                "next_attempt_at": next_attempt_at.isoformat(),
                                "error": str(exc),
                            },
                        )
                        if self._exchange.channel.is_closed:
                            connection_lost = True
                            break
                        continue
                    await self._mark_published(uow, record.outbox_id)
                    published_count += 1
        if connection_lost:
            raise ConnectionError("RabbitMQ channel closed during publish")
        return published_count

    async def _mark_published(self, uow: UnitOfWork, outbox_id: UUID) -> None:
        await uow.outbox.mark_published(outbox_id)


class PublisherWorker:
    """Long-running publisher process with reconnect and exponential backoff."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        topology_names: TopologyNames = DEFAULT_TOPOLOGY,
        backoff: ExponentialBackoff | None = None,
        poll_interval_seconds: float | None = None,
        batch_size: int | None = None,
        publish_timeout: float | None = None,
        connect_timeout: float = 5.0,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory
        self._topology_names = topology_names
        self._backoff = (
            backoff
            if backoff is not None
            else ExponentialBackoff(
                initial_seconds=settings.worker_reconnect_initial_seconds,
                max_seconds=settings.worker_reconnect_max_seconds,
            )
        )
        self._poll_interval_seconds = (
            poll_interval_seconds
            if poll_interval_seconds is not None
            else settings.worker_poll_interval_seconds
        )
        self._batch_size = (
            batch_size if batch_size is not None else settings.outbox_batch_size
        )
        self._publish_timeout = (
            publish_timeout
            if publish_timeout is not None
            else settings.rabbitmq_publish_timeout_seconds
        )
        self._connect_timeout = connect_timeout

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        stop = stop_event if stop_event is not None else asyncio.Event()
        reconnect_attempt = 0
        while not stop.is_set():
            connection: AbstractConnection | None = None
            channel: AbstractRobustChannel | None = None
            try:
                try:
                    connection = await connect_robust(
                        self._settings.rabbitmq_dsn,
                        timeout=self._connect_timeout,
                    )
                    channel = await connection.channel(
                        publisher_confirms=True,
                        on_return_raises=True,
                    )
                    handles = await declare_topology(channel, self._topology_names)
                    reconnect_attempt = 0
                    publisher = OutboxPublisher(
                        session_factory=self._session_factory,
                        exchange=handles.exchange,
                        topology_names=self._topology_names,
                        batch_size=self._batch_size,
                        backoff=self._backoff,
                        publish_timeout=self._publish_timeout,
                    )
                    while not stop.is_set():
                        published_count = await publisher.publish_batch()
                        if published_count == 0:
                            await self._sleep_or_stop(stop, self._poll_interval_seconds)
                finally:
                    if channel is not None and not channel.is_closed:
                        await channel.close()
                    if connection is not None and not connection.is_closed:
                        await connection.close()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                reconnect_attempt += 1
                delay_seconds = self._backoff.delay_for_attempt(reconnect_attempt)
                logger.warning(
                    "publisher_connection_failed",
                    extra={"attempt": reconnect_attempt, "error": str(exc)},
                )
                await self._sleep_or_stop(stop, delay_seconds)

    async def _sleep_or_stop(self, stop: asyncio.Event, delay_seconds: float) -> None:
        if stop.is_set():
            return
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay_seconds)
        except asyncio.TimeoutError:
            return


async def _run_publisher() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_database_engine(settings)
    session_factory = create_session_factory(engine)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_number, stop_event.set)
        except NotImplementedError:
            continue
    worker = PublisherWorker(settings=settings, session_factory=session_factory)
    try:
        await worker.run(stop_event)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_run_publisher())
