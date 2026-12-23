from __future__ import annotations

import asyncio
import json
import logging
import signal
from uuid import UUID

from aio_pika import connect_robust
from aio_pika.abc import (
    AbstractConnection,
    AbstractIncomingMessage,
    AbstractRobustChannel,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_database_engine, create_session_factory
from app.logging import configure_logging
from app.services.notifications import NotificationService
from app.workers.backoff import ExponentialBackoff
from app.workers.topology import (
    DEFAULT_TOPOLOGY,
    TopologyNames,
    declare_topology,
)

logger = logging.getLogger(__name__)


class NotificationsConsumer:
    """Handles order event messages with manual ack and message_id deduplication."""

    def __init__(
        self,
        *,
        notification_service: NotificationService,
    ) -> None:
        self._notification_service = notification_service

    async def handle_message(self, message: AbstractIncomingMessage) -> None:
        try:
            if message.message_id is None:
                raise ValueError("Message message_id is required")
            try:
                message_id = UUID(message.message_id)
            except ValueError as exc:
                raise ValueError("Message message_id must be a valid UUID") from exc
            if message.type is None:
                raise ValueError("Message type is required")
            payload = json.loads(message.body)
            await self._notification_service.process_order_event(
                message_id=message_id,
                event_type=message.type,
                payload=payload,
            )
        except Exception:
            logger.exception("consumer_message_failed")
            await message.reject(requeue=True)
            return
        await message.ack()


class ConsumerWorker:
    """Long-running consumer process with reconnect and exponential backoff."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        topology_names: TopologyNames = DEFAULT_TOPOLOGY,
        backoff: ExponentialBackoff | None = None,
        prefetch_count: int | None = None,
        connect_timeout: float = 5.0,
    ) -> None:
        self._settings = settings
        self._notification_service = NotificationService(session_factory=session_factory)
        self._consumer = NotificationsConsumer(
            notification_service=self._notification_service
        )
        self._topology_names = topology_names
        self._backoff = (
            backoff
            if backoff is not None
            else ExponentialBackoff(
                initial_seconds=settings.worker_reconnect_initial_seconds,
                max_seconds=settings.worker_reconnect_max_seconds,
            )
        )
        self._prefetch_count = (
            prefetch_count
            if prefetch_count is not None
            else settings.consumer_prefetch_count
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
                    channel = await connection.channel()
                    handles = await declare_topology(channel, self._topology_names)
                    await channel.set_qos(prefetch_count=self._prefetch_count)
                    reconnect_attempt = 0
                    consumer_tag = await handles.queue.consume(
                        self._consumer.handle_message,
                        no_ack=False,
                    )
                    try:
                        await stop.wait()
                    finally:
                        try:
                            await handles.queue.cancel(consumer_tag)
                        except Exception:
                            logger.debug("consumer_cancel_failed", exc_info=True)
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
                    "consumer_connection_failed",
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


async def _run_consumer() -> None:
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
    worker = ConsumerWorker(settings=settings, session_factory=session_factory)
    try:
        await worker.run(stop_event)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_run_consumer())
