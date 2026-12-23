from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.uow import UnitOfWork

ORDER_CREATED_EVENT_TYPE = "order.created"


class NotificationService:
    """Applies the local consumer effect exactly once per message_id."""

    def __init__(self, *, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def process_order_event(
        self,
        *,
        message_id: UUID,
        event_type: str,
        payload: Any,
    ) -> bool:
        if event_type != ORDER_CREATED_EVENT_TYPE:
            raise ValueError(f"Unsupported event type: {event_type!r}")
        if not isinstance(payload, dict):
            raise ValueError("Event payload must be a JSON object")
        raw_order_id = payload.get("order_id")
        if not isinstance(raw_order_id, str):
            raise ValueError("Event payload must contain a string order_id")
        try:
            order_id = UUID(raw_order_id)
        except ValueError as exc:
            raise ValueError("Event payload order_id must be a valid UUID") from exc

        async with self._session_factory() as session:
            async with session.begin():
                uow = UnitOfWork(session)
                inserted = await uow.processed_messages.insert_or_nothing(
                    message_id=message_id
                )
                if not inserted:
                    return False
                await uow.order_notifications.add(
                    notification_id=uuid4(),
                    order_id=order_id,
                    message_id=message_id,
                )
                return True
