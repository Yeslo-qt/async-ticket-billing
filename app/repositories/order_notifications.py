from __future__ import annotations

from uuid import UUID

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OrderNotification


class OrderNotificationRepository:
    """SQL access to local consumer-side order notification journal entries."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self,
        *,
        notification_id: UUID,
        order_id: UUID,
        message_id: UUID,
    ) -> None:
        await self._session.execute(
            insert(OrderNotification).values(
                id=notification_id,
                order_id=order_id,
                message_id=message_id,
            )
        )
