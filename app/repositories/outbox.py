from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxEvent


class OutboxRepository:
    """SQL access to transactional outbox events."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self,
        *,
        outbox_id: UUID,
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        await self._session.execute(
            insert(OutboxEvent).values(
                id=outbox_id,
                type=event_type,
                payload=payload,
            )
        )
