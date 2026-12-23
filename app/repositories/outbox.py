from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxEvent


@dataclass(frozen=True)
class OutboxRecord:
    outbox_id: UUID
    event_type: str
    payload: dict[str, Any]
    attempts: int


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

    async def claim_pending_batch(self, *, limit: int) -> list[OutboxRecord]:
        statement = (
            select(
                OutboxEvent.id,
                OutboxEvent.type,
                OutboxEvent.payload,
                OutboxEvent.attempts,
            )
            .where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.next_attempt_at <= func.now(),
            )
            .order_by(OutboxEvent.next_attempt_at, OutboxEvent.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        rows = (await self._session.execute(statement)).all()
        return [
            OutboxRecord(
                outbox_id=row.id,
                event_type=row.type,
                payload=row.payload,
                attempts=row.attempts,
            )
            for row in rows
        ]

    async def mark_published(self, outbox_id: UUID) -> None:
        await self._session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == outbox_id)
            .values(published_at=func.now())
        )

    async def mark_failed(
        self,
        outbox_id: UUID,
        *,
        attempts: int,
        next_attempt_at: datetime,
    ) -> None:
        await self._session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == outbox_id)
            .values(attempts=attempts, next_attempt_at=next_attempt_at)
        )
