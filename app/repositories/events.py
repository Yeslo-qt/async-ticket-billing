from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Event


@dataclass(frozen=True)
class EventState:
    event_id: UUID
    price_minor: int
    available: int
    version: int


class EventRepository:
    """SQL access to ticket events and inventory decrements."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_state(self, event_id: UUID, *, for_update: bool = False) -> EventState | None:
        statement = select(
            Event.event_id,
            Event.price_minor,
            Event.available,
            Event.version,
        ).where(Event.event_id == event_id)
        if for_update:
            statement = statement.with_for_update()
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return EventState(
            event_id=row.event_id,
            price_minor=row.price_minor,
            available=row.available,
            version=row.version,
        )

    async def decrement(self, event_id: UUID) -> None:
        await self._session.execute(
            update(Event)
            .where(Event.event_id == event_id)
            .values(
                available=Event.available - 1,
                version=Event.version + 1,
            )
        )

    async def decrement_conditional(self, event_id: UUID) -> bool:
        statement = (
            update(Event)
            .where(
                Event.event_id == event_id,
                Event.available > 0,
            )
            .values(
                available=Event.available - 1,
                version=Event.version + 1,
            )
            .returning(Event.available)
        )
        return (await self._session.execute(statement)).scalar_one_or_none() is not None

    async def decrement_optimistic(self, event_id: UUID, expected_version: int) -> bool:
        statement = (
            update(Event)
            .where(
                Event.event_id == event_id,
                Event.version == expected_version,
                Event.available > 0,
            )
            .values(
                available=Event.available - 1,
                version=Event.version + 1,
            )
            .returning(Event.available)
        )
        return (await self._session.execute(statement)).scalar_one_or_none() is not None
