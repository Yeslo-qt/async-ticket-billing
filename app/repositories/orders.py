from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Order


@dataclass(frozen=True)
class OrderRecord:
    order_id: UUID
    user_id: UUID
    event_id: UUID
    idempotency_key_id: UUID
    amount_minor: int
    created_at: datetime


class OrderRepository:
    """SQL access to ticket orders."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self,
        *,
        order_id: UUID,
        user_id: UUID,
        event_id: UUID,
        idempotency_key_id: UUID,
        amount_minor: int,
    ) -> None:
        await self._session.execute(
            insert(Order).values(
                id=order_id,
                user_id=user_id,
                event_id=event_id,
                idempotency_key_id=idempotency_key_id,
                amount_minor=amount_minor,
            )
        )

    async def get(self, order_id: UUID) -> OrderRecord | None:
        statement = select(
            Order.id,
            Order.user_id,
            Order.event_id,
            Order.idempotency_key_id,
            Order.amount_minor,
            Order.created_at,
        ).where(Order.id == order_id)
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return OrderRecord(
            order_id=row.id,
            user_id=row.user_id,
            event_id=row.event_id,
            idempotency_key_id=row.idempotency_key_id,
            amount_minor=row.amount_minor,
            created_at=row.created_at,
        )
