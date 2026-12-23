from __future__ import annotations

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.errors import OrderNotFoundError
from app.repositories.orders import OrderRecord
from app.repositories.uow import UnitOfWork


class OrderService:
    """Reads persisted ticket orders."""

    def __init__(self, *, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_order(self, order_id: UUID) -> OrderRecord:
        async with self._session_factory() as session:
            async with session.begin():
                uow = UnitOfWork(session)
                order = await uow.orders.get(order_id)
                if order is None:
                    raise OrderNotFoundError
                return order
