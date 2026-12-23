from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories.accounts import AccountRepository
from app.repositories.events import EventRepository
from app.repositories.idempotency import IdempotencyRepository
from app.repositories.order_notifications import OrderNotificationRepository
from app.repositories.orders import OrderRepository
from app.repositories.outbox import OutboxRepository
from app.repositories.processed_messages import ProcessedMessageRepository


class UnitOfWork:
    """Groups repositories bound to a single database session and transaction."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.accounts = AccountRepository(session)
        self.events = EventRepository(session)
        self.idempotency = IdempotencyRepository(session)
        self.orders = OrderRepository(session)
        self.outbox = OutboxRepository(session)
        self.processed_messages = ProcessedMessageRepository(session)
        self.order_notifications = OrderNotificationRepository(session)
