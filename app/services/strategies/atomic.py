from __future__ import annotations

from uuid import UUID

from app.errors import EventNotFoundError
from app.repositories.uow import UnitOfWork
from app.services.strategies.base import ReservationResult, ReservationStatus


class AtomicInventoryStrategy:
    """Uses conditional UPDATE statements guarded by CHECK constraints and row conditions."""

    name = "atomic"

    async def reserve(
        self,
        uow: UnitOfWork,
        *,
        user_id: UUID,
        event_id: UUID,
    ) -> ReservationResult:
        event = await uow.events.get_state(event_id)
        if event is None:
            raise EventNotFoundError
        if event.available <= 0:
            return ReservationResult(status=ReservationStatus.CAPACITY_EXHAUSTED)

        debited = await uow.accounts.debit_conditional(user_id, event.price_minor)
        if not debited:
            return ReservationResult(status=ReservationStatus.INSUFFICIENT_FUNDS)

        decremented = await uow.events.decrement_conditional(event_id)
        if not decremented:
            return ReservationResult(status=ReservationStatus.CAPACITY_EXHAUSTED)

        return ReservationResult(
            status=ReservationStatus.RESERVED,
            amount_minor=event.price_minor,
        )
