from __future__ import annotations

from uuid import UUID

from app.errors import EventNotFoundError
from app.repositories.uow import UnitOfWork
from app.services.strategies.base import ReservationResult, ReservationStatus


class PessimisticInventoryStrategy:
    """Locks the account row first, then the hot event row, before mutating."""

    name = "pessimistic"

    async def reserve(
        self,
        uow: UnitOfWork,
        *,
        user_id: UUID,
        event_id: UUID,
    ) -> ReservationResult:
        account = await uow.accounts.get_state(user_id, for_update=True)
        if account is None:
            return ReservationResult(status=ReservationStatus.INSUFFICIENT_FUNDS)

        event = await uow.events.get_state(event_id, for_update=True)
        if event is None:
            raise EventNotFoundError
        if event.available <= 0:
            return ReservationResult(status=ReservationStatus.CAPACITY_EXHAUSTED)
        if account.balance_minor < event.price_minor:
            return ReservationResult(status=ReservationStatus.INSUFFICIENT_FUNDS)

        await uow.accounts.debit(user_id, event.price_minor)
        await uow.events.decrement(event_id)
        return ReservationResult(
            status=ReservationStatus.RESERVED,
            amount_minor=event.price_minor,
        )
