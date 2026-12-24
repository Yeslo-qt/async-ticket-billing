from __future__ import annotations

from uuid import UUID

from app.errors import EventNotFoundError, OptimisticConflictError
from app.repositories.uow import UnitOfWork
from app.services.strategies.base import ReservationResult, ReservationStatus


class OptimisticInventoryStrategy:
    """Reads versioned state and conditionally updates rows, signalling full-transaction retry on races."""

    name = "optimistic"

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

        account = await uow.accounts.get_state(user_id)
        if account is None or account.balance_minor < event.price_minor:
            return ReservationResult(status=ReservationStatus.INSUFFICIENT_FUNDS)

        debited = await uow.accounts.debit_optimistic(
            user_id,
            expected_version=account.version,
            amount_minor=event.price_minor,
        )
        if not debited:
            raise OptimisticConflictError

        decremented = await uow.events.decrement_optimistic(
            event_id,
            expected_version=event.version,
        )
        if not decremented:
            raise OptimisticConflictError

        return ReservationResult(
            status=ReservationStatus.RESERVED,
            amount_minor=event.price_minor,
        )
