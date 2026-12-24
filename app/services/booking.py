from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.errors import (
    BookingServiceUnavailableError,
    EventNotFoundError,
    OptimisticConflictError,
    RetriesExhaustedError,
)
from app.repositories.uow import UnitOfWork
from app.services.strategies.base import InventoryStrategy, ReservationStatus

OUTBOX_ORDER_EVENT_TYPE = "order.created"
MAX_ATTEMPTS = 15
MIN_JITTER_SECONDS = 0.001
MAX_JITTER_SECONDS = 0.05


@dataclass(frozen=True)
class BookingResult:
    status_code: int
    body: dict[str, Any]
    replayed: bool


class _RejectedReservation(Exception):
    """Internal control-flow signal to roll back the business SAVEPOINT."""

    def __init__(self, status: ReservationStatus) -> None:
        super().__init__(status.value)
        self.status = status


class BookingService:
    """Orchestrates idempotent event-capacity reservations inside short PostgreSQL transactions."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        strategy: InventoryStrategy,
        max_attempts: int = MAX_ATTEMPTS,
    ) -> None:
        self._session_factory = session_factory
        self.strategy = strategy
        self._max_attempts = max_attempts
        self._sleep: Callable[[float], Awaitable[None]] = asyncio.sleep

    async def reserve(
        self,
        *,
        user_id: UUID,
        event_id: UUID,
        idempotency_key: str,
        request_hash: str,
    ) -> BookingResult:
        for attempt in range(1, self._max_attempts + 1):
            try:
                return await self._reserve_once(
                    user_id=user_id,
                    event_id=event_id,
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                )
            except OptimisticConflictError:
                if attempt == self._max_attempts:
                    raise RetriesExhaustedError from None
                await self._sleep(random.uniform(MIN_JITTER_SECONDS, MAX_JITTER_SECONDS))
        raise RetriesExhaustedError

    async def _reserve_once(
        self,
        *,
        user_id: UUID,
        event_id: UUID,
        idempotency_key: str,
        request_hash: str,
    ) -> BookingResult:
        async with self._session_factory() as session:
            async with session.begin():
                uow = UnitOfWork(session)
                key_id = uuid4()
                inserted_key_id = await uow.idempotency.insert_or_nothing(
                    key_id=key_id,
                    user_id=user_id,
                    key=idempotency_key,
                    request_hash=request_hash,
                )
                if inserted_key_id is None:
                    return await self._resolve_existing_key(
                        uow,
                        user_id=user_id,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                    )
                return await self._process_new_key(
                    uow,
                    key_id=inserted_key_id,
                    user_id=user_id,
                    event_id=event_id,
                )

    async def _resolve_existing_key(
        self,
        uow: UnitOfWork,
        *,
        user_id: UUID,
        idempotency_key: str,
        request_hash: str,
    ) -> BookingResult:
        record = await uow.idempotency.get(user_id=user_id, key=idempotency_key)
        if record is None:
            raise BookingServiceUnavailableError("idempotency key could not be resolved")
        if record.request_hash != request_hash:
            return BookingResult(
                status_code=422,
                body={"detail": "idempotency key reused with a different request"},
                replayed=False,
            )
        if record.response_status is None or record.response_body is None:
            raise BookingServiceUnavailableError("idempotency response is not ready")
        return BookingResult(
            status_code=record.response_status,
            body=record.response_body,
            replayed=True,
        )

    async def _process_new_key(
        self,
        uow: UnitOfWork,
        *,
        key_id: UUID,
        user_id: UUID,
        event_id: UUID,
    ) -> BookingResult:
        try:
            async with uow.session.begin_nested():
                await self._ensure_event_available(uow, event_id)
                reservation = await self.strategy.reserve(
                    uow,
                    user_id=user_id,
                    event_id=event_id,
                )
                if reservation.status is not ReservationStatus.RESERVED:
                    raise _RejectedReservation(reservation.status)
                if reservation.amount_minor is None:
                    raise BookingServiceUnavailableError("reserved unit has no amount")

                order_id = uuid4()
                await uow.orders.add(
                    order_id=order_id,
                    user_id=user_id,
                    event_id=event_id,
                    idempotency_key_id=key_id,
                    amount_minor=reservation.amount_minor,
                )
                await uow.outbox.add(
                    outbox_id=uuid4(),
                    event_type=OUTBOX_ORDER_EVENT_TYPE,
                    payload={
                        "order_id": str(order_id),
                        "user_id": str(user_id),
                        "event_id": str(event_id),
                        "amount_minor": reservation.amount_minor,
                        "idempotency_key_id": str(key_id),
                    },
                )
                success_body: dict[str, Any] = {
                    "order_id": str(order_id),
                    "user_id": str(user_id),
                    "event_id": str(event_id),
                    "amount_minor": reservation.amount_minor,
                }
                await uow.idempotency.save_response(
                    key_id=key_id,
                    status_code=201,
                    body=success_body,
                )
                return BookingResult(status_code=201, body=success_body, replayed=False)
        except _RejectedReservation as rejected:
            status_code, rejection_body = self._rejection_response(rejected.status)
            await uow.idempotency.save_response(
                key_id=key_id,
                status_code=status_code,
                body=rejection_body,
            )
            return BookingResult(
                status_code=status_code,
                body=rejection_body,
                replayed=False,
            )

    async def _ensure_event_available(self, uow: UnitOfWork, event_id: UUID) -> None:
        event = await uow.events.get_state(event_id)
        if event is None:
            raise EventNotFoundError
        if event.available <= 0:
            raise _RejectedReservation(ReservationStatus.CAPACITY_EXHAUSTED)

    def _rejection_response(self, status: ReservationStatus) -> tuple[int, dict[str, Any]]:
        if status is ReservationStatus.CAPACITY_EXHAUSTED:
            return 409, {"detail": "capacity_exhausted"}
        if status is ReservationStatus.INSUFFICIENT_FUNDS:
            return 402, {"detail": "insufficient_funds"}
        raise ValueError(f"Unexpected rejection status: {status!r}")
