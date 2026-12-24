from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Protocol
from uuid import UUID

from app.repositories.uow import UnitOfWork


class ReservationStatus(str, Enum):
    RESERVED = "reserved"
    CAPACITY_EXHAUSTED = "capacity_exhausted"
    INSUFFICIENT_FUNDS = "insufficient_funds"


@dataclass(frozen=True)
class ReservationResult:
    status: ReservationStatus
    amount_minor: int | None = None


class InventoryStrategy(Protocol):
    """Contended capacity reservation strategy operating inside the caller's transaction."""

    name: str

    async def reserve(
        self,
        uow: UnitOfWork,
        *,
        user_id: UUID,
        event_id: UUID,
    ) -> ReservationResult:
        """Debit the account and decrement event inventory atomically."""
        ...
