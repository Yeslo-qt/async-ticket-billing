from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel


class ErrorResponse(BaseModel):
    detail: str


class ReservationResponse(BaseModel):
    order_id: UUID
    user_id: UUID
    event_id: UUID
    amount_minor: int


class OrderResponse(BaseModel):
    order_id: UUID
    user_id: UUID
    event_id: UUID
    amount_minor: int
    created_at: datetime
