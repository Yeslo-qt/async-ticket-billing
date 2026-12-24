from __future__ import annotations

import json
import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from app.dependencies import BookingServiceDependency, SettingsDependency
from app.errors import BookingServiceUnavailableError, EventNotFoundError
from app.services.idempotency import build_request_hash, parse_request_body

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/events", tags=["reservations"])

MAX_IDEMPOTENCY_KEY_LENGTH = 255


def _require_idempotency_key(value: str | None) -> str:
    if value is None or not value.strip():
        raise HTTPException(status_code=400, detail="missing Idempotency-Key")
    if len(value) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise HTTPException(status_code=400, detail="Idempotency-Key is too long")
    return value


def _parse_user_id(value: str | None) -> UUID:
    if value is None or not value.strip():
        raise HTTPException(status_code=400, detail="missing X-User-Id")
    try:
        return UUID(value.strip())
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid X-User-Id") from None


@router.post("/{event_id}/reserve", summary="Reserve one unit of event capacity")
async def reserve_event(
    event_id: UUID,
    request: Request,
    settings: SettingsDependency,
    booking_service: BookingServiceDependency,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    x_user_id: Annotated[str | None, Header(alias="X-User-Id")] = None,
) -> JSONResponse:
    key = _require_idempotency_key(idempotency_key)
    user_id = _parse_user_id(x_user_id)

    raw_body = await request.body()
    try:
        normalized_body = parse_request_body(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise HTTPException(status_code=400, detail="invalid request body") from None
    request_hash = build_request_hash(event_id=event_id, body=normalized_body)

    try:
        result = await booking_service.reserve(
            user_id=user_id,
            event_id=event_id,
            idempotency_key=key,
            request_hash=request_hash,
        )
    except EventNotFoundError:
        raise HTTPException(status_code=404, detail="event not found") from None
    except BookingServiceUnavailableError:
        logger.warning("reservation_service_unavailable")
        raise HTTPException(
            status_code=503,
            detail="service unavailable",
            headers={"Retry-After": str(settings.retry_after_seconds)},
        ) from None
    except SQLAlchemyTimeoutError:
        logger.warning("reservation_pool_timeout")
        raise HTTPException(
            status_code=503,
            detail="service unavailable",
            headers={"Retry-After": str(settings.retry_after_seconds)},
        ) from None

    headers: dict[str, str] = {}
    if result.replayed:
        headers["Idempotent-Replayed"] = "true"
    return JSONResponse(status_code=result.status_code, content=result.body, headers=headers)
