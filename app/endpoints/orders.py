from __future__ import annotations

import logging
from uuid import UUID

from fastapi import APIRouter, HTTPException
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from app.dependencies import OrderServiceDependency, SettingsDependency
from app.errors import OrderNotFoundError
from app.schemas import OrderResponse

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/orders", tags=["orders"])


@router.get("/{order_id}", response_model=OrderResponse, summary="Get order by id")
async def get_order(
    order_id: UUID,
    settings: SettingsDependency,
    order_service: OrderServiceDependency,
) -> OrderResponse:
    try:
        order = await order_service.get_order(order_id)
    except OrderNotFoundError:
        raise HTTPException(status_code=404, detail="order not found") from None
    except SQLAlchemyTimeoutError:
        logger.warning("order_read_pool_timeout")
        raise HTTPException(
            status_code=503,
            detail="service unavailable",
            headers={"Retry-After": str(settings.retry_after_seconds)},
        ) from None

    return OrderResponse(
        order_id=order.order_id,
        user_id=order.user_id,
        event_id=order.event_id,
        amount_minor=order.amount_minor,
        created_at=order.created_at,
    )
