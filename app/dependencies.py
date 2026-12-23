from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from app.config import Settings
from app.services.booking import BookingService
from app.services.orders import OrderService


def get_app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_booking_service(request: Request) -> BookingService:
    service: BookingService = request.app.state.booking_service
    return service


def get_order_service(request: Request) -> OrderService:
    service: OrderService = request.app.state.order_service
    return service


SettingsDependency = Annotated[Settings, Depends(get_app_settings)]
BookingServiceDependency = Annotated[BookingService, Depends(get_booking_service)]
OrderServiceDependency = Annotated[OrderService, Depends(get_order_service)]
