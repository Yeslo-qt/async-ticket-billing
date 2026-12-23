from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import Settings, get_settings
from app.db import create_database_engine, create_session_factory
from app.endpoints.events import router as events_router
from app.endpoints.health import router as health_router
from app.endpoints.orders import router as orders_router
from app.logging import configure_logging
from app.services.booking import BookingService
from app.services.orders import OrderService
from app.services.strategies.factory import StrategyFactory

APP_TITLE = "Async Billing API"
APP_VERSION = "0.1.0"

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved_settings = settings if settings is not None else get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        configure_logging(resolved_settings.log_level)
        engine = create_database_engine(resolved_settings)
        session_factory = create_session_factory(engine)
        strategy = StrategyFactory().create(resolved_settings.booking_strategy)
        application.state.db_engine = engine
        application.state.booking_service = BookingService(
            session_factory=session_factory,
            strategy=strategy,
        )
        application.state.order_service = OrderService(session_factory=session_factory)
        logger.info("application_started")
        try:
            yield
        finally:
            await engine.dispose()
            logger.info("application_stopped")

    application = FastAPI(
        title=APP_TITLE,
        version=APP_VERSION,
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.include_router(health_router)
    application.include_router(events_router)
    application.include_router(orders_router)
    return application
