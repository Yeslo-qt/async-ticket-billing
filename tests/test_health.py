from __future__ import annotations

import httpx
from fastapi import FastAPI
from pydantic import SecretStr

from app.config import Settings
from app.main import create_app


async def _request_health(app: FastAPI) -> httpx.Response:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            return await client.get("/health")


async def test_health_returns_ok_when_database_is_available(
    test_app_settings: Settings,
) -> None:
    response = await _request_health(create_app(test_app_settings))

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok"}


async def test_health_returns_503_when_database_is_unavailable(
    test_app_settings: Settings,
) -> None:
    unavailable_settings = test_app_settings.model_copy(
        update={
            "database_url": SecretStr(
                "postgresql+asyncpg://billing:invalid@127.0.0.1:1/billing_test"
            ),
            "db_pool_timeout_seconds": 0.2,
        }
    )

    response = await _request_health(create_app(unavailable_settings))

    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}
