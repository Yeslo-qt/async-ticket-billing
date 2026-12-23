from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import IdempotencyKey


@dataclass(frozen=True)
class IdempotencyRecord:
    key_id: UUID
    user_id: UUID
    key: str
    request_hash: str
    response_status: int | None
    response_body: dict[str, Any] | None


class IdempotencyRepository:
    """SQL access to persisted idempotency keys and terminal responses."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_or_nothing(
        self,
        *,
        key_id: UUID,
        user_id: UUID,
        key: str,
        request_hash: str,
    ) -> UUID | None:
        statement = (
            insert(IdempotencyKey)
            .values(
                id=key_id,
                user_id=user_id,
                key=key,
                request_hash=request_hash,
            )
            .on_conflict_do_nothing(index_elements=[IdempotencyKey.user_id, IdempotencyKey.key])
            .returning(IdempotencyKey.id)
        )
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def get(self, *, user_id: UUID, key: str) -> IdempotencyRecord | None:
        statement = select(
            IdempotencyKey.id,
            IdempotencyKey.user_id,
            IdempotencyKey.key,
            IdempotencyKey.request_hash,
            IdempotencyKey.response_status,
            IdempotencyKey.response_body,
        ).where(
            IdempotencyKey.user_id == user_id,
            IdempotencyKey.key == key,
        )
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return IdempotencyRecord(
            key_id=row.id,
            user_id=row.user_id,
            key=row.key,
            request_hash=row.request_hash,
            response_status=row.response_status,
            response_body=row.response_body,
        )

    async def save_response(
        self,
        *,
        key_id: UUID,
        status_code: int,
        body: dict[str, Any],
    ) -> None:
        await self._session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.id == key_id)
            .values(response_status=status_code, response_body=body)
        )
