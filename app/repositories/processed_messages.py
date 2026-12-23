from __future__ import annotations

from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import ProcessedMessage


class ProcessedMessageRepository:
    """SQL access to consumer deduplication markers."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_or_nothing(self, *, message_id: UUID) -> bool:
        statement = (
            insert(ProcessedMessage)
            .values(message_id=message_id)
            .on_conflict_do_nothing(index_elements=[ProcessedMessage.message_id])
            .returning(ProcessedMessage.message_id)
        )
        return (await self._session.execute(statement)).scalar_one_or_none() is not None
