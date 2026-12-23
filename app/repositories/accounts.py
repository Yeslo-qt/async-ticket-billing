from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Account


@dataclass(frozen=True)
class AccountState:
    user_id: UUID
    balance_minor: int
    version: int


class AccountRepository:
    """SQL access to user accounts with balance deductions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_state(self, user_id: UUID, *, for_update: bool = False) -> AccountState | None:
        statement = select(Account.user_id, Account.balance_minor, Account.version).where(
            Account.user_id == user_id
        )
        if for_update:
            statement = statement.with_for_update()
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return AccountState(
            user_id=row.user_id,
            balance_minor=row.balance_minor,
            version=row.version,
        )

    async def debit(self, user_id: UUID, amount_minor: int) -> None:
        await self._session.execute(
            update(Account)
            .where(Account.user_id == user_id)
            .values(
                balance_minor=Account.balance_minor - amount_minor,
                version=Account.version + 1,
            )
        )

    async def debit_conditional(self, user_id: UUID, amount_minor: int) -> bool:
        statement = (
            update(Account)
            .where(
                Account.user_id == user_id,
                Account.balance_minor >= amount_minor,
            )
            .values(
                balance_minor=Account.balance_minor - amount_minor,
                version=Account.version + 1,
            )
            .returning(Account.balance_minor)
        )
        return (await self._session.execute(statement)).scalar_one_or_none() is not None

    async def debit_optimistic(
        self,
        user_id: UUID,
        expected_version: int,
        amount_minor: int,
    ) -> bool:
        statement = (
            update(Account)
            .where(
                Account.user_id == user_id,
                Account.version == expected_version,
                Account.balance_minor >= amount_minor,
            )
            .values(
                balance_minor=Account.balance_minor - amount_minor,
                version=Account.version + 1,
            )
            .returning(Account.version)
        )
        return (await self._session.execute(statement)).scalar_one_or_none() is not None
