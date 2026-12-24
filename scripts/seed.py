from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_database_engine
from app.models import Account, Event

DEFAULT_EVENT_ID = UUID("11111111-1111-4111-8111-111111111111")
DEFAULT_EVENT_TITLE = "Limited capacity event"
DEFAULT_PRICE_MINOR = 5_000
DEFAULT_CAPACITY = 10
DEFAULT_USER_COUNT = 5_000
DEFAULT_INITIAL_BALANCE_MINOR = 100_000

MAX_USER_INDEX = 0xFFFFFFFFFFFF
ACCOUNT_BATCH_SIZE = 1_000


class SeedError(RuntimeError):
    """Base error for seed operations."""


class SeedConflictError(SeedError):
    """Existing data does not match the requested deterministic seed state."""


class SeedResetForbiddenError(SeedError):
    """Reset was requested for a production environment."""


def load_user_id(index: int) -> UUID:
    """Return the deterministic UUID for a seeded load-test user."""
    if index < 1 or index > MAX_USER_INDEX:
        raise ValueError("user index is outside the supported UUID range")
    return UUID(f"00000000-0000-4000-8000-{index:012x}")


@dataclass(frozen=True, slots=True)
class SeedOptions:
    event_id: UUID = DEFAULT_EVENT_ID
    event_title: str = DEFAULT_EVENT_TITLE
    price_minor: int = DEFAULT_PRICE_MINOR
    capacity: int = DEFAULT_CAPACITY
    user_count: int = DEFAULT_USER_COUNT
    initial_balance_minor: int = DEFAULT_INITIAL_BALANCE_MINOR
    reset: bool = False

    def __post_init__(self) -> None:
        if not self.event_title.strip():
            raise ValueError("event title must not be empty")
        if self.price_minor <= 0:
            raise ValueError("price_minor must be positive")
        if self.capacity <= 0:
            raise ValueError("capacity must be positive")
        if self.user_count <= 0 or self.user_count > MAX_USER_INDEX:
            raise ValueError("user_count is outside the supported range")
        if self.initial_balance_minor < self.price_minor:
            raise ValueError("initial_balance_minor must cover at least one unit")


@dataclass(frozen=True, slots=True)
class SeedSummary:
    event_id: UUID
    event_title: str
    price_minor: int
    capacity: int
    available: int
    user_count: int
    initial_balance_minor: int
    reset: bool


class DatabaseSeeder:
    """Creates a deterministic, idempotent load-test data set."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def seed(self, options: SeedOptions) -> SeedSummary:
        user_ids = [load_user_id(index) for index in range(1, options.user_count + 1)]

        async with self._session_factory() as session:
            async with session.begin():
                if options.reset:
                    await self._truncate_business_tables(session)
                await self._upsert_event(session, options)
                await self._upsert_accounts(session, options, user_ids)
                event = await self._load_event(session, options.event_id)
                await self._verify_state(session, options, event, user_ids)
                summary = SeedSummary(
                    event_id=event.event_id,
                    event_title=event.title,
                    price_minor=event.price_minor,
                    capacity=event.capacity,
                    available=event.available,
                    user_count=options.user_count,
                    initial_balance_minor=options.initial_balance_minor,
                    reset=options.reset,
                )

        return summary

    async def _truncate_business_tables(self, session: AsyncSession) -> None:
        await session.execute(
            text(
                "TRUNCATE TABLE "
                "order_notifications, processed_messages, outbox_events, orders, "
                "idempotency_keys, accounts, events"
            )
        )

    async def _upsert_event(self, session: AsyncSession, options: SeedOptions) -> None:
        statement = (
            pg_insert(Event)
            .values(
                event_id=options.event_id,
                title=options.event_title,
                price_minor=options.price_minor,
                capacity=options.capacity,
                available=options.capacity,
                version=0,
            )
            .on_conflict_do_nothing(index_elements=["event_id"])
        )
        await session.execute(statement)

    async def _upsert_accounts(
        self,
        session: AsyncSession,
        options: SeedOptions,
        user_ids: Sequence[UUID],
    ) -> None:
        statement = pg_insert(Account).on_conflict_do_nothing(index_elements=["user_id"])
        rows = [
            {
                "user_id": user_id,
                "balance_minor": options.initial_balance_minor,
                "version": 0,
            }
            for user_id in user_ids
        ]
        for start in range(0, len(rows), ACCOUNT_BATCH_SIZE):
            batch = rows[start : start + ACCOUNT_BATCH_SIZE]
            await session.execute(statement, batch)

    async def _load_event(self, session: AsyncSession, event_id: UUID) -> Event:
        result = await session.execute(select(Event).where(Event.event_id == event_id))
        event = result.scalar_one_or_none()
        if event is None:
            raise SeedError(f"event {event_id} was not created")
        return event

    async def _verify_state(
        self,
        session: AsyncSession,
        options: SeedOptions,
        event: Event,
        user_ids: Sequence[UUID],
    ) -> None:
        if (
            event.title != options.event_title
            or event.price_minor != options.price_minor
            or event.capacity != options.capacity
            or event.available != options.capacity
            or event.version != 0
        ):
            raise SeedConflictError(
                "existing event state differs from the requested seed; use --reset"
            )

        matching_accounts = await session.scalar(
            select(func.count())
            .select_from(Account)
            .where(
                Account.user_id.in_(user_ids),
                Account.balance_minor == options.initial_balance_minor,
                Account.version == 0,
            )
        )
        if matching_accounts != options.user_count:
            raise SeedConflictError(
                "existing account state differs from the requested seed; use --reset"
            )


async def seed_database(settings: Settings, options: SeedOptions) -> SeedSummary:
    if options.reset and settings.app_env == "production":
        raise SeedResetForbiddenError("--reset is forbidden when APP_ENV=production")

    engine = create_database_engine(settings)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        return await DatabaseSeeder(session_factory).seed(options)
    finally:
        await engine.dispose()


def _positive_int(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return value


def parse_arguments(argv: Sequence[str] | None = None) -> SeedOptions:
    parser = argparse.ArgumentParser(
        prog="python -m scripts.seed",
        description="Create a deterministic load-test event and users.",
    )
    parser.add_argument("--event-id", type=UUID, default=DEFAULT_EVENT_ID)
    parser.add_argument("--event-title", default=DEFAULT_EVENT_TITLE)
    parser.add_argument("--price-minor", type=_positive_int, default=DEFAULT_PRICE_MINOR)
    parser.add_argument("--capacity", type=_positive_int, default=DEFAULT_CAPACITY)
    parser.add_argument("--users", type=_positive_int, default=DEFAULT_USER_COUNT)
    parser.add_argument(
        "--initial-balance-minor",
        type=_positive_int,
        default=DEFAULT_INITIAL_BALANCE_MINOR,
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="truncate business tables before seeding (forbidden in production)",
    )
    arguments = parser.parse_args(argv)
    try:
        return SeedOptions(
            event_id=arguments.event_id,
            event_title=arguments.event_title,
            price_minor=arguments.price_minor,
            capacity=arguments.capacity,
            user_count=arguments.users,
            initial_balance_minor=arguments.initial_balance_minor,
            reset=arguments.reset,
        )
    except ValueError as error:
        parser.error(str(error))
        raise AssertionError("argparse.error always raises SystemExit")


def main(argv: Sequence[str] | None = None) -> int:
    options = parse_arguments(argv)
    try:
        summary = asyncio.run(seed_database(get_settings(), options))
    except SeedError as error:
        print(f"seed failed: {error}", file=sys.stderr)
        return 2
    print(json.dumps(asdict(summary), ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
