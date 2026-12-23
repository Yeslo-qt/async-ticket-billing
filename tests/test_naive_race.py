from __future__ import annotations

import asyncio
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

EVENT_ID = UUID("11111111-1111-4111-8111-111111111111")
NAIVE_TABLE = "test_naive_events"
CAPACITY = 10
REQUEST_COUNT = 50
READ_DELAY_SECONDS = 0.02


class NaiveReadThenWriteStrategy:
    """Test-only intentionally racy strategy: read available, sleep, then write unconditionally.

    It exists only to prove the race condition on the test table `test_naive_events`,
    which deliberately has no production CHECK constraint on available.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        read_barrier: asyncio.Barrier,
        delay_seconds: float,
    ) -> None:
        self._engine = engine
        self._read_barrier = read_barrier
        self._delay_seconds = delay_seconds

    async def purchase(self, event_id: UUID) -> bool:
        async with self._engine.connect() as connection:
            available = int(
                (
                    await connection.execute(
                        text(
                            f"SELECT available FROM {NAIVE_TABLE} "
                            "WHERE event_id = :event_id"
                        ),
                        {"event_id": event_id},
                    )
                ).scalar_one()
            )
            await self._read_barrier.wait()
            await asyncio.sleep(self._delay_seconds)
            if available <= 0:
                return False
            await connection.execute(
                text(
                    f"UPDATE {NAIVE_TABLE} SET available = available - 1 "
                    "WHERE event_id = :event_id"
                ),
                {"event_id": event_id},
            )
            await connection.commit()
            return True


async def test_naive_read_then_write_oversells_test_table(db_engine: AsyncEngine) -> None:
    async with db_engine.begin() as connection:
        await connection.execute(text(f"DROP TABLE IF EXISTS {NAIVE_TABLE}"))
        await connection.execute(
            text(
                f"CREATE TABLE {NAIVE_TABLE} ("
                "event_id UUID PRIMARY KEY, "
                "available INTEGER NOT NULL"
                ")"
            )
        )
        await connection.execute(
            text(
                f"INSERT INTO {NAIVE_TABLE} (event_id, available) "
                "VALUES (:event_id, :available)"
            ),
            {"event_id": EVENT_ID, "available": CAPACITY},
        )

    try:
        barrier = asyncio.Barrier(REQUEST_COUNT)
        strategy = NaiveReadThenWriteStrategy(
            db_engine,
            read_barrier=barrier,
            delay_seconds=READ_DELAY_SECONDS,
        )
        results = await asyncio.gather(
            *(strategy.purchase(EVENT_ID) for _ in range(REQUEST_COUNT))
        )
        sold_count = sum(1 for result in results if result)
        async with db_engine.connect() as connection:
            remaining = int(
                (
                    await connection.execute(
                        text(
                            f"SELECT available FROM {NAIVE_TABLE} "
                            "WHERE event_id = :event_id"
                        ),
                        {"event_id": EVENT_ID},
                    )
                ).scalar_one()
            )

        assert sold_count > CAPACITY
        assert sold_count == REQUEST_COUNT
        assert remaining == CAPACITY - sold_count
        assert remaining < 0
    finally:
        async with db_engine.begin() as connection:
            await connection.execute(text(f"DROP TABLE IF EXISTS {NAIVE_TABLE}"))
