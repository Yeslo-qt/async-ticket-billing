from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

EXPECTED_TABLES: frozenset[str] = frozenset(
    {
        "accounts",
        "events",
        "idempotency_keys",
        "orders",
        "outbox_events",
        "processed_messages",
        "order_notifications",
    }
)


async def test_migration_creates_required_tables(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as connection:
        tables = await connection.run_sync(
            lambda sync_connection: set(inspect(sync_connection).get_table_names())
        )
    assert EXPECTED_TABLES.issubset(tables)


async def test_models_match_migrations(alembic_config: Config) -> None:
    await asyncio.to_thread(command.check, alembic_config)


async def test_required_check_constraints_exist(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as connection:
        rows = (
            await connection.execute(
                text(
                    "SELECT conname, pg_get_constraintdef(oid) AS definition "
                    "FROM pg_constraint WHERE contype = 'c'"
                )
            )
        ).all()
    checks = {name: definition for name, definition in rows}

    assert "balance_minor >= 0" in checks["ck_accounts_balance_minor_non_negative"]
    assert "available >= 0" in checks["ck_events_available_range"]
    assert "available <= capacity" in checks["ck_events_available_range"]
    assert "price_minor > 0" in checks["ck_events_price_minor_positive"]
    assert "attempts >= 0" in checks["ck_outbox_events_attempts_non_negative"]
    assert "201, 402, 409" in checks["ck_idempotency_keys_response_pair"]


async def test_idempotency_unique_constraint_exists(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as connection:
        constraint_name = await connection.scalar(
            text(
                "SELECT conname FROM pg_constraint "
                "WHERE conrelid = 'idempotency_keys'::regclass AND contype = 'u'"
            )
        )
    assert constraint_name == "uq_idempotency_keys_user_id_key"


async def test_outbox_has_partial_index_for_unpublished_rows(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as connection:
        index_definition = await connection.scalar(
            text(
                "SELECT indexdef FROM pg_indexes "
                "WHERE schemaname = current_schema() "
                "AND indexname = 'ix_outbox_events_pending'"
            )
        )
    assert index_definition is not None
    assert "WHERE (published_at IS NULL)" in index_definition


async def test_balance_check_rejects_negative_value(db_engine: AsyncEngine) -> None:
    user_id = uuid4()
    with pytest.raises(IntegrityError):
        async with db_engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO accounts (user_id, balance_minor) "
                    "VALUES (CAST(:user_id AS uuid), -1)"
                ),
                {"user_id": user_id},
            )


@pytest.mark.parametrize(
    ("price_minor", "capacity", "available"),
    [
        (100, 10, -1),
        (100, 10, 11),
        (0, 10, 5),
        (-100, 10, 5),
        (100, 0, 0),
    ],
)
async def test_event_checks_reject_invalid_rows(
    db_engine: AsyncEngine,
    price_minor: int,
    capacity: int,
    available: int,
) -> None:
    event_id = uuid4()
    with pytest.raises(IntegrityError):
        async with db_engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO events "
                    "(event_id, title, price_minor, capacity, available) "
                    "VALUES (CAST(:event_id AS uuid), 'invalid', :price, :capacity, :available)"
                ),
                {
                    "event_id": event_id,
                    "price": price_minor,
                    "capacity": capacity,
                    "available": available,
                },
            )


@pytest.mark.parametrize(
    ("status", "body_sql", "request_hash"),
    [
        (503, "'{\"detail\":\"overload\"}'::jsonb", "a" * 64),
        (201, "NULL", "a" * 64),
        (None, "'{\"status\":\"bad\"}'::jsonb", "a" * 64),
        (201, "'{\"status\":\"created\"}'::jsonb", "too-short"),
    ],
)
async def test_idempotency_checks_reject_invalid_rows(
    db_engine: AsyncEngine,
    status: int | None,
    body_sql: str,
    request_hash: str,
) -> None:
    statement = (
        "INSERT INTO idempotency_keys "
        "(id, user_id, key, request_hash, response_status, response_body) "
        "VALUES (CAST(:id AS uuid), CAST(:user_id AS uuid), 'key', :request_hash, "
        f":status, {body_sql})"
    )
    with pytest.raises(IntegrityError):
        async with db_engine.begin() as connection:
            await connection.execute(
                text(statement),
                {
                    "id": uuid4(),
                    "user_id": uuid4(),
                    "request_hash": request_hash,
                    "status": status,
                },
            )


async def test_duplicate_idempotency_key_is_rejected(db_engine: AsyncEngine) -> None:
    user_id = uuid4()
    async with db_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO idempotency_keys (id, user_id, key, request_hash) "
                "VALUES (CAST(:id AS uuid), CAST(:user_id AS uuid), 'same-key', :hash)"
            ),
            {"id": uuid4(), "user_id": user_id, "hash": "b" * 64},
        )

    with pytest.raises(IntegrityError):
        async with db_engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO idempotency_keys (id, user_id, key, request_hash) "
                    "VALUES (CAST(:id AS uuid), CAST(:user_id AS uuid), 'same-key', :hash)"
                ),
                {"id": uuid4(), "user_id": user_id, "hash": "c" * 64},
            )


async def test_outbox_defaults_and_allowed_idempotency_response(db_engine: AsyncEngine) -> None:
    outbox_id = uuid4()
    key_id = uuid4()
    async with db_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO outbox_events (id, type, payload) "
                "VALUES (CAST(:id AS uuid), 'order.created', "
                "'{\"order_id\":\"00000000-0000-4000-8000-000000000001\"}'::jsonb)"
            ),
            {"id": outbox_id},
        )
        await connection.execute(
            text(
                "INSERT INTO idempotency_keys "
                "(id, user_id, key, request_hash, response_status, response_body) "
                "VALUES (CAST(:id AS uuid), CAST(:user_id AS uuid), 'ok-key', :hash, "
                "201, '{\"status\":\"purchased\"}'::jsonb)"
            ),
            {"id": key_id, "user_id": uuid4(), "hash": "d" * 64},
        )

    async with db_engine.connect() as connection:
        outbox_row = (
            await connection.execute(
                text(
                    "SELECT attempts, next_attempt_at IS NOT NULL AS has_next_attempt, "
                    "published_at FROM outbox_events WHERE id = CAST(:id AS uuid)"
                ),
                {"id": outbox_id},
            )
        ).one()
        stored_status = await connection.scalar(
            text(
                "SELECT response_status FROM idempotency_keys "
                "WHERE id = CAST(:id AS uuid)"
            ),
            {"id": key_id},
        )

    assert outbox_row.attempts == 0
    assert outbox_row.has_next_attempt is True
    assert outbox_row.published_at is None
    assert stored_status == 201
