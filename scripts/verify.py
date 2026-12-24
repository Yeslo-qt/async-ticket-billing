from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_database_engine
from scripts.seed import (
    DEFAULT_CAPACITY,
    DEFAULT_EVENT_ID,
    DEFAULT_INITIAL_BALANCE_MINOR,
    DEFAULT_PRICE_MINOR,
    DEFAULT_USER_COUNT,
)

EXPECTED_CREATED = 10
EXPECTED_CAPACITY_EXHAUSTED = 4990
EXPECTED_REQUESTS = 5000
EXPECTED_OUTBOX_EVENTS = 10
DELIVERY_POLL_INTERVAL_SECONDS = 0.5


class SummaryParseError(RuntimeError):
    """Raised when k6 summary output is missing required metrics."""


@dataclass(frozen=True, slots=True)
class LoadSummary:
    requests: int
    status_201: int
    status_409: int
    status_402: int
    status_5xx: int
    status_other: int
    rps: float
    p95_ms: float


@dataclass(frozen=True, slots=True)
class CheckResult:
    name: str
    passed: bool
    expected: Any
    actual: Any


@dataclass(frozen=True, slots=True)
class VerificationReport:
    status: str
    load: LoadSummary
    checks: list[CheckResult]

    @property
    def failed_count(self) -> int:
        return sum(1 for check in self.checks if not check.passed)


def load_summary_from_metrics(metrics: dict[str, Any]) -> LoadSummary:
    requests = K6SummaryReader._metric_count(metrics, "http_reqs")
    status_201 = K6SummaryReader._metric_count(metrics, "reservations_201")
    status_409 = K6SummaryReader._metric_count(metrics, "reservations_409")
    status_402 = K6SummaryReader._metric_count(metrics, "reservations_402")
    status_5xx = K6SummaryReader._metric_count(metrics, "reservations_5xx")
    status_other = K6SummaryReader._metric_count(metrics, "reservations_other")
    rps = K6SummaryReader._metric_number(metrics, "http_reqs", "rate")
    p95_ms = K6SummaryReader._metric_number(metrics, "http_req_duration", "p(95)")
    return LoadSummary(
        requests=requests,
        status_201=status_201,
        status_409=status_409,
        status_402=status_402,
        status_5xx=status_5xx,
        status_other=status_other,
        rps=rps,
        p95_ms=p95_ms,
    )


class K6SummaryReader:
    """Parses the JSON emitted by `k6 run --summary-export`."""

    @staticmethod
    def read(source: str) -> LoadSummary:
        raw = sys.stdin.read() if source == "-" else Path(source).read_text(encoding="utf-8-sig")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise SummaryParseError(f"invalid k6 summary JSON: {error}") from error
        metrics = payload.get("metrics")
        if not isinstance(metrics, dict):
            raise SummaryParseError("k6 summary has no metrics object")
        return load_summary_from_metrics(metrics)

    @staticmethod
    def _metric_values(metrics: dict[str, Any], metric_name: str) -> dict[str, Any]:
        metric = metrics.get(metric_name)
        if not isinstance(metric, dict):
            raise SummaryParseError(f"metric {metric_name!r} is missing")
        values = metric.get("values")
        if values is None:
            return metric
        if not isinstance(values, dict):
            raise SummaryParseError(f"metric {metric_name!r} has invalid values")
        return values

    @staticmethod
    def _metric_count(metrics: dict[str, Any], metric_name: str) -> int:
        values = K6SummaryReader._metric_values(metrics, metric_name)
        raw = values.get("count")
        if not isinstance(raw, (int, float)) or isinstance(raw, bool):
            raise SummaryParseError(f"metric {metric_name!r} has no numeric count")
        return int(round(raw))

    @staticmethod
    def _metric_number(metrics: dict[str, Any], metric_name: str, key: str) -> float:
        values = K6SummaryReader._metric_values(metrics, metric_name)
        raw = values.get(key)
        if not isinstance(raw, (int, float)) or isinstance(raw, bool):
            raise SummaryParseError(f"metric {metric_name!r} has no numeric {key!r}")
        return float(raw)


class LoadSummaryChecks:
    """Applies the fixed load expectations to parsed k6 metrics."""

    @staticmethod
    def verify(summary: LoadSummary) -> list[CheckResult]:
        return [
            CheckResult("load.requests", summary.requests == EXPECTED_REQUESTS, EXPECTED_REQUESTS, summary.requests),
            CheckResult("load.status_201", summary.status_201 == EXPECTED_CREATED, EXPECTED_CREATED, summary.status_201),
            CheckResult("load.status_409", summary.status_409 == EXPECTED_CAPACITY_EXHAUSTED, EXPECTED_CAPACITY_EXHAUSTED, summary.status_409),
            CheckResult("load.status_402", summary.status_402 == 0, 0, summary.status_402),
            CheckResult("load.status_5xx", summary.status_5xx == 0, 0, summary.status_5xx),
            CheckResult("load.status_other", summary.status_other == 0, 0, summary.status_other),
            CheckResult("load.rps_positive", summary.rps > 0.0, "> 0", summary.rps),
            CheckResult("load.p95_ms_positive", summary.p95_ms >= 0.0, ">= 0", summary.p95_ms),
        ]


class DatabaseInvariantVerifier:
    """Checks reservation invariants and final delivery state in PostgreSQL."""

    def __init__(self, engine: AsyncEngine, event_id: UUID) -> None:
        self._engine = engine
        self._event_id = event_id
        self._session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async def verify(self, *, wait_delivery_seconds: float) -> list[CheckResult]:
        checks: list[CheckResult] = []
        async with self._session_factory() as session:
            async with session.begin():
                event = await self._load_event(session)
                event_exists = event is not None
                checks.append(CheckResult("db.event_exists", event_exists, True, event_exists))
                if event is None:
                    return checks
                checks.extend(self._verify_event(event))
                checks.extend(await self._verify_orders(session, event))
                checks.extend(await self._verify_accounts(session, event))
                checks.extend(await self._verify_idempotency(session))
                checks.extend(await self._verify_outbox(session, event))

        await self._wait_for_delivery(wait_delivery_seconds)
        async with self._session_factory() as session:
            async with session.begin():
                checks.extend(await self._verify_delivery(session))
        return checks

    async def _load_event(self, session: AsyncSession) -> dict[str, Any] | None:
        result = await session.execute(
            text(
                "SELECT event_id, title, price_minor, capacity, available "
                "FROM events WHERE event_id = :event_id"
            ),
            {"event_id": self._event_id},
        )
        row = result.mappings().one_or_none()
        return dict(row) if row is not None else None

    @staticmethod
    def _verify_event(event: dict[str, Any]) -> list[CheckResult]:
        return [
            CheckResult("db.event_capacity", event["capacity"] == DEFAULT_CAPACITY, DEFAULT_CAPACITY, event["capacity"]),
            CheckResult("db.event_price_minor", event["price_minor"] == DEFAULT_PRICE_MINOR, DEFAULT_PRICE_MINOR, event["price_minor"]),
            CheckResult("db.event_available", event["available"] == 0, 0, event["available"]),
        ]

    async def _verify_orders(
        self,
        session: AsyncSession,
        event: dict[str, Any],
    ) -> list[CheckResult]:
        expected_total = EXPECTED_CREATED * int(event["price_minor"])
        row = (
            await session.execute(
                text(
                    "SELECT count(*) AS order_count, "
                    "count(DISTINCT user_id) AS user_count, "
                    "coalesce(sum(amount_minor), 0) AS amount_sum, "
                    "count(*) FILTER (WHERE amount_minor <> :price_minor) AS wrong_price_count "
                    "FROM orders WHERE event_id = :event_id"
                ),
                {"event_id": self._event_id, "price_minor": event["price_minor"]},
            )
        ).mappings().one()
        total_orders = int(
            (
                await session.execute(text("SELECT count(*) FROM orders"))
            ).scalar_one()
        )
        return [
            CheckResult("db.orders_count", row["order_count"] == EXPECTED_CREATED, EXPECTED_CREATED, row["order_count"]),
            CheckResult("db.orders_total_count", total_orders == EXPECTED_CREATED, EXPECTED_CREATED, total_orders),
            CheckResult("db.orders_distinct_users", row["user_count"] == EXPECTED_CREATED, EXPECTED_CREATED, row["user_count"]),
            CheckResult("db.orders_amount_sum", int(row["amount_sum"]) == expected_total, expected_total, int(row["amount_sum"])),
            CheckResult("db.orders_wrong_price_count", row["wrong_price_count"] == 0, 0, row["wrong_price_count"]),
        ]

    async def _verify_accounts(
        self,
        session: AsyncSession,
        event: dict[str, Any],
    ) -> list[CheckResult]:
        reduced_balance = DEFAULT_INITIAL_BALANCE_MINOR - int(event["price_minor"])
        expected_total = DEFAULT_USER_COUNT * DEFAULT_INITIAL_BALANCE_MINOR - EXPECTED_CREATED * int(event["price_minor"])
        row = (
            await session.execute(
                text(
                    "SELECT count(*) AS account_count, "
                    "coalesce(sum(balance_minor), 0) AS balance_sum, "
                    "count(*) FILTER (WHERE balance_minor < 0) AS negative_count, "
                    "count(*) FILTER (WHERE balance_minor = :reduced_balance) AS reduced_count, "
                    "count(*) FILTER (WHERE balance_minor = :initial_balance) AS untouched_count, "
                    "count(*) FILTER (WHERE balance_minor NOT IN (:reduced_balance, :initial_balance)) AS unexpected_count "
                    "FROM accounts"
                ),
                {
                    "initial_balance": DEFAULT_INITIAL_BALANCE_MINOR,
                    "reduced_balance": reduced_balance,
                },
            )
        ).mappings().one()
        buyer_balance_mismatches = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM accounts a "
                        "JOIN orders o ON o.user_id = a.user_id "
                        "WHERE o.event_id = :event_id AND a.balance_minor <> :reduced_balance"
                    ),
                    {"event_id": self._event_id, "reduced_balance": reduced_balance},
                )
            ).scalar_one()
        )
        reduced_without_order = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM accounts a "
                        "WHERE a.balance_minor = :reduced_balance "
                        "AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = a.user_id AND o.event_id = :event_id)"
                    ),
                    {"event_id": self._event_id, "reduced_balance": reduced_balance},
                )
            ).scalar_one()
        )
        return [
            CheckResult("db.accounts_count", row["account_count"] == DEFAULT_USER_COUNT, DEFAULT_USER_COUNT, row["account_count"]),
            CheckResult("db.accounts_balance_sum", int(row["balance_sum"]) == expected_total, expected_total, int(row["balance_sum"])),
            CheckResult("db.accounts_negative_count", row["negative_count"] == 0, 0, row["negative_count"]),
            CheckResult("db.accounts_reduced_count", row["reduced_count"] == EXPECTED_CREATED, EXPECTED_CREATED, row["reduced_count"]),
            CheckResult("db.accounts_untouched_count", row["untouched_count"] == EXPECTED_CAPACITY_EXHAUSTED, EXPECTED_CAPACITY_EXHAUSTED, row["untouched_count"]),
            CheckResult("db.accounts_unexpected_count", row["unexpected_count"] == 0, 0, row["unexpected_count"]),
            CheckResult("db.buyer_balance_mismatches", buyer_balance_mismatches == 0, 0, buyer_balance_mismatches),
            CheckResult("db.reduced_without_order", reduced_without_order == 0, 0, reduced_without_order),
        ]

    async def _verify_idempotency(self, session: AsyncSession) -> list[CheckResult]:
        row = (
            await session.execute(
                text(
                    "SELECT count(*) AS key_count, "
                    "count(*) FILTER (WHERE response_status = 201) AS created_count, "
                    "count(*) FILTER (WHERE response_status = 409) AS capacity_exhausted_count, "
                    "count(*) FILTER (WHERE response_status IS NULL) AS pending_count, "
                    "count(*) FILTER (WHERE response_status NOT IN (201, 409)) AS unexpected_status_count, "
                    "count(*) FILTER (WHERE response_body IS NULL) AS missing_body_count "
                    "FROM idempotency_keys"
                )
            )
        ).mappings().one()
        capacity_exhausted_body_mismatches = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM idempotency_keys "
                        "WHERE response_status = 409 "
                        "AND response_body IS DISTINCT FROM '{\"detail\":\"capacity_exhausted\"}'::jsonb"
                    )
                )
            ).scalar_one()
        )
        key_order_mismatches = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM idempotency_keys k "
                        "LEFT JOIN orders o ON o.idempotency_key_id = k.id "
                        "WHERE (k.response_status = 201) <> (o.id IS NOT NULL) "
                        "OR (o.id IS NOT NULL AND ("
                        "k.response_body->>'order_id' <> o.id::text "
                        "OR k.response_body->>'user_id' <> o.user_id::text "
                        "OR k.response_body->>'event_id' <> o.event_id::text "
                        "OR (k.response_body->>'amount_minor')::bigint <> o.amount_minor))"
                    )
                )
            ).scalar_one()
        )
        return [
            CheckResult("db.idempotency_keys_count", row["key_count"] == DEFAULT_USER_COUNT, DEFAULT_USER_COUNT, row["key_count"]),
            CheckResult("db.idempotency_created_count", row["created_count"] == EXPECTED_CREATED, EXPECTED_CREATED, row["created_count"]),
            CheckResult("db.idempotency_capacity_exhausted_count", row["capacity_exhausted_count"] == EXPECTED_CAPACITY_EXHAUSTED, EXPECTED_CAPACITY_EXHAUSTED, row["capacity_exhausted_count"]),
            CheckResult("db.idempotency_pending_count", row["pending_count"] == 0, 0, row["pending_count"]),
            CheckResult("db.idempotency_unexpected_status_count", row["unexpected_status_count"] == 0, 0, row["unexpected_status_count"]),
            CheckResult("db.idempotency_missing_body_count", row["missing_body_count"] == 0, 0, row["missing_body_count"]),
            CheckResult("db.idempotency_capacity_exhausted_body_mismatches", capacity_exhausted_body_mismatches == 0, 0, capacity_exhausted_body_mismatches),
            CheckResult("db.idempotency_key_order_mismatches", key_order_mismatches == 0, 0, key_order_mismatches),
        ]

    async def _verify_outbox(
        self,
        session: AsyncSession,
        event: dict[str, Any],
    ) -> list[CheckResult]:
        row = (
            await session.execute(
                text(
                    "SELECT count(*) AS outbox_count, "
                    "count(*) FILTER (WHERE type = 'order.created') AS order_created_count, "
                    "count(DISTINCT payload->>'order_id') AS distinct_order_count "
                    "FROM outbox_events"
                )
            )
        ).mappings().one()
        mismatches = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM outbox_events ob "
                        "WHERE NOT EXISTS ("
                        "SELECT 1 FROM orders ord "
                        "WHERE ord.id::text = ob.payload->>'order_id' "
                        "AND ord.event_id = :event_id "
                        "AND ord.event_id::text = ob.payload->>'event_id' "
                        "AND ord.user_id::text = ob.payload->>'user_id' "
                        "AND ord.amount_minor = (ob.payload->>'amount_minor')::bigint "
                        "AND ob.type = 'order.created')"
                    ),
                    {"event_id": self._event_id},
                )
            ).scalar_one()
        )
        missing = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM orders ord "
                        "WHERE ord.event_id = :event_id "
                        "AND NOT EXISTS ("
                        "SELECT 1 FROM outbox_events ob "
                        "WHERE ob.payload->>'order_id' = ord.id::text)"
                    ),
                    {"event_id": self._event_id},
                )
            ).scalar_one()
        )
        return [
            CheckResult("db.outbox_events_count", row["outbox_count"] == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, row["outbox_count"]),
            CheckResult("db.outbox_order_created_count", row["order_created_count"] == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, row["order_created_count"]),
            CheckResult("db.outbox_distinct_orders", row["distinct_order_count"] == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, row["distinct_order_count"]),
            CheckResult("db.outbox_payload_mismatches", mismatches == 0, 0, mismatches),
            CheckResult("db.outbox_missing_for_orders", missing == 0, 0, missing),
        ]

    async def _wait_for_delivery(self, wait_seconds: float) -> None:
        deadline = time.monotonic() + max(wait_seconds, 0.0)
        while True:
            state = await self._load_delivery_state()
            if state == (EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS):
                return
            if time.monotonic() >= deadline:
                return
            await asyncio.sleep(DELIVERY_POLL_INTERVAL_SECONDS)

    async def _load_delivery_state(self) -> tuple[int, int, int]:
        async with self._engine.connect() as connection:
            published = int(
                (
                    await connection.execute(
                        text("SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL")
                    )
                ).scalar_one()
            )
            processed = int(
                (
                    await connection.execute(text("SELECT count(*) FROM processed_messages"))
                ).scalar_one()
            )
            notifications = int(
                (
                    await connection.execute(text("SELECT count(*) FROM order_notifications"))
                ).scalar_one()
            )
        return published, processed, notifications

    async def _verify_delivery(self, session: AsyncSession) -> list[CheckResult]:
        published = int(
            (
                await session.execute(
                    text("SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL")
                )
            ).scalar_one()
        )
        processed = int(
            (
                await session.execute(text("SELECT count(*) FROM processed_messages"))
            ).scalar_one()
        )
        notifications = int(
            (
                await session.execute(text("SELECT count(*) FROM order_notifications"))
            ).scalar_one()
        )
        matching_notifications = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM order_notifications n "
                        "JOIN orders o ON o.id = n.order_id "
                        "JOIN outbox_events ob ON ob.id = n.message_id "
                        "WHERE o.event_id = :event_id "
                        "AND ob.payload->>'order_id' = o.id::text"
                    ),
                    {"event_id": self._event_id},
                )
            ).scalar_one()
        )
        matching_processed = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM processed_messages pm "
                        "JOIN outbox_events ob ON ob.id = pm.message_id"
                    )
                )
            ).scalar_one()
        )
        return [
            CheckResult("db.outbox_published_count", published == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, published),
            CheckResult("db.processed_messages_count", processed == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, processed),
            CheckResult("db.order_notifications_count", notifications == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, notifications),
            CheckResult("db.notifications_matching_orders", matching_notifications == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, matching_notifications),
            CheckResult("db.processed_matching_outbox", matching_processed == EXPECTED_OUTBOX_EVENTS, EXPECTED_OUTBOX_EVENTS, matching_processed),
        ]


async def verify_database(
    settings: Settings,
    *,
    event_id: UUID,
    wait_delivery_seconds: float,
) -> list[CheckResult]:
    engine = create_database_engine(settings)
    try:
        verifier = DatabaseInvariantVerifier(engine, event_id)
        return await verifier.verify(wait_delivery_seconds=wait_delivery_seconds)
    finally:
        await engine.dispose()


class VerificationApplication:
    """Runs load summary and PostgreSQL invariant checks and prints a report."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    async def run(
        self,
        *,
        summary_source: str,
        event_id: UUID,
        wait_delivery_seconds: float,
    ) -> VerificationReport:
        summary = K6SummaryReader.read(summary_source)
        checks = LoadSummaryChecks.verify(summary)
        checks.extend(
            await verify_database(
                self._settings,
                event_id=event_id,
                wait_delivery_seconds=wait_delivery_seconds,
            )
        )
        return VerificationReport(
            status="ok" if all(check.passed for check in checks) else "failed",
            load=summary,
            checks=checks,
        )


def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m scripts.verify",
        description="Verify load-test results and PostgreSQL reservation invariants.",
    )
    parser.add_argument(
        "--summary",
        required=True,
        help="path to k6 --summary-export JSON, or - to read from stdin",
    )
    parser.add_argument("--event-id", type=UUID, default=DEFAULT_EVENT_ID)
    parser.add_argument(
        "--wait-delivery-seconds",
        type=float,
        default=30.0,
        help="maximum wait for outbox publishing and consumer delivery (default: 30)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    arguments = parse_arguments(argv)
    if arguments.wait_delivery_seconds < 0:
        print("verify failed: --wait-delivery-seconds must be non-negative", file=sys.stderr)
        return 2
    try:
        report = asyncio.run(
            VerificationApplication(get_settings()).run(
                summary_source=arguments.summary,
                event_id=arguments.event_id,
                wait_delivery_seconds=arguments.wait_delivery_seconds,
            )
        )
    except (OSError, SummaryParseError) as error:
        print(f"verify failed: {error}", file=sys.stderr)
        return 2
    payload = {
        "status": report.status,
        "load": asdict(report.load),
        "failed_count": report.failed_count,
        "checks": [asdict(check) for check in report.checks],
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    return 0 if report.failed_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
