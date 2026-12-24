from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from scripts.seed import DEFAULT_EVENT_ID
from scripts.verify import (
    DatabaseInvariantVerifier,
    LoadSummaryChecks,
    K6SummaryReader,
    SummaryParseError,
    load_summary_from_metrics,
)


def _metrics(
    *,
    requests: int = 5000,
    status_201: int = 10,
    status_409: int = 4990,
    status_402: int = 0,
    status_5xx: int = 0,
    status_other: int = 0,
) -> dict[str, Any]:
    return {
        "metrics": {
            "http_reqs": {"count": requests, "rate": 240.5},
            "http_req_duration": {"p(95)": 18500.25},
            "reservations_201": {"count": status_201},
            "reservations_409": {"count": status_409},
            "reservations_402": {"count": status_402},
            "reservations_5xx": {"count": status_5xx},
            "reservations_other": {"count": status_other},
        }
    }


def test_k6_summary_reader_parses_flat_summary_export(tmp_path: Path) -> None:
    summary_path = tmp_path / "summary.json"
    summary_path.write_text(json.dumps(_metrics()), encoding="utf-8-sig")

    summary = K6SummaryReader.read(str(summary_path))

    assert summary.requests == 5000
    assert summary.status_201 == 10
    assert summary.status_409 == 4990
    assert summary.status_402 == 0
    assert summary.status_5xx == 0
    assert summary.status_other == 0
    assert summary.rps == pytest.approx(240.5)
    assert summary.p95_ms == pytest.approx(18500.25)


def test_load_summary_checks_accept_exact_expected_counts() -> None:
    summary = load_summary_from_metrics(_metrics()["metrics"])

    checks = LoadSummaryChecks.verify(summary)

    assert all(check.passed for check in checks)


def test_load_summary_checks_reject_wrong_counts_and_5xx() -> None:
    summary = load_summary_from_metrics(
        _metrics(requests=5001, status_201=11, status_409=4990, status_5xx=1)["metrics"]
    )

    checks = {check.name: check for check in LoadSummaryChecks.verify(summary)}

    assert not checks["load.requests"].passed
    assert not checks["load.status_201"].passed
    assert not checks["load.status_5xx"].passed


def test_k6_summary_reader_rejects_missing_metric(tmp_path: Path) -> None:
    payload = _metrics()
    del payload["metrics"]["reservations_409"]
    summary_path = tmp_path / "summary.json"
    summary_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(SummaryParseError):
        K6SummaryReader.read(str(summary_path))


async def test_database_verifier_reports_missing_event(db_engine: AsyncEngine) -> None:
    verifier = DatabaseInvariantVerifier(db_engine, DEFAULT_EVENT_ID)

    checks = await verifier.verify(wait_delivery_seconds=0.0)

    assert len(checks) == 1
    assert checks[0].name == "db.event_exists"
    assert not checks[0].passed
