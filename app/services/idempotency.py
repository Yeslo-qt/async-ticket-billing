from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import UUID


def parse_request_body(raw_body: bytes) -> Any:
    """Normalize an optional JSON request body into a JSON-serializable value."""
    if not raw_body.strip():
        return {}
    return json.loads(raw_body)


def build_request_hash(*, event_id: UUID, body: Any) -> str:
    """Return a stable SHA-256 hash over the target event and normalized request body."""
    canonical_payload = {"event_id": str(event_id), "body": body}
    canonical = json.dumps(
        canonical_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
