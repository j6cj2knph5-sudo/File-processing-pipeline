"""The webhook body. The event id is stable per job, so a receiver can drop duplicates.

Delivery is at-least-once: a crash between a successful send and the database write sends the
same event again, with the same event_id. Exactly-once delivery is not possible over HTTP.
"""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID


def event_id(job_id: UUID) -> str:
    return f"{job_id}:completed"


def result_url(job_id: UUID, public_base_url: str) -> str:
    return f"{public_base_url.rstrip('/')}/jobs/{job_id}/result"


def build_payload(
    *,
    job_id: UUID,
    size: int,
    sha256: str,
    content_type: str,
    public_base_url: str,
    completed_at: datetime | None = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id(job_id),
        "job_id": str(job_id),
        "status": "COMPLETED",
        "result_url": result_url(job_id, public_base_url),
        "result": {
            "size": size,
            "sha256": sha256,
            "content_type": content_type,
            "expires_at": None,
        },
        "completed_at": (completed_at or datetime.now(UTC)).isoformat(),
    }


def encode(payload: dict[str, Any]) -> bytes:
    """Deterministic bytes: the signature is computed over exactly these."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
