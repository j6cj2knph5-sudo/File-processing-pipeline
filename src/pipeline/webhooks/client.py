"""The HTTP call, and the classification of its outcome into retry decisions.

2xx                       success
408, 429, 5xx, timeouts,  transient: retried with backoff by the executor
network errors
other 4xx, 3xx            permanent: not retried (a redirect is not followed either, so that a
                          redirect cannot lead to an address the URL check never saw)
"""

import httpx

from pipeline.domain.errors import PermanentStepError, TransientStepError

TRANSIENT_STATUSES = frozenset({408, 429})


def post_webhook(url: str, body: bytes, headers: dict[str, str], timeout: float) -> int:
    """Send the request. Returns the status code on success; raises a step error otherwise."""
    try:
        with httpx.Client(timeout=timeout, follow_redirects=False) as client:
            response = client.post(url, content=body, headers=headers)
    except httpx.TimeoutException as e:
        raise TransientStepError("webhook timed out") from e
    except httpx.TransportError as e:
        raise TransientStepError(f"webhook unreachable: {type(e).__name__}") from e

    status = response.status_code
    if 200 <= status < 300:
        return status
    if status in TRANSIENT_STATUSES or status >= 500:
        raise TransientStepError(f"webhook answered {status}")
    raise PermanentStepError(f"webhook answered {status}; it will not be retried")
