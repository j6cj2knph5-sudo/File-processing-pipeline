"""Retry delays: exponential, capped, with jitter so retries of many jobs do not arrive together."""

import random
from dataclasses import dataclass

from pipeline.config import Settings


@dataclass(frozen=True)
class RetryPolicy:
    base_seconds: float = 2.0
    max_seconds: float = 60.0

    @classmethod
    def from_settings(cls, settings: Settings) -> "RetryPolicy":
        return cls(
            base_seconds=float(settings.retry_backoff_base_seconds),
            max_seconds=float(settings.retry_backoff_max_seconds),
        )

    def delay(self, attempt: int, rng: random.Random | None = None) -> float:
        """Seconds to wait before attempt `attempt + 1`: base * 2^(attempt-1), capped, plus jitter.

        The jitter adds up to one base interval, so the delay stays within
        [capped, capped + base].
        """
        if attempt < 1:
            raise ValueError("attempt starts at 1")
        capped = min(self.base_seconds * (2 ** (attempt - 1)), self.max_seconds)
        jitter = (rng or random).uniform(0, self.base_seconds)
        return capped + jitter
