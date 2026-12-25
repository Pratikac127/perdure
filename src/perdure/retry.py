"""How long to wait before a failed job is tried again."""

from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with jitter.

    The wait after attempt ``n`` is ``base * factor ** (n - 1)``, capped at
    ``max_delay``, then moved up or down by a random share of at most ``jitter``.
    With the defaults the waits are about 1s, 2s, 4s, 8s and so on.

    Jitter matters when many jobs fail at the same moment, for example when a
    service they all call goes down. Without it they would all retry at the
    same moment too.
    """

    base: float = 1.0
    factor: float = 2.0
    max_delay: float = 3600.0
    jitter: float = 0.25

    def __post_init__(self) -> None:
        if self.base < 0:
            raise ValueError("base must be zero or more")
        if self.factor < 1:
            raise ValueError("factor must be at least 1")
        if self.max_delay < 0:
            raise ValueError("max_delay must be zero or more")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")

    def delay(self, attempt: int, rng: random.Random | None = None) -> float:
        """Seconds to wait after ``attempt`` (1 for the first attempt) has failed."""
        if attempt < 1:
            raise ValueError("attempt starts at 1")
        try:
            raw = self.base * self.factor ** (attempt - 1)
        except OverflowError:
            raw = self.max_delay
        raw = min(raw, self.max_delay)
        if self.jitter:
            spread = (rng or random).uniform(-self.jitter, self.jitter)
            raw *= 1 + spread
        return max(0.0, raw)


#: Retry at once, with no wait. Handy in tests.
IMMEDIATE = RetryPolicy(base=0.0, jitter=0.0)
