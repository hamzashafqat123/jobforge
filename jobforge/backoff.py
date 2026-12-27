"""How long to wait before trying again."""

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Backoff:
    """Exponential backoff with jitter.

    The ceiling doubles with each failure up to ``cap``. The delay is drawn from the upper half
    of the range: jobs that failed together spread out, yet none of them retries at once.
    """

    base: float = 1.0
    cap: float = 300.0

    def __post_init__(self) -> None:
        if self.base <= 0 or self.cap < self.base:
            raise ValueError("backoff needs 0 < base <= cap")

    def delay(self, failures: int) -> float:
        """Seconds to wait after the given number of failures (1 = the first one)."""
        exponent = min(max(failures, 1) - 1, 60)  # keeps 2**n within float range
        ceiling = min(self.cap, self.base * 2.0**exponent)
        return random.uniform(ceiling / 2, ceiling)
