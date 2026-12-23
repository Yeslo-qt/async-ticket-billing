from __future__ import annotations

from dataclasses import dataclass

MAX_EXPONENT = 60


@dataclass(frozen=True)
class ExponentialBackoff:
    """Exponential retry delay capped at max_seconds."""

    initial_seconds: float = 1.0
    multiplier: float = 2.0
    max_seconds: float = 30.0

    def __post_init__(self) -> None:
        if self.initial_seconds <= 0:
            raise ValueError("initial_seconds must be positive")
        if self.multiplier <= 1:
            raise ValueError("multiplier must be greater than 1")
        if self.max_seconds < self.initial_seconds:
            raise ValueError("max_seconds must be at least initial_seconds")

    def delay_for_attempt(self, attempt: int) -> float:
        if attempt < 1:
            raise ValueError("attempt must be at least 1")
        exponent = min(attempt - 1, MAX_EXPONENT)
        delay = self.initial_seconds * (self.multiplier**exponent)
        return float(min(delay, self.max_seconds))
