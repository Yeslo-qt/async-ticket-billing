from __future__ import annotations


class BookingError(Exception):
    """Base class for domain errors raised by booking services."""


class EventNotFoundError(BookingError):
    """Raised when a ticket event does not exist."""


class OrderNotFoundError(BookingError):
    """Raised when an order does not exist."""


class OptimisticConflictError(BookingError):
    """Raised when an optimistic update loses a version race and the transaction must retry."""


class BookingServiceUnavailableError(BookingError):
    """Raised when a purchase cannot be completed due to transient service conditions."""


class RetriesExhaustedError(BookingServiceUnavailableError):
    """Raised when the optimistic strategy exhausts all retry attempts."""
