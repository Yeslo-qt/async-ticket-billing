from __future__ import annotations

from app.config import BookingStrategyName
from app.services.strategies.atomic import AtomicInventoryStrategy
from app.services.strategies.base import InventoryStrategy
from app.services.strategies.optimistic import OptimisticInventoryStrategy
from app.services.strategies.pessimistic import PessimisticInventoryStrategy


class StrategyFactory:
    """Builds the configured inventory strategy implementation."""

    def create(self, strategy_name: BookingStrategyName) -> InventoryStrategy:
        if strategy_name is BookingStrategyName.PESSIMISTIC:
            return PessimisticInventoryStrategy()
        if strategy_name is BookingStrategyName.OPTIMISTIC:
            return OptimisticInventoryStrategy()
        if strategy_name is BookingStrategyName.ATOMIC:
            return AtomicInventoryStrategy()
        raise ValueError(f"Unsupported booking strategy: {strategy_name!r}")
