"""
Other communication module stand here
"""

import asyncio
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass

import structlog

from internal_logic.models import UNSDataPoint
from internal_logic.state import UNSState

logger = structlog.get_logger()


@dataclass
class DispatchContext:
    """Context provided to output adapters alongside each data point."""

    previous: UNSDataPoint | None   # last value for this topic (None if first)
    current: UNSDataPoint           # the new value
    state: UNSState                 # full state for cross-topic lookups


class OutputAdapter(ABC):
    #Interface for all downstream consumers.
    #Implementations: PostgresWriter, OdooRouter, MqttPublisher, ConsoleAdapter, etc.


    @abstractmethod
    async def start(self) -> None:
        """Initialize resources (connections, pools)."""

    @abstractmethod
    async def handle(self, point: UNSDataPoint, context: DispatchContext) -> None:
        """Process a single data point."""

    @abstractmethod
    async def flush(self) -> None:
        """Force-write any buffered data."""

    @abstractmethod
    async def stop(self) -> None:
        """Release resources (close connections)."""


class TagBroadcaster:
    #Broadcasts each UNSDataPoint to all registered output adapters in parallel.

    def __init__(self, state: UNSState, adapters: list[OutputAdapter]) -> None:
        self._state = state
        self._adapters = adapters

    async def start(self) -> None:
        for adapter in self._adapters:
            await adapter.start()

    async def broadcast(self, point: UNSDataPoint) -> None:
        """Update state, then fan out to all adapters in parallel."""
        t0 = time.monotonic()

        previous, current = self._state.update(point)
        context = DispatchContext(previous=previous, current=current, state=self._state)

        results = await asyncio.gather(
            *(adapter.handle(point, context) for adapter in self._adapters),
            return_exceptions=True,
        )

        elapsed = time.monotonic() - t0

        for adapter, result in zip(self._adapters, results):
            if isinstance(result, Exception):
                logger.error(
                    "adapter_handle_error",
                    adapter=type(adapter).__name__,
                    topic=point.topic,
                    error=str(result),
                    elapsed_s=round(elapsed, 4),
                )

    async def flush(self) -> None:
        for adapter in self._adapters:
            try:
                await adapter.flush()
            except Exception as exc:
                logger.error("adapter_flush_error", adapter=type(adapter).__name__, error=str(exc))

    async def stop(self) -> None:
        await self.flush()
        for adapter in self._adapters:
            try:
                await adapter.stop()
            except Exception as exc:
                logger.error("adapter_stop_error", adapter=type(adapter).__name__, error=str(exc))
