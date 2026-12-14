"""UNS state tracker — keeps the latest value for every topic in memory.

Used for:
    - Change detection: did this value actually change?
    - Stability detection: has the value been stable for N seconds? (e.g. scale weight)
    - Staleness detection: has a topic stopped updating? (C4)
    - Buffer the kepware payload 
"""

from datetime import datetime, timedelta, timezone

from internal_logic.models import UNSDataPoint


class UNSState:
    #In-memory tracker of the latest UNS data point per topic.

    # init file
    # region
    def __init__(self) -> None:
        self._current: dict[str, UNSDataPoint] = {}
        self._stable_since: dict[str, datetime] = {}
    # endregion

    # Tracks when the value last changed significantly for stability detection.
    # region
    def update(self, point: UNSDataPoint) -> tuple[UNSDataPoint | None, UNSDataPoint]:
        

        previous = self._current.get(point.topic)
        self._current[point.topic] = point

        if previous is None:
            self._stable_since[point.topic] = point.timestamp
        elif self._values_differ(previous.value, point.value, point.stability_tolerance):
            self._stable_since[point.topic] = point.timestamp

        return previous, point
    # endregion

    @staticmethod
    def _values_differ(old_value, new_value, tolerance: float = 2.0) -> bool:
        #Check if two values differ significantly.
        if isinstance(old_value, (int, float)) and isinstance(new_value, (int, float)):
            return abs(float(old_value) - float(new_value)) > tolerance
        return old_value != new_value

    def value_stable_seconds(self, topic: str) -> float:
        #How many seconds the current value has been stable.
        stable_since = self._stable_since.get(topic)
        current = self._current.get(topic)
        if stable_since is None or current is None:
            return 0.0
        delta = current.timestamp - stable_since
        return max(delta.total_seconds(), 0.0)

    def get(self, topic: str) -> UNSDataPoint | None:
        #Get the latest data point for a topic.
        return self._current.get(topic)

    def get_by_prefix(self, prefix: str) -> list[UNSDataPoint]:
        #Get all current data points whose topic starts with a prefix.
        return [
            point for topic, point in self._current.items()
            if topic.startswith(prefix)
        ]

    def check_staleness(self) -> list[UNSDataPoint]:
        """Find topics that haven't updated within their per-tag max_stale_s. (C4)
        Used to detect lost PLC/Kepware communication."""

        now = datetime.now(tz=timezone.utc)
        return [
            point for point in self._current.values()
            if (now - point.timestamp) > timedelta(seconds=point.max_stale_s)
        ]

    def all_current(self) -> dict[str, UNSDataPoint]:
        """Return a shallow copy of the current topic → data point map."""
        return dict(self._current)

    @property
    def topic_count(self) -> int:
        return len(self._current)
