"""Dashboard API — /api/topics snapshot."""

import structlog
from fastapi import APIRouter

from internal_logic.state import UNSState

logger = structlog.get_logger()


class Dashboard:
    #Serves UNS state over HTTP — topics snapshot.

    # region
    def __init__(self, uns_state: UNSState) -> None:
        self._uns_state = uns_state
        self.router = APIRouter(prefix="/api", tags=["dashboard"])

        # Register routes
        @self.router.get("/topics")
        async def get_topics():
            return self._get_topics()
    # endregion

    # region
    def _get_topics(self) -> dict:
        """Return all current UNS topic values."""
        topics = []
        for topic, point in self._uns_state.all_current().items():
            topics.append({
                "topic": point.topic,
                "value": point.value,
                "quality": point.quality.value,
                "timestamp": point.timestamp.isoformat(),
                "data_type": point.data_type,
                "unit": point.unit,
                "area": point.area,
                "equipment": point.equipment,
            })
        return {"topics": topics, "count": len(topics)}
    # endregion
