"""Push ingestion adapter — receives HTTP POST from Kepware IoT Gateway REST Client.

Exposes a FastAPI endpoint at POST /iot/data that Kepware pushes tag updates to.
Each tag update is validated, converted to a RawTagUpdate, and passed to a callback
for downstream processing (normalization → pipeline).

Security:
    - Bearer token authentication via Authorization header (C1)
    - Pydantic payload validation with size limits (H2)
    - Token bucket rate limiting (H3)
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone

import structlog
from fastapi import FastAPI, HTTPException, Header

from internal_logic.models import RawTagUpdate
from input_adapter.payload import IoTPayload
from internal_logic.config import AppConfig
from output_adapter.localhost_endpoint.dashboard import Dashboard

import uvicorn

logger = structlog.get_logger()

#Rate limiter to server
# region
class TokenBucketRateLimiter:
    """Simple token bucket rate limiter. (H3)"""

    def __init__(self, max_per_second: float = 100.0) -> None:
        self._max = max_per_second
        self._tokens = max_per_second
        self._last = time.monotonic()

    def allow(self) -> bool:
        now = time.monotonic()
        self._tokens = min(self._max, self._tokens + (now - self._last) * self._max)
        self._last = now
        if self._tokens >= 1:
            self._tokens -= 1
            return True
        return False
# endregion

class PushReceiver:
    # Initiate the server
    # region
    def __init__(self, config: AppConfig, dashboard: Dashboard) -> None:
        self._host = config.http_host
        self._port = config.http_port
        self._api_key = config.api_key.get_secret_value()
        self._rate_limiter = TokenBucketRateLimiter(config.rate_limit_per_second)
        self._push_timeout_s = config.kepware_push_timeout_s
        self._callback: Callable[[RawTagUpdate], Awaitable[None]] | None = None
        self._app = FastAPI(title="Kepware Translator", docs_url=None, redoc_url=None)
        self._server_task: asyncio.Task | None = None

        # Kepware REST Client push observation counters (Option 1 health inference)
        self._last_push_at: datetime | None = None
        self._total_pushes = 0
        self._total_updates = 0
        self._total_errors = 0

        # Register routes — wrapped so FastAPI doesn't see 'self' as a parameter
        @self._app.post("/api/iot/data")
        async def receive(
            payload: IoTPayload,
            authorization: str | None = Header(default=None),
        ):
            return await self._receive(payload, authorization)

        @self._app.get("/api/health")
        async def health():
            return await self._health()

        # Dashboard routes (/api/topics, /api/events SSE)
        self._app.include_router(dashboard.router)
    # endregion

    # define start logging server and output "adapters" trigger
    # region
    async def start(self, callback: Callable[[RawTagUpdate], Awaitable[None]]) -> None:
        self._callback = callback

        config = uvicorn.Config(
            self._app,
            host=self._host,
            port=self._port,
            log_level="warning",
        )
        server = uvicorn.Server(config)
        self._server_task = asyncio.create_task(server.serve())
        logger.info("push_receiver_started", host=self._host, port=self._port)
    # endregion

    #define end logging server trigger
    # region
    async def stop(self) -> None:
        if self._server_task is not None:
            self._server_task.cancel()
            try:
                await self._server_task
            except asyncio.CancelledError:
                pass
        logger.info("push_receiver_stopped")
    # endregion

    # region
    async def _receive(
        self,
        payload: IoTPayload,
        authorization: str | None = None,
    ) -> dict:
        #Receive a Kepware push payload, validate, and dispatch to callback.

        # check authorization and rate limit
        # region
        # C1: Bearer token check — expects "Authorization: Bearer <token>"
        if self._api_key:
            if not authorization or not authorization.startswith("Bearer "):
                raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")
            token = authorization[7:]  # strip "Bearer "
            if token != self._api_key:
                raise HTTPException(status_code=401, detail="Invalid bearer token")

        # H3: Rate limit
        if not self._rate_limiter.allow():
            raise HTTPException(status_code=429, detail="Rate limit exceeded")
        # endregion

        # time stamp for bathc a.k.a Kepware client payload
        now = datetime.now(tz=timezone.utc)
        processed = 0
        errors = 0


        for item in payload.values:
            try:
                raw = RawTagUpdate(
                    kepware_path=item.id,
                    value=item.v,
                    quality=item.q,
                    timestamp=datetime.fromtimestamp(item.t / 1000, tz=timezone.utc),
                    received_at=now, # when we received it (for latency tracking)
                )
                if self._callback is not None:
                    await self._callback(raw) # → normalizer → pipeline → adapters
                processed += 1
            except (ValueError, TypeError, OverflowError) as exc:
                errors += 1 # bad data doesn't kill the batch
                logger.warning("push_parse_error", tag_id=item.id, error=str(exc))


        # Record push observation for /api/health
        self._last_push_at = now
        self._total_pushes += 1
        self._total_updates += processed
        self._total_errors += errors

        #printed stuff on terminal during server running instance
        logger.debug(
            "push_batch_received",
            total=len(payload.values),
            processed=processed,
            errors=errors,
        )
        return {"status": "ok", "processed": processed, "errors": errors}
    # endregion

    def seconds_since_last_push(self) -> float | None:
        #Seconds since the most recent accepted push, or None if none yet.
        if self._last_push_at is None:
            return None
        return (datetime.now(tz=timezone.utc) - self._last_push_at).total_seconds()

    def is_kepware_pushing(self) -> bool:
        #True if the last push arrived within the configured timeout window.
        since = self.seconds_since_last_push()
        return since is not None and since < self._push_timeout_s

    # /api/health content when running — infers Kepware REST Client agent health
    # from observed push traffic (Option 1: no Kepware-side integration required).
    async def _health(self) -> dict:
        kepware_pushing = self.is_kepware_pushing()
        return {
            "status": "healthy" if kepware_pushing else "degraded",
            "kepware_pushing": kepware_pushing,
            "seconds_since_last_push": self.seconds_since_last_push(),
            "push_timeout_s": self._push_timeout_s,
            "total_pushes": self._total_pushes,
            "total_tag_updates": self._total_updates,
            "total_parse_errors": self._total_errors,
        }

    # /expose fast api for testing
    @property
    def app(self) -> FastAPI:
        return self._app
