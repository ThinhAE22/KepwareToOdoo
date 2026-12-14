"""Odoo output adapter — thin dispatcher for Odoo workflows.

Responsibilities kept here:
  - Lifecycle: open / close the shared httpx.AsyncClient
  - Topic -> workflow handler routing

Each handler self-gates (BOOL handlers call rising_edge_bool themselves;
analog handlers can gate on state.value_stable_seconds). The adapter no
longer applies a universal rising-edge filter — that made stability-based
triggers impossible without hackery.

Business logic and state live in the workflow classes under
output_adapter/odoo_routers/workflows/. Add a new workflow by passing it in the
`workflows` constructor arg -- its `triggers` dict is merged into the
adapter's routing table at __init__.

Enable via ODOO_ENABLED=true in .env.
"""

from collections.abc import Awaitable, Callable
from typing import Protocol

import httpx
import structlog

from internal_logic.config import OdooConfig
from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import OutputAdapter, DispatchContext
from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    PostgresRouter,
)
from output_adapter.odoo_routers.odoo_client import create_client
from output_adapter.odoo_routers.workflows.depalletize_HC_workflow import (
    DepalletizeHCWorkflow,
)
from output_adapter.odoo_routers.workflows.depalletize_HLF_workflow import (
    DepalletizeHLFWorkflow,
)
from output_adapter.odoo_routers.workflows.palletize_workflow import PalletizeWorkflow
from output_adapter.odoo_routers.workflows.palletize_station_workflow import (
    PalletizeStationWorkflow,
)

logger = structlog.get_logger()


StepHandler = Callable[
    [
        httpx.AsyncClient,
        UNSDataPoint,
        DispatchContext,
        "PostgresDispatchContext | None",
    ],
    Awaitable[None],
]


class Workflow(Protocol):
    """Structural contract every Odoo workflow must satisfy."""

    @property
    def triggers(self) -> dict[str, StepHandler]: ...


def rising_edge_bool(point: UNSDataPoint, previous: UNSDataPoint | None) -> bool:
    """True iff this BOOL topic transitioned from not-True to True."""
    if point.value is not True:
        return False
    return previous is None or previous.value is not True


class OdooRouter(OutputAdapter):
    """Central dispatcher that routes UNS events to registered workflows."""

    def __init__(
        self,
        config: OdooConfig,
        workflows: list[Workflow] | None = None,
        postgres_router: PostgresRouter | None = None,
    ) -> None:
        self._config = config
        self._client: httpx.AsyncClient | None = None
        self._postgres_router = postgres_router
        self._workflows: list[Workflow] = (
            workflows
            if workflows is not None
            else [
                # Palletize station WS1 — real LWT_WS.WS1 tags under the
                # (historically product-named) /palletize prefix. Product comes
                # from the Openness selection; strap done -> T-ONE, AGV
                # complete -> finish MO. Dry run unless PALLETIZE_STATION_ODOO.
                PalletizeStationWorkflow(
                    station="WS1",
                    topic_prefix="volare/volare01/op/hmi01/palletize",
                    dry_run=not config.palletize_station_odoo,
                ),
                # Pupae pallets — stamped under /palletize_pupae.
                PalletizeWorkflow(
                    topic_prefix="volare/volare01/op/hmi01/palletize_pupae",
                    product_name="Rearing pallet pupae",
                    change_log_table="rearing_pallet_pupae_changes",
                ),
                # Palletize station WS2 — real LWT_WS.WS2 tags under the
                # /palletize_incubation prefix. Same as WS1.
                PalletizeStationWorkflow(
                    station="WS2",
                    topic_prefix="volare/volare01/op/hmi01/palletize_incubation",
                    dry_run=not config.palletize_station_odoo,
                ),
                # Empty box pallets — stamped under /palletize_empty_box.
                # NB: Odoo product name is "Empty Box pallet" (capital B),
                # verbatim — find_produce_product_order matches exactly.
                PalletizeWorkflow(
                    topic_prefix="volare/volare01/op/hmi01/palletize_empty_box",
                    product_name="Empty Box pallet",
                    change_log_table="empty_box_pallet_changes",
                ),
                # Harvest Larvae & Frass depalletize — per-pulse on
                # qbNextTransfer + Postgres-buffered workflow on
                # /depalletize_HLF/...
                DepalletizeHLFWorkflow(
                    topic_prefix="volare/volare01/op/hmi01/depalletize_HLF",
                    product_name="Harvest - larvae & frass",
                    raw_pallet_name="Rearing pallet production",
                    change_log_table="depalletize_hlf_changes",
                    tag="hlf",
                ),
                # Harvest Combined depalletize — WS-session-bracketed close on
                # /depalletize_HC/... Rising edge of `active` pins the single
                # "Combined harvest" MO (5 WOs) + T-ONE pull-in; falling edge
                # reads the session's RFIDs (one per qbBatchDone) back out of
                # depalletize_hc and closes the MO. All other tags audit-only.
                DepalletizeHCWorkflow(
                    topic_prefix="volare/volare01/op/hmi01/depalletize_HC",
                    product_name="Combined harvest",
                ),
            ]
        )

        # Merge every workflow's triggers into a flat routing table.
        # Topic collisions win last-in (and log a warning so they don't go silent).
        self._triggers: dict[str, StepHandler] = {}
        for wf in self._workflows:
            for topic, handler in wf.triggers.items():
                if topic in self._triggers:
                    logger.warning(
                        "odoo_trigger_conflict",
                        topic=topic,
                        kept=type(wf).__name__,
                    )
                self._triggers[topic] = handler

    async def start(self) -> None:
        if not self._config.api_token.get_secret_value():
            logger.warning("odoo_router_missing_token")
        self._client = create_client(self._config)
        logger.info(
            "odoo_router_started",
            base_url=self._config.base_url,
            workflows=len(self._workflows),
            triggers=len(self._triggers),
            palletize_station_odoo=self._config.palletize_station_odoo,
        )

    async def handle(self, point: UNSDataPoint, context: DispatchContext) -> None:
        handler = self._triggers.get(point.topic)
        if handler is None:
            return
        if self._client is None:
            logger.warning("odoo_router_not_ready", topic=point.topic)
            return
        # Build pg_ctx if a postgres router was wired in — workflows that
        # need DB reads (e.g. PalletizeWorkflow on each qbNextTransfer pulse)
        # consume it. Workflows that don't need it ignore the argument.
        pg_ctx: PostgresDispatchContext | None = None
        if self._postgres_router is not None:
            # Share the router's connection manager so workflow reads get the
            # same reconnect + failover as recorder writes (and the current
            # active endpoint), not a stale connection snapshot.
            pg_ctx = PostgresDispatchContext(
                manager=self._postgres_router._manager,
                fallback=self._postgres_router._fallback,
            )
        try:
            await handler(self._client, point, context, pg_ctx)
        except Exception as exc:
            logger.error("odoo_action_error", topic=point.topic, error=str(exc))

    async def flush(self) -> None:
        pass

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        logger.info("odoo_router_stopped")
