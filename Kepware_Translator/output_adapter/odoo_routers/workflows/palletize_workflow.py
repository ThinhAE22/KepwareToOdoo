"""Palletize workflow — rising-edge on `qbNextTransfer`, one pallet per pulse.

The Odoo-side workflow listens for the RISING edge of the station's
`next_transfer/cmd/value` topic (PLC `qbNextTransfer`). The PLC drives
this tag as a PULSE: one rising edge per physical pallet the operator
has finished staging. Every pulse closes exactly one MO.

Phase 1 — Continuous (handled by PostgresRouter recorders, unchanged):
    Every change to weight / rfid / count / trigger / active /
    next_transfer is appended to this variant's change-log table by
    RearingPalletProductionChangeRecorder. The table name is supplied
    via `change_log_table` so each of the four palletize variants
    (production / pupae / incubation / empty box) reads from and writes
    to its own table:
      production  -> rearing_pallet_production_changes
      pupae       -> rearing_pallet_pupae_changes
      incubation  -> rearing_pallet_incubation_changes
      empty box   -> empty_box_pallet_changes

Phase 2 — Per-pulse close (this workflow):
    On rising edge of TOPIC_NEXT_TRANSFER, query the change-log for
    RFID and weight rows that arrived between the PREVIOUS next_transfer
    pulse and this one. Take the LATEST rfid and LATEST weight by table
    `id` — one (rfid, weight) pair for this single pallet. Resolve the
    confirmed MO + its workorder via `find_produce_product_order` and run
    `run_palletize_sequence` to close that ONE MO (qty=1). Every pallet is
    its own MO — there is no parent-MO/backorder chain.

Why "latest since previous pulse" instead of "zip by id order"?
    With per-pulse semantics the operator stages one pallet's data
    between pulses. If they correct a typo (RFID=A, then RFID=A2), id
    order would pick A; "latest" picks A2. The old falling-edge model
    zipped N pairs and could not distinguish a correction from a real
    second pallet.

What this replaces:
    The previous shape fired on the FALLING edge of `ibPalletizeActivateWS`
    and zipped N (rfid, weight) pairs in id order, closing N MOs in one
    batch. Operators wanted per-pallet feedback (immediate Odoo confirm
    or error, not at end of shift) and the zip-by-id approach mishandled
    RFID corrections. The new shape closes one MO per pulse.
    `ibPalletizeActivateWS` remains as an audit-only level (recorded
    to the change-log, no longer drives Odoo).

Tag dependencies on Kepware side:
    /next_transfer/cmd/value  BOOL pulse  -> this workflow's only trigger
    /rfid/pv/value            STRING       -> recorded continuously to PG
    /weight/pv/value          REAL         -> recorded continuously to PG
    /active/pv/value          BOOL level   -> audit only (still recorded)

Multi-variant: one instance per product (production / pupae / incubation /
empty box pallet). Each owns a unique `topic_prefix` so the OdooRouter
routing table has no collisions.

Scope: server-side workflow execution only. MO/lot results stay in this
object's memory; there is no write-back path to the HMI.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

import httpx
import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import DispatchContext
from output_adapter.adapters.postgres_adapter import PostgresDispatchContext
from output_adapter.odoo_routers.palletize.palletize_sequence import (
    run_palletize_sequence,
)
from output_adapter.odoo_routers.palletize.palletize_functions import (
    PalletizingSequence,
)

logger = structlog.get_logger()


StepHandler = Callable[
    [
        httpx.AsyncClient,
        UNSDataPoint,
        DispatchContext,
        PostgresDispatchContext | None,
    ],
    Awaitable[None],
]


def _rising_edge_bool(
    point: UNSDataPoint, previous: UNSDataPoint | None
) -> bool:
    if point.value is not True:
        return False
    return previous is None or previous.value is not True


class PalletizeWorkflow:
    """Per-pulse palletize orchestration, parameterized per product variant."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/palletize",
        product_name: str = "Rearing pallet production",
        change_log_table: str = "rearing_pallet_production_changes",
        stabilized_table: str = "stabilized_values",
        stabilized_read_delay_s: float = 1.0,
        # Topic suffix of the close pulse. Default = simulated qbNextTransfer.
        # Must match the StabilizedValueRecorder gate_suffix and be in the
        # change recorder's topic list (bootstrap query). The real-tag
        # stations (LWT_WS.WS1 / WS2) don't use this class — see
        # palletize_station_workflow.py.
        trigger_suffix: str = "next_transfer/cmd/value",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._product_name = product_name
        self._change_log_table = change_log_table
        # Weight is read from the stabilized_values table written by
        # StabilizedValueRecorder on this same qbNextTransfer pulse. Both
        # fire via parallel adapters on one shared PG connection, so we
        # wait `stabilized_read_delay_s` for the recorder's write to land
        # before reading it back (Option B — DB-sourced stabilized weight).
        self._stabilized_table = stabilized_table
        self._stabilized_read_delay_s = stabilized_read_delay_s
        self._busy: bool = False
        # Boundary of the previous pulse — None on startup. The first
        # rising edge bootstraps this by querying the change-log for
        # the most recent prior next_transfer=True event for this prefix.
        # Subsequent pulses advance it to point.timestamp at the end of
        # the close handler.
        self._last_close_ts: datetime | None = None

        self.TOPIC_ACTIVE         = f"{topic_prefix}/active/pv/value"
        self.TOPIC_RFID           = f"{topic_prefix}/rfid/pv/value"
        self.TOPIC_WEIGHT         = f"{topic_prefix}/weight/pv/value"
        self.TOPIC_NEXT_TRANSFER  = f"{topic_prefix}/{trigger_suffix}"

    @property
    def triggers(self) -> dict[str, StepHandler]:
        return {self.TOPIC_NEXT_TRANSFER: self._handle_next_transfer}

    async def _handle_next_transfer(
        self,
        client: httpx.AsyncClient,
        point: UNSDataPoint,
        context: DispatchContext,
        pg_ctx: PostgresDispatchContext | None = None,
    ) -> None:
        # Only the rising edge fires the close. Falling edge of the
        # pulse is ignored — it's just the PLC returning the tag to 0
        # after the operator's press.
        if not _rising_edge_bool(point, context.previous):
            return

        if self._busy:
            logger.warning(
                "palletize_busy_skipping_close",
                product=self._product_name,
                note="previous pulse's Odoo close still in flight",
            )
            return

        if pg_ctx is None:
            logger.error(
                "palletize_no_pg_ctx",
                product=self._product_name,
                note="Postgres router not wired; cannot derive pallet data",
            )
            return

        window_end = point.timestamp
        window_start = await self._resolve_window_start(pg_ctx, window_end)

        # Let StabilizedValueRecorder write THIS pulse's stabilized_values
        # row before we read it back (Option B). Both handlers run on the
        # same qbNextTransfer edge via parallel adapters sharing one PG
        # connection; this delay yields so the recorder's write lands first.
        if self._stabilized_read_delay_s > 0:
            await asyncio.sleep(self._stabilized_read_delay_s)

        rfid = await self._fetch_latest_rfid_from_pg(
            pg_ctx, window_start, window_end
        )
        stabilized = await self._fetch_stabilized_weight_from_pg(
            pg_ctx, window_end
        )
        if rfid is None or stabilized is None:
            logger.warning(
                "palletize_no_data_since_last_pulse",
                product=self._product_name,
                window_start=window_start.isoformat(),
                window_end=window_end.isoformat(),
                has_rfid=rfid is not None,
                has_stabilized_weight=stabilized is not None,
                note="no rfid in the window, or no stabilized weight row for "
                     "this pulse — double-press without restaging, or the "
                     "stabilized row hasn't landed (raise stabilized_read_delay_s)",
            )
            self._last_close_ts = window_end
            return

        weight, weight_stable, weight_held_s = stabilized
        logger.info(
            "palletize_close_pulse",
            product=self._product_name,
            rfid=rfid,
            weight=weight,
            weight_stable=weight_stable,
            weight_held_s=weight_held_s,
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
        )

        mos = await PalletizingSequence.find_produce_product_order(
            client, product_name=self._product_name
        )
        if not mos:
            logger.warning(
                "palletize_no_mo_found", product=self._product_name
            )
            self._last_close_ts = window_end
            return
        # One pallet = one MO (qty=1). Close the first confirmed MO for
        # this product; its workorder id comes back in the same lookup.
        mo_id, info = next(iter(mos.items()))
        wo_ids = info.get("workorder_ids") or []
        if not wo_ids:
            logger.error(
                "palletize_no_workorder",
                product=self._product_name,
                mo_id=mo_id,
            )
            self._last_close_ts = window_end
            return

        self._busy = True
        try:
            ok = await run_palletize_sequence(
                wo_id=wo_ids[0],
                mo_id=mo_id,
                weight=weight,
                rfid_name=rfid,
                client=client,
            )
        finally:
            self._busy = False

        # Advance the boundary whether or not the Odoo push fully
        # succeeded — re-using the same (rfid, weight) data on the next
        # pulse would re-stamp the same lot.
        self._last_close_ts = window_end

        if ok:
            logger.info(
                "palletize_complete",
                product=self._product_name,
                mo_id=mo_id,
                rfid=rfid,
                weight=weight,
            )
        else:
            logger.error(
                "palletize_aborted_mid_sequence",
                product=self._product_name,
                mo_id=mo_id,
                rfid=rfid,
                weight=weight,
            )

    async def _resolve_window_start(
        self,
        pg_ctx: PostgresDispatchContext,
        window_end: datetime,
    ) -> datetime:
        """Return the timestamp that bounds the lower edge of this pulse.

        Priority:
          1. `self._last_close_ts` if set (subsequent pulses after the
             first close in this process).
          2. The most recent prior `next_transfer=True` event for this
             prefix from the change-log (handles middleware restarts
             mid-shift — relies on the recorder logging next_transfer).
          3. `datetime.min` with tzinfo (very first pulse ever; captures
             every rfid/weight row historically logged for this prefix).
        """
        if self._last_close_ts is not None:
            return self._last_close_ts

        sql = (
            f"SELECT timestamp FROM {self._change_log_table} "
            f"WHERE topic_prefix = %s "
            f"  AND topic = %s "
            f"  AND value::text = 'true' "
            f"  AND timestamp < %s "
            f"ORDER BY id DESC LIMIT 1"
        )
        rows = await pg_ctx.query_all(
            sql, (self._topic_prefix, self.TOPIC_NEXT_TRANSFER, window_end)
        )
        if rows:
            prior = rows[0][0]
            logger.info(
                "palletize_window_start_from_pg",
                product=self._product_name,
                prior_pulse=prior.isoformat() if prior else None,
            )
            return prior

        logger.warning(
            "palletize_window_start_unbounded",
            product=self._product_name,
            note="no prior next_transfer pulse in change-log; first-ever "
                 "pulse will use the most recent rfid+weight rows ever "
                 "logged for this prefix",
        )
        return datetime.min.replace(tzinfo=window_end.tzinfo)

    async def _fetch_latest_rfid_from_pg(
        self,
        pg_ctx: PostgresDispatchContext,
        window_start: datetime,
        window_end: datetime,
    ) -> str | None:
        """Return the LATEST rfid (by table id) logged in this pulse window.

        RFID is staged before the pulse, so it's already in the change-log
        by the time we read (no race — unlike the weight). Returns None if
        no usable rfid row exists in `(window_start, window_end]`.
        """
        sql = (
            f"SELECT value "
            f"FROM {self._change_log_table} "
            f"WHERE topic_prefix = %s "
            f"  AND topic = %s "
            f"  AND timestamp > %s "
            f"  AND timestamp <= %s "
            f"ORDER BY id"
        )
        params = (
            self._topic_prefix,
            self.TOPIC_RFID,
            window_start,
            window_end,
        )
        rows = await pg_ctx.query_all(sql, params)

        latest_rfid: str | None = None
        for (value,) in rows:
            # psycopg returns JSONB as native Python. Guard against None
            # and the empty-string case the recorder writes when the
            # operator clears a staged value.
            if value in (None, ""):
                continue
            latest_rfid = str(value).strip()
        return latest_rfid

    async def _fetch_stabilized_weight_from_pg(
        self,
        pg_ctx: PostgresDispatchContext,
        window_end: datetime,
    ) -> tuple[float, bool, float] | None:
        """Return (weight, stable, held_seconds) from the stabilized row.

        Reads the latest `stabilized_values` row for this prefix's weight
        topic with `triggered_at <= window_end` — i.e. the row
        StabilizedValueRecorder wrote on THIS pulse (the read delay in the
        handler ensures it has landed). Returns None if there's no row yet
        or the logged weight is missing / non-positive.
        """
        sql = (
            f"SELECT value, stable, stable_seconds "
            f"FROM {self._stabilized_table} "
            f"WHERE topic_prefix = %s "
            f"  AND topic = %s "
            f"  AND triggered_at <= %s "
            f"ORDER BY id DESC LIMIT 1"
        )
        params = (self._topic_prefix, self.TOPIC_WEIGHT, window_end)
        rows = await pg_ctx.query_all(sql, params)
        if not rows:
            return None
        value, stable, held = rows[0]
        if value is None or isinstance(value, bool):
            return None
        try:
            w = float(value)
        except (TypeError, ValueError):
            return None
        if w <= 0:
            return None
        return (w, bool(stable), float(held) if held is not None else 0.0)
