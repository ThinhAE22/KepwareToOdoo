"""Depalletize HLF workflow — rising-edge on `qbNextTransfer`, one pallet per pulse.

Mirrors `PalletizeWorkflow`'s per-pulse model. The 3-stage HLF close
(bind raw lot → finish WO + EP lot → validate downstream picking)
runs atomically for ONE pallet per rising edge of `qbNextTransfer`.

Phase 1 — Continuous (handled by PostgresRouter recorders):
    DepalletizeHLFChangeRecorder appends every value change on the 7
    HLF topics to `depalletize_hlf_changes` (RFID, weight, count,
    trigger, done, next_transfer, active). That table is the source
    of truth for the per-pulse handler.

Phase 2 — Per-pulse close (this workflow):
    On rising edge of TOPIC_NEXT_TRANSFER, query the change-log for
    RFID and weight rows that arrived between the PREVIOUS
    next_transfer pulse and this one. Take the LATEST rfid and LATEST
    weight by table `id` — one pallet's worth of data. Resolve the
    confirmed MO via `find_produce_product_order` and run
    `run_depalletize_HLF_sequence` to run all 3 HLF stages atomically
    for that ONE MO. One pulse = one MO (qty=1); there is no backorder
    chain (single-MO model since 2026-06-17).

Operator UX:
    Per-pallet: operator stages RFID + weight for one pallet, performs
    the physical depal + transfer, presses qbNextTransfer once. One
    pulse = one MO close. Immediate feedback (Odoo confirm or error)
    instead of an end-of-shift batch.

    `ibDepalletizeActivateWS` is no longer consumed by the workflow.
    It remains as an audit-only level (still recorded by the change-log).

Multi-station: each instance owns a unique `topic_prefix`. To run a
second HLF station, append another DepalletizeHLFWorkflow call to
OdooRouter's default workflow list with a different prefix.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

import httpx
import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import DispatchContext
from output_adapter.adapters.postgres_adapter import PostgresDispatchContext
from output_adapter.odoo_routers.depalletize_HLF.depalletize_HLF_sequence import (
    run_depalletize_HLF_sequence,
)
from output_adapter.odoo_routers.depalletize_HLF.depalletize_HLF_staged import (
    PRODUCT_HLF,
    PRODUCT_RAW_PALLET,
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


class DepalletizeHLFWorkflow:
    """Per-pulse harvest-depalletize orchestration, parameterized per station.

    Serves HLF (Harvest - larvae & frass) — the
    3-stage shape (bind raw lot → finish WO + EP lot → validate downstream
    picking). Each instance picks its Odoo BOM via `product_name` +
    `raw_pallet_name` and its change-log via `change_log_table`.
    """

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/depalletize_HLF",
        product_name: str = PRODUCT_HLF,
        raw_pallet_name: str = PRODUCT_RAW_PALLET,
        change_log_table: str = "depalletize_hlf_changes",
        tag: str = "harvest",
        stabilized_table: str = "stabilized_values",
        stabilized_read_delay_s: float = 1.0,
    ) -> None:
        self._topic_prefix = topic_prefix
        self._product_name = product_name
        self._raw_pallet_name = raw_pallet_name
        self._change_log_table = change_log_table
        # Weight comes from the stabilized_values table written by
        # StabilizedValueRecorder on this same qbNextTransfer pulse; the
        # read delay lets that write land first (Option B). See palletize.
        self._stabilized_table = stabilized_table
        self._stabilized_read_delay_s = stabilized_read_delay_s
        # Short variant id used as the prefix for log event names so
        # logs are greppable per variant (e.g. hlf_complete).
        self._tag = tag
        self._busy: bool = False
        # Boundary of the previous pulse — None on startup. First
        # rising edge bootstraps this via a change-log query for the
        # most recent prior next_transfer=True event for this prefix.
        self._last_close_ts: datetime | None = None

        self.TOPIC_ACTIVE         = f"{topic_prefix}/active/pv/value"
        self.TOPIC_RFID           = f"{topic_prefix}/rfid/pv/value"
        self.TOPIC_WEIGHT         = f"{topic_prefix}/weight/pv/value"
        self.TOPIC_NEXT_TRANSFER  = f"{topic_prefix}/next_transfer/cmd/value"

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
        # pulse is ignored.
        if not _rising_edge_bool(point, context.previous):
            return

        if self._busy:
            logger.warning(
                f"{self._tag}_busy_skipping_close",
                product=self._product_name,
                note="previous pulse's Odoo close still in flight",
            )
            return

        if pg_ctx is None:
            logger.error(
                f"{self._tag}_no_pg_ctx",
                product=self._product_name,
                note="Postgres router not wired; cannot derive pallet data",
            )
            return

        window_end = point.timestamp
        window_start = await self._resolve_window_start(pg_ctx, window_end)

        # Let StabilizedValueRecorder write THIS pulse's stabilized_values
        # row before we read it back (Option B). Same parallel-adapter race
        # as palletize; the delay yields so the recorder's write lands first.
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
                f"{self._tag}_no_data_since_last_pulse",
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
            f"{self._tag}_close_pulse",
            product=self._product_name,
            rfid=rfid,
            weight=weight,
            weight_stable=weight_stable,
            weight_held_s=weight_held_s,
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
        )

        # Find the MO for this pallet. Uses palletize's
        # find_produce_product_order — it works for any product_id by
        # name (HLF). One pulse = one MO (qty=1); close the
        # first confirmed MO, no backorder chain.
        mos = await PalletizingSequence.find_produce_product_order(
            client, product_name=self._product_name,
        )
        if not mos:
            logger.warning(
                f"{self._tag}_no_mo_found", product=self._product_name,
            )
            self._last_close_ts = window_end
            return
        mo_id, _info = next(iter(mos.items()))

        self._busy = True
        try:
            ok = await run_depalletize_HLF_sequence(
                rfid_name=rfid,
                weight=weight,
                mo_id=mo_id,
                client=client,
                product_name=self._product_name,
                raw_pallet_name=self._raw_pallet_name,
                tag=self._tag,
            )
        finally:
            self._busy = False

        self._last_close_ts = window_end

        if ok:
            logger.info(
                f"{self._tag}_complete",
                product=self._product_name,
                mo_id=mo_id,
                rfid=rfid,
                weight=weight,
            )
        else:
            logger.error(
                f"{self._tag}_aborted_mid_sequence",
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
          1. `self._last_close_ts` if set.
          2. The most recent prior `next_transfer=True` event for this prefix.
          3. `datetime.min` with tzinfo (very first pulse ever).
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
                f"{self._tag}_window_start_from_pg",
                product=self._product_name,
                prior_pulse=prior.isoformat() if prior else None,
            )
            return prior

        logger.warning(
            f"{self._tag}_window_start_unbounded",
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
        """Return the LATEST rfid (by table id) in `(window_start, window_end]`.

        RFID is staged before the pulse, so it's already in the change-log
        (no race — unlike the weight). None if no usable rfid row exists.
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
        topic with `triggered_at <= window_end` — the row
        StabilizedValueRecorder wrote on THIS pulse (the read delay in the
        handler ensures it has landed). None if no row yet or the logged
        weight is missing / non-positive.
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
