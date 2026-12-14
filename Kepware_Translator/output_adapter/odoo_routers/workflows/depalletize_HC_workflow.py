"""Depalletize HC workflow — WS-session-bracketed Combined Harvest close.

Reworked 2026-07-21 (see docs/hc-batch-divider-idea.md, now resolved). HC no
longer runs a 7-pulse in-memory state machine. Instead it mirrors palletize:
log everything continuously (the PostgresRouter HC recorders), and close the
single "Combined harvest" MO on the WS session bracket. The Odoo side stays
ONE MO with 5 workorders.

The only trigger is the session bracket `active/pv/value`
(PLC `ibDepalletizeActivateWS`):

  - RISING edge  = session start. Pin the MO (`stage_hc_active`: assign raw
                   materials, set qty_producing=1), then request T-ONE for
                   ALL of the MO's inbound transfers up front via the
                   dedicated `depalletize_HC_tone.request_tone_pull_in` (the
                   inverse of palletize's send-away tail). Stash mo_id + wo_ids
                   on HCRunState and stamp the session start timestamp. No
                   workorder work yet; a T-ONE failure warns but keeps the
                   session open.
  - FALLING edge = session end. Resolve the session's (RFID, weight) pairs —
                   one per qbBatchDone rising edge, latest-wins within each
                   batch's sub-window: the RFID from the `depalletize_hc`
                   change-log, the settled weight from `stabilized_values` —
                   then run `run_depalletize_HC_sequence` to bind ALL those
                   rearing-pallet lots, stamp each lot's weight_end, and close
                   the MO (WO1 -> binds+weights -> WO2-5 -> by-product lots ->
                   mark_done). Clear state.

Every other HC tag (rfid, count, next_transfer, trigger, done, thermal_drying,
the qb*Done stage pulses, batch_done) is AUDIT-ONLY — logged to
`depalletize_hc` / `depalletize_hc_batch` by the recorders, never dispatched to
Odoo here. batch_done is read back at close time as the batch divider. The raw
continuous `weight` topic is likewise audit-only in `depalletize_hc`; the
weight that reaches Odoo is the per-batch SETTLED value from `stabilized_values`
(written by StabilizedValueRecorder on each qbBatchDone), read back at close.

Requires a PostgresDispatchContext (like palletize/HLF) to read the RFIDs
back — OdooRouter builds it from the wired PostgresRouter. If Postgres is
disabled the falling-edge close logs `hc_no_pg_ctx` and aborts.

Multi-station: each instance owns a unique `topic_prefix`. Concurrency is
serialized by OdooRouter; `_busy` guards the per-instance state object.

Scope: server-side execution only. MO/lot results stay in this object's
memory; there is no write-back path to the HMI.
"""

from collections.abc import Awaitable, Callable
from datetime import datetime

import httpx
import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import DispatchContext
from output_adapter.adapters.postgres_adapter import PostgresDispatchContext
from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_sequence import (
    run_depalletize_HC_sequence,
)
from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_tone import (
    request_tone_pull_in,
)
from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_staged import (
    HCRunState,
    PRODUCT_HC,
    PRODUCT_RAW_PALLET,
    stage_hc_active,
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


class DepalletizeHCWorkflow:
    """WS-session-bracketed Combined Harvest depalletize orchestration."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/depalletize_HC",
        product_name: str = PRODUCT_HC,
        raw_pallet_name: str = PRODUCT_RAW_PALLET,
        change_log_table: str = "depalletize_hc",
        batch_log_table: str = "depalletize_hc_batch",
        stabilized_table: str = "stabilized_values",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._product_name = product_name
        self._raw_pallet_name = raw_pallet_name
        self._change_log_table = change_log_table
        self._batch_log_table = batch_log_table
        self._stabilized_table = stabilized_table
        self._state = HCRunState()
        self._busy: bool = False
        # Set on the rising edge; bounds the lower edge of the RFID read at
        # the falling edge. None between sessions.
        self._session_start_ts: datetime | None = None

        self.TOPIC_ACTIVE     = f"{topic_prefix}/active/pv/value"
        self.TOPIC_RFID       = f"{topic_prefix}/rfid/pv/value"
        self.TOPIC_BATCH_DONE = f"{topic_prefix}/batch_done/cmd/value"
        # Settled weight per batch — the row StabilizedValueRecorder wrote on
        # each qbBatchDone rising edge (same topic key it uses).
        self.TOPIC_WEIGHT     = f"{topic_prefix}/weight/pv/value"

    @property
    def triggers(self) -> dict[str, StepHandler]:
        return {self.TOPIC_ACTIVE: self._handle_active}

    async def _handle_active(
        self,
        client: httpx.AsyncClient,
        point: UNSDataPoint,
        context: DispatchContext,
        pg_ctx: PostgresDispatchContext | None = None,
    ) -> None:
        if point.value is False:
            await self._close_session(client, point, pg_ctx)
            return
        if not _rising_edge_bool(point, context.previous):
            return
        await self._open_session(client, point)

    # ------------------------- session start --------------------------

    async def _open_session(
        self, client: httpx.AsyncClient, point: UNSDataPoint
    ) -> None:
        if self._state.is_active():
            logger.warning(
                "hc_active_already_running",
                product=self._product_name, mo_id=self._state.mo_id,
            )
            return
        if self._busy:
            logger.warning("hc_busy_skipping_open", product=self._product_name)
            return

        self._busy = True
        try:
            ok = await stage_hc_active(client, self._state)
            # Request T-ONE to pull ALL the session's inbound loads to the
            # station up front, on this rising edge. Separate concern from
            # pinning the MO (see depalletize_HC_tone). A T-ONE failure does
            # NOT abort the session — the operator still depalletizes and the
            # falling edge still closes; we only warn.
            tone_ok = (
                await request_tone_pull_in(client, self._state.mo_id)
                if ok and self._state.is_active()
                else False
            )
        except Exception as exc:  # noqa: BLE001 — log + swallow, wait for re-cycle
            logger.error(
                "hc_open_session_exception",
                product=self._product_name, error=str(exc),
            )
            self._state = HCRunState()
            return
        finally:
            self._busy = False

        if ok and self._state.is_active():
            self._session_start_ts = point.timestamp
            logger.info(
                "hc_session_opened",
                product=self._product_name,
                mo_id=self._state.mo_id,
                wo_ids=self._state.wo_ids,
                tone_requested=tone_ok,
                session_start=point.timestamp.isoformat(),
            )
            if not tone_ok:
                logger.warning(
                    "hc_tone_pull_in_incomplete",
                    product=self._product_name,
                    mo_id=self._state.mo_id,
                    note="one or more T-ONE requests failed; session still "
                         "open, close will proceed on the falling edge",
                )
        else:
            logger.error(
                "hc_session_open_failed", product=self._product_name
            )
            self._state = HCRunState()

    # -------------------------- session end ---------------------------

    async def _close_session(
        self,
        client: httpx.AsyncClient,
        point: UNSDataPoint,
        pg_ctx: PostgresDispatchContext | None,
    ) -> None:
        if not self._state.is_active():
            # No pinned session — e.g. falling edge after a restart, or the
            # rising edge never resolved an MO. Nothing to close.
            logger.info("hc_no_active_session", product=self._product_name)
            self._reset()
            return
        if self._busy:
            logger.warning("hc_busy_skipping_close", product=self._product_name)
            return
        if pg_ctx is None:
            logger.error(
                "hc_no_pg_ctx",
                product=self._product_name,
                note="Postgres router not wired; cannot read session RFIDs",
            )
            self._reset()
            return

        window_start = self._session_start_ts or datetime.min.replace(
            tzinfo=point.timestamp.tzinfo
        )
        window_end = point.timestamp
        batches = await self._fetch_session_batches_from_pg(
            pg_ctx, window_start, window_end
        )
        if not batches:
            logger.warning(
                "hc_no_batches_in_session",
                product=self._product_name,
                mo_id=self._state.mo_id,
                window_start=window_start.isoformat(),
                window_end=window_end.isoformat(),
                note="no qbBatchDone pulses (or no staged RFID) in the "
                     "session window — nothing to close",
            )
            self._reset()
            return

        logger.info(
            "hc_close_session",
            product=self._product_name,
            mo_id=self._state.mo_id,
            rfids=[rfid for rfid, _ in batches],
            weights=[weight for _, weight in batches],
            batch_count=len(batches),
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
        )

        mo_id = self._state.mo_id
        wo_ids = self._state.wo_ids
        self._busy = True
        try:
            ok = await run_depalletize_HC_sequence(
                client,
                mo_id=mo_id,
                wo_ids=wo_ids,
                rfid_weights=batches,
                raw_pallet_name=self._raw_pallet_name,
            )
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "hc_close_session_exception",
                product=self._product_name, mo_id=mo_id, error=str(exc),
            )
            self._reset()
            return
        finally:
            self._busy = False

        if ok:
            logger.info(
                "hc_complete",
                product=self._product_name, mo_id=mo_id,
                batch_count=len(batches),
            )
        else:
            logger.error(
                "hc_aborted_mid_sequence",
                product=self._product_name, mo_id=mo_id,
            )
        self._reset()

    # --------------------------- helpers ------------------------------

    def _reset(self) -> None:
        self._state = HCRunState()
        self._session_start_ts = None

    async def _fetch_session_batches_from_pg(
        self,
        pg_ctx: PostgresDispatchContext,
        window_start: datetime,
        window_end: datetime,
    ) -> list[tuple[str, float | None]]:
        """Return one (rfid, weight) pair per qbBatchDone, in batch order.

        qbBatchDone is the batch divider: each rising edge closes off one
        rearing pallet. For each divider we take, within that batch's
        sub-window `(prev_divider, this_divider]`:

          - the LATEST staged RFID from the depal change-log — so an operator
            typo-correction within a batch (RFID=A then A2) resolves to A2,
            exactly like palletize's latest-wins rule.
          - the LATEST stabilized weight from `stabilized_values` — the row
            StabilizedValueRecorder wrote on THIS qbBatchDone edge
            (`triggered_at` == the divider timestamp). None if absent or
            non-positive; the close then leaves that lot's weight_end unset.

        A batch with no RFID is dropped (warned); a batch with an RFID but no
        weight is kept with weight=None.
        """
        batch_sql = (
            f"SELECT timestamp FROM {self._batch_log_table} "
            f"WHERE topic_prefix = %s AND topic = %s "
            f"  AND value::text = 'true' "
            f"  AND timestamp > %s AND timestamp <= %s "
            f"ORDER BY id"
        )
        batch_rows = await pg_ctx.query_all(
            batch_sql,
            (self._topic_prefix, self.TOPIC_BATCH_DONE, window_start, window_end),
        )
        batch_ts = [r[0] for r in batch_rows]
        if not batch_ts:
            return []

        rfid_sql = (
            f"SELECT timestamp, value FROM {self._change_log_table} "
            f"WHERE topic_prefix = %s AND topic = %s "
            f"  AND timestamp > %s AND timestamp <= %s "
            f"ORDER BY id"
        )
        rfid_rows = await pg_ctx.query_all(
            rfid_sql,
            (self._topic_prefix, self.TOPIC_RFID, window_start, window_end),
        )

        # Settled weight per batch — keyed on the recorder's triggered_at,
        # which equals the qbBatchDone divider timestamp.
        weight_sql = (
            f"SELECT triggered_at, value FROM {self._stabilized_table} "
            f"WHERE topic_prefix = %s AND topic = %s "
            f"  AND triggered_at > %s AND triggered_at <= %s "
            f"ORDER BY id"
        )
        weight_rows = await pg_ctx.query_all(
            weight_sql,
            (self._topic_prefix, self.TOPIC_WEIGHT, window_start, window_end),
        )

        batches: list[tuple[str, float | None]] = []
        prev = window_start
        for ts in batch_ts:
            latest_rfid: str | None = None
            for (r_ts, value) in rfid_rows:
                if value in (None, ""):
                    continue
                if prev < r_ts <= ts:
                    latest_rfid = str(value).strip() or None
            latest_weight: float | None = None
            for (w_ts, w_val) in weight_rows:
                if prev < w_ts <= ts:
                    latest_weight = self._coerce_weight(w_val)
            if latest_rfid:
                batches.append((latest_rfid, latest_weight))
            else:
                logger.warning(
                    "hc_batch_no_rfid",
                    product=self._product_name,
                    batch_ts=ts.isoformat(),
                    note="qbBatchDone with no staged RFID in its sub-window",
                )
            prev = ts
        return batches

    @staticmethod
    def _coerce_weight(value: object) -> float | None:
        """Positive float from a stabilized_values row, else None."""
        if value is None or isinstance(value, bool):
            return None
        try:
            w = float(value)
        except (TypeError, ValueError):
            return None
        return w if w > 0 else None
