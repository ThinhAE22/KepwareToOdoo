"""Harvest Larvae & Frass (HLF) depalletize — staged stage handlers + run state.

3-stage shape: the per-pallet close runs all three stages sequentially
for one pallet. Was originally 4 stages + a gate before the 2026-05-12
collapse; the old stage_hlf_active + stage_rfid_and_weight folded into
stage_trigger, and the old stage_wo_done + stage_close folded into
stage_done; stage_next_transfer was added for downstream picking
validation. Stage NAMES still echo the PLC pulse names they used to be
wired to (qbDepalletizeTrigger / qbDepalletizeDone / qbNextTransfer)
but the workflow no longer fires on those pulses individually — see
"Used by" below.

Stage handlers in firing order:

    stage_trigger        steps 1, 6, 2-5    -> find MO, qty_producing,
                                                find lot by RFID,
                                                set weight_end on lot,
                                                bind rearing-pallet raw move
    stage_done           steps 7-8, 9-11    -> start + finish WO,
                                                create + bind EP lot,
                                                mark_done on the MO
    stage_next_transfer  steps 12-13        -> find downstream pickings,
                                                button_validate each

Each stage returns True on success / False on failure, and is
resume-friendly (reads current state and skips already-done work).

State lifecycle: HLFRunState.mo_id is set by stage_trigger and kept
across the 3 stages of one cycle. run_depalletize_HLF_sequence creates a
fresh HLFRunState per call, so every qbNextTransfer pulse closes one MO
(qty=1) with isolated state — there is no cross-pulse carry-over and no
backorder chain (single-MO model since 2026-06-17). The active level
topic (ibDepalletizeActivateWS) is audit-only — not consumed here.

Used by:
  - run_depalletize_HLF_sequence (../depalletize_HLF/
    depalletize_HLF_sequence.py) — calls all 3 stages sequentially for
    ONE MO. This is what DepalletizeHLFWorkflow invokes on each rising
    edge of qbNextTransfer (per-pulse close since 2026-05-19).
  - claude_test/test_depalletize_HLF_staged.py — unit-style test that
    exercises the 3 stage functions directly, bypassing the workflow
    trigger path.
"""

from dataclasses import dataclass, field

import httpx
import structlog

from output_adapter.odoo_routers.depalletize_HLF.depalletize_HLF_functions import (
    DepalletizingSequence,
)

logger = structlog.get_logger()


PRODUCT_HLF = "Harvest - larvae & frass"
PRODUCT_RAW_PALLET = "Rearing pallet production"
PRODUCT_PALLET = "Pallet"


@dataclass
class HLFRunState:
    """Per-run state carried across stage handlers.

    Populated incrementally:
      stage_trigger        -> mo_id, mo_name, wo_id, rfid_lot_id,
                              raw_move_id, rfid_name
      stage_done           -> bp_move_id (Pallet by-product binding)
      stage_next_transfer  -> pickings_validated

    `tag` is a short variant id used as the prefix for log event names
    (e.g. "hlf" -> "hlf_staged_lot_found", "harvest" -> "harvest_staged_lot_found").
    Set by stage_trigger from its `tag` kwarg; defaults to "harvest" so
    state instances created outside a stage_trigger call still log
    sensibly.

    The workflow class holds one of these per active station and swaps
    it out for a fresh instance after stage_next_transfer succeeds
    (end of cycle).
    """
    mo_id: int | None = None
    mo_name: str | None = None
    wo_id: int | None = None
    rfid_lot_id: int | None = None
    raw_move_id: int | None = None
    bp_move_id: int | None = None
    rfid_name: str | None = None
    pickings_validated: list[int] = field(default_factory=list)
    tag: str = "harvest"

    def is_active(self) -> bool:
        return self.mo_id is not None


# --------------------------- shared helpers ---------------------------------


async def _read_workorder_state(
    client: httpx.AsyncClient, state: HLFRunState, wo_id: int
) -> str | None:
    response = await client.post(
        "/mrp.workorder/read",
        json={"ids": [wo_id], "fields": ["state"]},
    )
    if response.status_code != 200:
        logger.error(
            f"{state.tag}_staged_read_wo_state_failed",
            wo_id=wo_id, body=response.text,
        )
        return None
    rows = response.json()
    return rows[0]["state"] if rows else None


def _empty_pallet_name(rfid_name: str, mo_id: int) -> str:
    base = (
        rfid_name.removeprefix("RP-")
        if rfid_name.startswith("RP-")
        else rfid_name
    )
    return f"EP-{base}-mo{mo_id}"


# --------------------------- stage handlers ---------------------------------


async def stage_trigger(
    client: httpx.AsyncClient,
    state: HLFRunState,
    rfid_name: str,
    weight_end: float,
    count: int = 1,
    mo_id_arg: int | None = None,
    product_name: str = PRODUCT_HLF,
    raw_pallet_name: str = PRODUCT_RAW_PALLET,
    tag: str = "harvest",
) -> bool:
    """Stage 1 — fired by `qbDepalletizeTrigger` rising-edge pulse.

    Combines former stage_hlf_active + stage_rfid_and_weight:
      - Find a confirmed/in-progress harvest MO of `product_name`
        (optionally pinned by mo_id_arg).
      - Set qty_producing = count.
      - Resolve the staged RFID to a stock.lot.
      - Write weight_end onto the lot.
      - Bind the lot to the MO's `raw_pallet_name` raw move.

    `product_name` + `raw_pallet_name` default to the HLF pair so existing
    callers may override them.

    `tag` is the short variant id used as the prefix for log event names
    (e.g. "hlf"). Stamped onto `state` so stage_done +
    stage_next_transfer use the same prefix.

    Refuses to fire if state is already active (multi-RFID-per-MO is not
    yet wired — one press = one rearing pallet bound to one MO). The
    workflow class swaps in a fresh state after stage_next_transfer.
    """
    state.tag = tag
    if state.is_active():
        logger.warning(
            f"{state.tag}_staged_trigger_already_active",
            mo_id=state.mo_id,
            note="press done + next_transfer to close the current cycle first",
        )
        return False

    # --- Step 1: find MO ---
    mos = await DepalletizingSequence.find_harvest_mo(
        client, product_name=product_name, mo_id=mo_id_arg,
    )
    if not mos:
        logger.warning(
            f"{state.tag}_staged_no_mo_found",
            product_name=product_name, mo_id=mo_id_arg,
        )
        return False
    if mo_id_arg is not None and mo_id_arg not in mos:
        logger.warning(
            f"{state.tag}_staged_pinned_mo_filtered_out",
            mo_id=mo_id_arg, returned_ids=list(mos),
        )
        return False
    if mo_id_arg is None:
        mo_id, info = next(iter(mos.items()))
    else:
        mo_id, info = mo_id_arg, mos[mo_id_arg]
    wo_ids = info.get("workorder_ids") or []
    if not wo_ids:
        logger.warning(f"{state.tag}_staged_no_workorder", mo_id=mo_id)
        return False
    state.mo_id = mo_id
    state.mo_name = info.get("display_name")
    state.wo_id = wo_ids[0]
    logger.info(
        f"{state.tag}_staged_mo_selected",
        mo_id=mo_id, mo_name=state.mo_name, wo_id=state.wo_id, count=count,
    )

    # --- Step 6: set qty_producing ---
    if not await DepalletizingSequence.set_qty_producing(
        client, mo_id, float(count)
    ):
        return False

    # --- Step 2: find lot by RFID ---
    lot = await DepalletizingSequence.find_lot_by_name(client, rfid_name)
    if lot is None:
        logger.error(f"{state.tag}_staged_no_lot_for_rfid", rfid_name=rfid_name)
        return False
    state.rfid_lot_id = lot["id"]
    state.rfid_name = rfid_name
    logger.info(
        f"{state.tag}_staged_lot_found",
        lot_id=state.rfid_lot_id, name=lot["name"],
    )

    # --- Step 3: write weight_end ---
    if not await DepalletizingSequence.set_weight_end(
        client, state.rfid_lot_id, weight_end
    ):
        return False

    # --- Step 4: find raw pallet move ---
    raw_move_id, raw_existing = (
        await DepalletizingSequence.find_raw_pallet_move(
            client, state.mo_id, product_name=raw_pallet_name,
        )
    )
    if raw_move_id is None:
        return False
    state.raw_move_id = raw_move_id

    # --- Step 5: bind lot to raw move ---
    if raw_existing:
        logger.info(
            f"{state.tag}_staged_trigger_raw_already_bound",
            raw_move_id=raw_move_id, existing_lot_ids=raw_existing,
        )
        return True
    return await DepalletizingSequence.bind_raw_pallet_lot(
        client, raw_move_id, state.rfid_lot_id
    )


async def stage_done(
    client: httpx.AsyncClient, state: HLFRunState
) -> bool:
    """Stage 2 — fired by `qbDepalletizeDone` rising-edge pulse.

    Combines former stage_wo_done + stage_close:
      - Start + finish the (single) workorder. Resume-friendly: skips
        already-started/finished WOs.
      - Locate the Pallet by-product finished move.
      - Mint + bind an empty-pallet lot (EP-<rfid>-mo<id>). Pallet is
        lot-tracked, so this is required before mark_done — without it
        Odoo errors with "supply a Lot/Serial Number for product: Pallet".
      - mark_done on the MO.
    """
    if not state.is_active() or state.wo_id is None:
        logger.warning(
            f"{state.tag}_staged_done_no_state",
            mo_id=state.mo_id, wo_id=state.wo_id,
        )
        return False

    # --- Steps 7-8: WO start + finish (resume-friendly) ---
    wo_state = await _read_workorder_state(client, state, state.wo_id)
    if wo_state == "done":
        logger.info(f"{state.tag}_staged_wo_skipped_done", wo_id=state.wo_id)
    else:
        if wo_state != "progress":
            if not await DepalletizingSequence.start_workorder(
                client, state.wo_id
            ):
                return False
        else:
            logger.info(
                f"{state.tag}_staged_wo_start_skipped_in_progress",
                wo_id=state.wo_id,
            )
        if not await DepalletizingSequence.finish_workorder(
            client, state.wo_id
        ):
            return False

    # --- Step 9: find Pallet by-product move ---
    if state.rfid_name is None:
        logger.warning(
            f"{state.tag}_staged_done_missing_rfid_name", mo_id=state.mo_id,
        )
        return False
    bp_move_id, bp_existing = (
        await DepalletizingSequence.find_pallet_byproduct_move(
            client, state.mo_id, product_name=PRODUCT_PALLET,
        )
    )
    if bp_move_id is None:
        return False
    state.bp_move_id = bp_move_id

    # --- Step 10: create + bind EP lot (idempotent) ---
    if bp_existing:
        logger.info(
            f"{state.tag}_staged_ep_skipped_already_bound",
            bp_move_id=bp_move_id, existing=bp_existing,
        )
    else:
        ep_name = _empty_pallet_name(state.rfid_name, state.mo_id)
        new_lot_id = (
            await DepalletizingSequence.create_and_bind_empty_pallet_lot(
                client, bp_move_id, ep_name,
            )
        )
        if new_lot_id is None:
            return False

    # --- Step 11: mark_done ---
    return await DepalletizingSequence.mark_done(client, [state.mo_id])


async def stage_next_transfer(
    client: httpx.AsyncClient, state: HLFRunState
) -> bool:
    """Stage 3 — fired by `qbNextTransfer` rising-edge pulse.

    Finds and validates the downstream stock.picking(s) created by the
    MO's finished moves. This advances the inventory chain past the depal
    station — without it, downstream pickings sit in `assigned` /
    `confirmed` state waiting for a manual Validate click in Odoo.

    Returns True on:
      - Successful validation of every pending picking, OR
      - No pending pickings found (chain may not be configured, or the
        operator already validated manually in Odoo — both fine).

    Returns False only if a found picking failed to validate. The
    workflow class clears state on True return.
    """
    if not state.is_active() or state.mo_name is None:
        logger.warning(
            f"{state.tag}_staged_next_transfer_no_state",
            mo_id=state.mo_id, mo_name=state.mo_name,
        )
        return False

    pickings = await DepalletizingSequence.find_downstream_pickings(
        client, state.mo_name
    )
    if not pickings:
        logger.info(
            f"{state.tag}_staged_next_transfer_no_pickings",
            mo_id=state.mo_id, mo_name=state.mo_name,
            note="no validate-able pickings found; cycle complete",
        )
        return True

    validated_ids: list[int] = []
    for picking in pickings:
        pid = picking["id"]
        if not await DepalletizingSequence.validate_picking(client, pid):
            logger.error(
                f"{state.tag}_staged_next_transfer_picking_failed",
                picking_id=pid, name=picking.get("name"),
            )
            return False
        validated_ids.append(pid)

    state.pickings_validated = validated_ids
    logger.info(
        f"{state.tag}_staged_next_transfer_done",
        count=len(validated_ids), picking_ids=validated_ids,
    )
    return True
