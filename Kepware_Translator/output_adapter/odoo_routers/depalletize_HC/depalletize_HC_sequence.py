"""Harvest Combined (HC) depalletize — one-shot session close.

Runs the whole 5-workorder "Combined harvest" MO to completion in a single
pass, fired on the FALLING edge of the WS session bracket
(`ibDepalletizeActivateWS`) by DepalletizeHCWorkflow. This replaces the old
7-pulse in-memory state machine: the operator's per-stage HMI presses are now
audit-only log rows, and the whole MO closes once when the session ends.

Sourced from Postgres like palletize/HLF — the caller resolves the session's
RFIDs out of the `depalletize_hc` change-log (one per qbBatchDone) and hands
them in as `rfid_names`. A session consumes N rearing pallets, so ALL N lots
are bound to the MO's single rearing-pallet raw move (see
`bind_lots_to_move`).

Step order mirrors the retired staged handlers (depalletize_HC_staged.py),
reusing its shared helpers and the DepalletizingHCSequence REST primitives:

    WO1 (disassemble)
    -> bind ALL session RFID lots to the "Rearing pallet production" raw move
       + stamp each lot's weight_end with that batch's stabilized weight
    WO2 (thermal drying)
    WO3 (press & extract)
    -> Protein-meal by-product lot (PM-<rfid>-mo<id>) create + bind
    -> empty-pallet by-product lot (EP-<rfid>-mo<id>) create + bind
    WO4 (filter)
    WO5 (frass treatment)
    -> mark_done

Abort-on-first-failure, no rollback (same contract as palletize/HLF): a failed
close can leave the MO mid-sequence. Each `_run_workorder` is resume-safe
(skips already-done / already-started WOs), and the by-product binds skip when
a lot is already present, so re-cycling the WS `active` level after a partial
failure re-runs cleanly.

NOTE: per-pallet `weight_end` IS written to Odoo as of 2026-07-24. The caller
resolves one stabilized weight per batch (from `stabilized_values`, gated on
qbBatchDone) alongside each RFID and passes them in as (rfid, weight) pairs;
this stamps `weight_end` on each bound rearing-pallet lot (mirrors HLF). The
write is best-effort — a failure is logged but does NOT abort the MO close (HC
treats weight as non-blocking). The MO itself still carries no weight field.

OPEN (Odoo model, flagged in the plan): by-product multiplicity — this creates
ONE Protein-meal + ONE empty-pallet lot per MO regardless of N pallets. If the
plant produces N empty pallets, this needs a per-pallet lot loop.
"""

import httpx
import structlog

from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_functions import (
    DepalletizingHCSequence,
)
from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_staged import (
    PRODUCT_PALLET,
    PRODUCT_PROTEIN_MEAL,
    PRODUCT_RAW_PALLET,
    _byproduct_lot_name,
    _read_move_lot_ids,
    _resolve_product_id,
    _run_workorder,
)

logger = structlog.get_logger()


async def run_depalletize_HC_sequence(
    client: httpx.AsyncClient,
    mo_id: int,
    wo_ids: list[int],
    rfid_weights: list[tuple[str, float | None]],
    *,
    raw_pallet_name: str = PRODUCT_RAW_PALLET,
) -> bool:
    """Close one "Combined harvest" MO in a single pass. True on full success.

    `rfid_weights` is one (rfid, stabilized_weight) pair per batch consumed in
    the session (one per qbBatchDone). Each lot's `weight_end` is stamped from
    its pair's weight when present (>0); the weight stamp is best-effort and
    never aborts the close.
    """
    if not rfid_weights:
        logger.error("hc_seq_no_rfids", mo_id=mo_id)
        return False
    rfid_names = [rfid for rfid, _ in rfid_weights]

    # Re-verify the MO is still closeable at close time. It was pinned on the
    # rising edge; between then and the WS falling edge it could have been
    # cancelled / marked done (find_combined_harvest_mo filters to
    # confirmed/progress/to_close). Refresh wo_ids from the live MO too, in
    # case they changed. Guards the "bound to a cancelled MO's move" case.
    mos = await DepalletizingHCSequence.find_combined_harvest_mo(
        client, mo_id=mo_id
    )
    info = mos.get(mo_id)
    if info is None:
        logger.error(
            "hc_seq_mo_not_closeable",
            mo_id=mo_id,
            note="MO no longer confirmed/progress/to_close (cancelled or "
                 "done?) — skipping close",
        )
        return False
    fresh_wos = info.get("workorder_ids") or []
    if len(fresh_wos) >= 5:
        wo_ids = fresh_wos[:5]
    if len(wo_ids) < 5:
        logger.error("hc_seq_insufficient_wos", mo_id=mo_id, wo_ids=wo_ids)
        return False

    # --- WO1: disassemble --------------------------------------------------
    if not await _run_workorder(client, wo_ids[0], "wo1"):
        return False

    # --- Bind all session RFID lots to the rearing-pallet raw move ---------
    raw_move_id, raw_existing = (
        await DepalletizingHCSequence.find_raw_pallet_move(
            client, mo_id, product_name=raw_pallet_name,
        )
    )
    if raw_move_id is None:
        return False
    if raw_existing:
        logger.info(
            "hc_seq_raw_already_bound",
            raw_move_id=raw_move_id, existing_lot_ids=raw_existing,
        )
    else:
        lot_ids: list[int] = []
        for rfid, weight in rfid_weights:
            # Product-scoped: serials collide across products in this Odoo
            # (e.g. '00013' is both a Pallet and a Rearing pallet production
            # lot), and binding a wrong-product lot fails with "linked to
            # another product". Resolve strictly to the raw product.
            lot = await DepalletizingHCSequence.find_lot_by_name_for_product(
                client, rfid, raw_pallet_name
            )
            if lot is None:
                logger.error(
                    "hc_seq_no_lot_for_rfid",
                    rfid=rfid, product=raw_pallet_name, mo_id=mo_id,
                    note="no lot with this serial under the raw product — "
                         "check the RFID / that the rearing-pallet lot exists",
                )
                return False
            lot_ids.append(lot["id"])
            # Stamp this batch's stabilized weight onto the lot's weight_end
            # (mirrors HLF). Best-effort: skip when absent/non-positive, and a
            # failed write only warns — it does not abort the close. Written
            # before the move bind, so a resumed close (which skips the bind
            # once lots are present) re-stamps naturally if the bind failed.
            if weight is not None and weight > 0:
                if not await DepalletizingHCSequence.set_weight_end(
                    client, lot["id"], weight
                ):
                    logger.warning(
                        "hc_seq_weight_end_skipped",
                        rfid=rfid, lot_id=lot["id"], weight=weight, mo_id=mo_id,
                        note="weight_end write failed; continuing the close",
                    )
            else:
                logger.info(
                    "hc_seq_no_weight_for_batch",
                    rfid=rfid, lot_id=lot["id"], mo_id=mo_id,
                    note="no positive stabilized weight for this batch — "
                         "weight_end left unset",
                )
        if not await DepalletizingHCSequence.bind_lots_to_move(
            client, raw_move_id, lot_ids
        ):
            return False

    # --- WO2 thermal drying, WO3 press & extract ---------------------------
    if not await _run_workorder(client, wo_ids[1], "wo2"):
        return False
    if not await _run_workorder(client, wo_ids[2], "wo3"):
        return False

    # --- By-product lots (labeled off the first RFID) ----------------------
    label_rfid = rfid_names[0]
    byproducts = await DepalletizingHCSequence.find_byproduct_moves(
        client, mo_id, product_names=(PRODUCT_PALLET, PRODUCT_PROTEIN_MEAL),
    )
    pm_move = next(
        (r for r in byproducts if r["product_id"][1] == PRODUCT_PROTEIN_MEAL),
        None,
    )
    pal_move = next(
        (r for r in byproducts if r["product_id"][1] == PRODUCT_PALLET),
        None,
    )
    if pm_move is None or pal_move is None:
        logger.error(
            "hc_seq_byproducts_missing",
            mo_id=mo_id, pm_move=pm_move, pal_move=pal_move,
        )
        return False

    # Protein-meal lot
    if pm_move.get("lot_ids"):
        logger.info(
            "hc_seq_pm_already_bound",
            pm_move_id=pm_move["id"], existing=pm_move["lot_ids"],
        )
    else:
        pm_product_id = await _resolve_product_id(client, PRODUCT_PROTEIN_MEAL)
        if pm_product_id is None:
            return False
        pm_name = _byproduct_lot_name(label_rfid, mo_id, "PM-")
        pm_lot_id = await DepalletizingHCSequence.create_lot(
            client, product_id=pm_product_id, name=pm_name,
        )
        if pm_lot_id is None:
            return False
        if not await DepalletizingHCSequence.bind_lot_to_move(
            client, pm_move["id"], pm_lot_id
        ):
            return False

    # Empty-pallet lot (Pallet is lot-tracked — mark_done errors without it)
    pal_existing = await _read_move_lot_ids(client, pal_move["id"])
    if pal_existing:
        logger.info(
            "hc_seq_ep_already_bound",
            pal_move_id=pal_move["id"], existing=pal_existing,
        )
    else:
        pal_product_id = await _resolve_product_id(client, PRODUCT_PALLET)
        if pal_product_id is None:
            return False
        ep_name = _byproduct_lot_name(label_rfid, mo_id, "EP-")
        ep_lot_id = await DepalletizingHCSequence.create_lot(
            client, product_id=pal_product_id, name=ep_name,
        )
        if ep_lot_id is None:
            return False
        if not await DepalletizingHCSequence.bind_lot_to_move(
            client, pal_move["id"], ep_lot_id
        ):
            return False

    # --- WO4 filter, WO5 frass treatment, then close ----------------------
    if not await _run_workorder(client, wo_ids[3], "wo4"):
        return False
    if not await _run_workorder(client, wo_ids[4], "wo5"):
        return False

    return await DepalletizingHCSequence.mark_done(client, [mo_id])
