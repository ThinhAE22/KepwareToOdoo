"""Harvest Combined (HC) depalletize — staged stage handlers + run state.

Splits the 22-step HC chain into seven async stage handlers driven by
distinct UNS triggers, plus an HCRunState dataclass that carries
per-run state across handler firings. Used by:

  - DepalletizeHCWorkflow (the production workflow class in
    ../workflows/depalletize_HC_workflow.py) — wires real UNS topics
    to each handler.
  - claude_test/test_depalletize_HC_staged.py — drives the same
    handlers from a stdin-paced simulator for development.

There is no CLI, no input(), no Odoo client lifecycle here. The caller
is expected to:

  - own the httpx.AsyncClient
  - own the HCRunState instance for the active run
  - decide *when* to call each stage (UNS trigger callbacks in the
    workflow class; sleep gates in the simulator)

Stage handlers in firing order:

    stage_hc_active            -> steps 1-3 + 3a-3b (find MO, assign,
                                                qty_producing, request T-ONE load)
    stage_rfid_and_weight      -> steps 4-8   (WO1 + bind rearing-pallet lot)
    stage_temp_measured        -> step 9, 12  (WO2 start + finish; QC value
                                                is logged by operator in Odoo's
                                                UI, not by the middleware)
    stage_wo3_done             -> steps 13-14 (WO3 start + finish)
    stage_bulkbag_present      -> steps 15-17 (PM lot create + bind)
    stage_wo4_done             -> steps 17a-19 (EP lot + WO4)
    stage_wo5_done_and_close   -> steps 20-22 (WO5 + mark_done)

Each stage:
  - returns True on success / False on failure (caller decides what to
    do with a False — the workflow class logs and waits for a re-press)
  - is resume-friendly: reads current state and skips work that's
    already done so a partial run can be re-fired without duplicating
    bindings, double-starting workorders, or re-passing QC measures

NOTE: stage_rfid_and_weight accepts `weight` but does not write it. HC
has no weight_end stamp on the lot today (HLF mirrors it via
set_weight_end). If/when that's added to HC, do it inside this stage
right after find_lot_by_name.
"""

from dataclasses import dataclass, field

import httpx
import structlog

from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_functions import (
    DepalletizingHCSequence,
)

logger = structlog.get_logger()


PRODUCT_HC = "Combined harvest"
PRODUCT_RAW_PALLET = "Rearing pallet production"
PRODUCT_PROTEIN_MEAL = "Protein meal - big bag"
PRODUCT_PALLET = "Pallet"


@dataclass
class HCRunState:
    """Per-run state carried across stage handlers.

    Populated incrementally:
      stage 0  -> mo_id, wo_ids
      stage 1  -> rfid_lot_id, raw_move_id
      stage 4  -> pm_move_id, pal_move_id

    The workflow class holds one of these per active HC station and
    clears it on hc_active falling edge / mark_done success.
    """
    mo_id: int | None = None
    wo_ids: list[int] = field(default_factory=list)
    rfid_lot_id: int | None = None
    raw_move_id: int | None = None
    pm_move_id: int | None = None
    pal_move_id: int | None = None

    def is_active(self) -> bool:
        return self.mo_id is not None


# --------------------------- shared helpers ---------------------------------


async def _read_workorder_state(
    client: httpx.AsyncClient, wo_id: int
) -> str | None:
    response = await client.post(
        "/mrp.workorder/read",
        json={"ids": [wo_id], "fields": ["state"]},
    )
    if response.status_code != 200:
        logger.error(
            "hc_staged_read_wo_state_failed",
            wo_id=wo_id, body=response.text,
        )
        return None
    rows = response.json()
    return rows[0]["state"] if rows else None


async def _run_workorder(
    client: httpx.AsyncClient, wo_id: int, label: str
) -> bool:
    """Start + finish a workorder with resume skips on either side."""
    state = await _read_workorder_state(client, wo_id)
    if state == "done":
        logger.info("hc_staged_wo_skipped_done", label=label, wo_id=wo_id)
        return True
    if state != "progress":
        if not await DepalletizingHCSequence.start_workorder(client, wo_id):
            return False
    else:
        logger.info(
            "hc_staged_wo_start_skipped_in_progress",
            label=label, wo_id=wo_id,
        )
    return await DepalletizingHCSequence.finish_workorder(client, wo_id)


async def _resolve_product_id(
    client: httpx.AsyncClient, product_name: str
) -> int | None:
    response = await client.post(
        "/product.product/search_read",
        json={
            "domain": [["name", "=", product_name]],
            "fields": ["id"],
            "limit": 1,
        },
    )
    if response.status_code != 200:
        logger.error(
            "hc_staged_product_lookup_failed",
            product_name=product_name, body=response.text,
        )
        return None
    rows = response.json()
    if not rows:
        logger.warning(
            "hc_staged_product_not_found", product_name=product_name
        )
        return None
    return rows[0]["id"]


def _byproduct_lot_name(rfid_name: str, mo_id: int, prefix: str) -> str:
    base = (
        rfid_name.removeprefix("RP-")
        if rfid_name.startswith("RP-")
        else rfid_name
    )
    return f"{prefix}{base}-mo{mo_id}"


async def _read_move_lot_ids(
    client: httpx.AsyncClient, move_id: int
) -> list[int]:
    response = await client.post(
        "/stock.move/read",
        json={"ids": [move_id], "fields": ["lot_ids"]},
    )
    if response.status_code != 200:
        return []
    rows = response.json()
    return rows[0].get("lot_ids", []) if rows else []


# --------------------------- stage handlers ---------------------------------


async def stage_hc_active(
    client: httpx.AsyncClient,
    state: HCRunState,
    mo_id_arg: int | None = None,
) -> bool:
    """Stage 0 — fired by the WS-bracket rising edge.

    Pins one HC MO, assigns its raw materials, and sets qty_producing=1.
    Caches mo_id + wo_ids on `state` for the session close.

    T-ONE is NO LONGER requested here (2026-07-21). The load pull-in is a
    separate concern and must cover ALL of the session's open transfers, so
    it moved to the dedicated `depalletize_HC_tone.request_tone_pull_in`,
    called by the workflow right after this stage on the same rising edge.
    """
    mos = await DepalletizingHCSequence.find_combined_harvest_mo(
        client, product_name=PRODUCT_HC, mo_id=mo_id_arg,
    )
    if not mos:
        logger.warning(
            "hc_staged_no_mo_found",
            product_name=PRODUCT_HC, mo_id=mo_id_arg,
        )
        return False
    if mo_id_arg is not None and mo_id_arg not in mos:
        logger.warning(
            "hc_staged_pinned_mo_filtered_out",
            mo_id=mo_id_arg, returned_ids=list(mos),
        )
        return False
    if mo_id_arg is None:
        mo_id, info = next(iter(mos.items()))
    else:
        mo_id, info = mo_id_arg, mos[mo_id_arg]
    wo_ids = info.get("workorder_ids") or []
    if len(wo_ids) < 5:
        logger.warning(
            "hc_staged_unexpected_workorder_count",
            mo_id=mo_id, wo_ids=wo_ids,
            note="HC BOM expects 5 workorders",
        )
        return False
    state.mo_id = mo_id
    state.wo_ids = wo_ids[:5]
    logger.info(
        "hc_staged_mo_selected",
        mo_id=mo_id, mo_name=info.get("display_name"),
        wo_ids=state.wo_ids,
    )

    if not await DepalletizingHCSequence.assign_raw_materials(client, mo_id):
        return False
    return await DepalletizingHCSequence.set_qty_producing(client, mo_id, 1.0)


async def stage_rfid_and_weight(
    client: httpx.AsyncClient,
    state: HCRunState,
    rfid_name: str,
    weight: float,
) -> bool:
    """Stage 1 — fired by `start_press` (with rfid + weight staged).

    Runs WO1 (Disassemble) and binds the scanned rearing-pallet lot to
    the raw consumption move.
    """
    if not state.wo_ids:
        logger.warning(
            "hc_staged_stage1_no_wo_ids",
            note="hc_active must fire (stage 0) first",
        )
        return False

    wo1 = state.wo_ids[0]
    if not await _run_workorder(client, wo1, "wo1"):
        return False

    lot = await DepalletizingHCSequence.find_lot_by_name(client, rfid_name)
    if lot is None:
        logger.error("hc_staged_no_lot_for_rfid", rfid_name=rfid_name)
        return False
    state.rfid_lot_id = lot["id"]
    logger.info(
        "hc_staged_lot_found",
        lot_id=state.rfid_lot_id, name=lot["name"],
        weight_staged=weight,
    )

    raw_move_id, raw_existing = (
        await DepalletizingHCSequence.find_raw_pallet_move(
            client, state.mo_id, product_name=PRODUCT_RAW_PALLET,
        )
    )
    if raw_move_id is None:
        return False
    state.raw_move_id = raw_move_id

    if raw_existing:
        logger.info(
            "hc_staged_stage1_skipped_already_bound",
            raw_move_id=raw_move_id, existing_lot_ids=raw_existing,
        )
        return True
    return await DepalletizingHCSequence.bind_lot_to_move(
        client, raw_move_id, state.rfid_lot_id
    )


async def stage_temp_measured(
    client: httpx.AsyncClient, state: HCRunState
) -> bool:
    """Stage 2 — fired by `temp_measured` operator-press pulse.

    Runs WO2 (Thermal drying) start + finish. The QC measurement value
    is logged by the operator directly in Odoo's UI before the press,
    so the middleware doesn't write quality.check rows here.
    """
    if len(state.wo_ids) < 2:
        logger.warning("hc_staged_stage2_no_wo2")
        return False
    return await _run_workorder(client, state.wo_ids[1], "wo2")


async def stage_wo3_done(
    client: httpx.AsyncClient, state: HCRunState
) -> bool:
    """Stage 3 — fired by `wo3_done` HMI pulse.

    Runs WO3 (Press & extract) start + finish.
    """
    if len(state.wo_ids) < 3:
        logger.warning("hc_staged_stage3_no_wo3")
        return False
    return await _run_workorder(client, state.wo_ids[2], "wo3")


async def stage_bulkbag_present(
    client: httpx.AsyncClient,
    state: HCRunState,
    rfid_name: str,
) -> bool:
    """Stage 4 — fired by `bulkbag_present` bool sensor pulse.

    Locates the by-product moves (Pallet + Protein-meal), creates the
    Protein-meal lot (PM-<rfid>-mo<id>) and binds it. The QR for the
    bag is printed by Odoo from this lot's name.

    Caches pal_move_id on `state` for stage_wo4_done — the empty-pallet
    lot is created there, not here, so this stage stays scoped to just
    the bulkbag work.
    """
    if state.mo_id is None:
        logger.warning("hc_staged_stage4_no_mo")
        return False

    byproducts = await DepalletizingHCSequence.find_byproduct_moves(
        client, state.mo_id,
        product_names=(PRODUCT_PALLET, PRODUCT_PROTEIN_MEAL),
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
            "hc_staged_byproducts_missing",
            mo_id=state.mo_id,
            pm_move=pm_move, pal_move=pal_move,
        )
        return False
    state.pm_move_id = pm_move["id"]
    state.pal_move_id = pal_move["id"]

    if pm_move.get("lot_ids"):
        logger.info(
            "hc_staged_stage4_skipped_pm_already_bound",
            pm_move_id=state.pm_move_id, existing=pm_move["lot_ids"],
        )
        return True

    pm_product_id = await _resolve_product_id(client, PRODUCT_PROTEIN_MEAL)
    if pm_product_id is None:
        return False
    pm_name = _byproduct_lot_name(rfid_name, state.mo_id, "PM-")
    pm_lot_id = await DepalletizingHCSequence.create_lot(
        client, product_id=pm_product_id, name=pm_name,
    )
    if pm_lot_id is None:
        return False
    return await DepalletizingHCSequence.bind_lot_to_move(
        client, state.pm_move_id, pm_lot_id
    )


async def stage_wo4_done(
    client: httpx.AsyncClient,
    state: HCRunState,
    rfid_name: str,
) -> bool:
    """Stage 5 — fired by `wo4_done` HMI pulse.

    Creates the empty-pallet lot (EP-<rfid>-mo<id>) and binds it to the
    Pallet by-product move, then runs WO4 (Filter) start + finish. The
    EP lot must be bound before mark_done at stage 6 — Pallet is
    lot-tracked, mark_done errors otherwise.
    """
    if len(state.wo_ids) < 4 or state.pal_move_id is None:
        logger.warning(
            "hc_staged_stage5_missing_state",
            wo_count=len(state.wo_ids), pal_move_id=state.pal_move_id,
        )
        return False

    pal_existing = await _read_move_lot_ids(client, state.pal_move_id)
    if pal_existing:
        logger.info(
            "hc_staged_stage5_ep_skipped_already_bound",
            pal_move_id=state.pal_move_id, existing=pal_existing,
        )
    else:
        pal_product_id = await _resolve_product_id(client, PRODUCT_PALLET)
        if pal_product_id is None:
            return False
        ep_name = _byproduct_lot_name(rfid_name, state.mo_id, "EP-")
        ep_lot_id = await DepalletizingHCSequence.create_lot(
            client, product_id=pal_product_id, name=ep_name,
        )
        if ep_lot_id is None:
            return False
        if not await DepalletizingHCSequence.bind_lot_to_move(
            client, state.pal_move_id, ep_lot_id
        ):
            return False

    return await _run_workorder(client, state.wo_ids[3], "wo4")


async def stage_wo5_done_and_close(
    client: httpx.AsyncClient, state: HCRunState
) -> bool:
    """Stage 6 — fired by `wo5_done` pulse.

    Runs WO5 (Frass treatment) start + finish, then mark_done on the MO.
    The workflow class clears HCRunState afterwards on `hc_active`
    falling edge.
    """
    if len(state.wo_ids) < 5 or state.mo_id is None:
        logger.warning(
            "hc_staged_stage6_missing_state",
            wo_count=len(state.wo_ids), mo_id=state.mo_id,
        )
        return False
    if not await _run_workorder(client, state.wo_ids[4], "wo5"):
        return False
    return await DepalletizingHCSequence.mark_done(client, [state.mo_id])
