"""Palletize sequence — REST step runner for ONE pallet / ONE MO.

One callable is exposed:

  - `run_palletize_sequence(wo_id, mo_id, weight, rfid_name, client)`
    runs all 10 REST steps for ONE pallet (one MO, qty=1). This is the
    live `PalletizeWorkflow`'s entry point — one qbNextTransfer pulse
    closes one MO — and also the standalone entry point for test scripts.

Every pallet is its own MO with qty=1 (no parent-MO/backorder chain and
no multi-pallet batching — that model was retired 2026-06-17). The
workflow resolves the confirmed MO + its workorder via
`find_produce_product_order`, then calls this with the real per-pallet
rfid + weight.

Step list (run by `run_palletize_sequence`, per pallet) — the "new
palletize workflow" reworked 2026-06-17. The middleware now validates
the component pick and creates the producing lot from the operator's
RFID itself, instead of relying on a manual stock-transfer the operator
had to perform in Odoo first. There is no pre-bound-lot prerequisite and
no `palletize_no_transferred_lot` abort anymore.

    Step 1: read_mo_product_and_pickings — /mrp.production/read
            product_id (scopes the RFID lot) + picking_ids.
    Steps 2+3: assign_picking + validate_picking — /stock.picking/action_assign
            then /button_validate, for any MO picking still assigned/confirmed
            (completes the "Pick Components" transfer).
    Step 4: start_operation_single — /mrp.workorder/button_start
    Step 5: finish_operation_single — /mrp.workorder/button_finish
    Step 6a: find_or_create_lot — /stock.lot/search_read (+ /create), scoped
            to the produced product.
    Step 6b: set_producing_lot — /mrp.production/write
            {"lot_producing_ids": [[6, 0, [lot_id]]]} before mark_done, so the
            unit carries the operator's RFID lot.
    Step 7: done_mark_operation — /mrp.production/button_mark_done
    Step 8: read_producing_lot + set_weight_on_lot — re-read lot_producing_ids
            off the done MO, stamp weight_start.
    Step 9: read_mo_picking_ids — /mrp.production/read (returns picking_ids)
    Step 10: create_t1_transport — /stock.picking/button_t1_create_transport
            on the outgoing (last) picking.

(find_produce_product_order — the MO/WO lookup — runs in the workflow
before this function; the caller already knows the mo_id/wo_id.)
"""

import sys
from pathlib import Path

# Allow direct `python -m ...` invocation from any cwd.
_PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import httpx  # noqa: E402
import structlog  # noqa: E402

from internal_logic.config import OdooConfig  # noqa: E402
from output_adapter.odoo_routers.odoo_client import create_client  # noqa: E402
from output_adapter.odoo_routers.palletize.palletize_functions import (  # noqa: E402
    PalletizingSequence,
)

logger = structlog.get_logger()


# Default prefix for the RFID label written to the pallet lot when the
# caller doesn't stage one (test/dev fallback only).
RFID_NAME_PREFIX = "MiddlewareTestRFID01"


# leading underscore is private
# no leading underscore is public


async def _do_sequence(
    client: httpx.AsyncClient,
    wo_id: int,
    mo_id: int,
    weight: float,
    rfid_name: str,
) -> bool:
    # Step 1: read the produced product (scopes the RFID lot) + the MO's
    # pickings (the component pick to validate now; the outgoing picking is
    # re-read in step 9).
    product_id, picking_ids = (
        await PalletizingSequence.read_mo_product_and_pickings(client, mo_id)
    )
    if product_id is None:
        logger.warning("palletize_seq_mo_unreadable", mo_id=mo_id)
        return False

    # Steps 2+3: complete the "Pick Components" transfer ourselves. Validate
    # every picking still in assigned/confirmed (action_assign then
    # button_validate). This replaces the old manual-transfer prerequisite.
    picks = await PalletizingSequence.read_pickings(client, picking_ids)
    to_validate = [
        p["id"] for p in picks if p.get("state") in ("assigned", "confirmed")
    ]
    logger.info(
        "palletize_component_picks", mo_id=mo_id, to_validate=to_validate
    )
    for pid in to_validate:
        if not await PalletizingSequence.assign_picking(client, pid):
            return False
        if not await PalletizingSequence.validate_picking(client, pid):
            return False

    # Step 4: start the workorder.
    if not await PalletizingSequence.start_operation_single(client, wo_id):
        return False

    # Step 5: finish the workorder.
    if not await PalletizingSequence.finish_operation_single(client, wo_id):
        return False

    # Step 6a: find or create the RFID lot for the produced product.
    lot_id = await PalletizingSequence.find_or_create_lot(
        client, rfid_name, product_id
    )
    if lot_id is None:
        logger.warning("palletize_seq_no_lot", mo_id=mo_id, rfid=rfid_name)
        return False

    # Step 6b: bind it as the MO's producing lot BEFORE mark_done, so the
    # produced unit carries the operator's RFID rather than an auto lot.
    if not await PalletizingSequence.set_producing_lot(client, mo_id, lot_id):
        return False

    # Step 7: mark the MO done.
    if not await PalletizingSequence.done_mark_operation(client, [mo_id]):
        return False

    # Step 8: re-read the producing lot off the done MO and stamp the weight.
    # Fall back to the lot we set in 6b if the read comes back empty.
    producing_lot_id = await PalletizingSequence.read_producing_lot(client, mo_id)
    if producing_lot_id is None:
        producing_lot_id = lot_id
    if not await PalletizingSequence.set_weight_on_lot(
        client, producing_lot_id, weight
    ):
        return False

    # Step 9: re-read the MO's picking_ids so we know where to fire T-ONE.
    done_picking_ids = await PalletizingSequence.read_mo_picking_ids(client, mo_id)
    if not done_picking_ids:
        logger.warning("palletize_seq_no_picking", mo_id=mo_id)
        return False

    # Step 10: fire the T-ONE transport on the outgoing (last) picking.
    if not await PalletizingSequence.create_t1_transport(
        client, done_picking_ids[-1]
    ):
        return False

    return True


# ---------------------------------------------------------------------------
# Real-tag station flow (PalletizeStationWorkflow): the sequence is split over
# two PLC signals of the same pallet.
#   xStrapDone    -> request_store_transport: send the MO's store transfer
#                    (created with the MO) from Odoo to T-ONE.
#   xAGV_Complete -> finish_palletize_mo: old steps 1 + 4..8 (components are
#                    predefined at MO creation, so no component pick; no T-ONE).
# ---------------------------------------------------------------------------


async def request_store_transport(
    client: httpx.AsyncClient,
    mo_id: int,
    picking_ids: list[int],
    store_picking_type: str,
) -> bool:
    """Fire T-ONE on the MO's open store transfer ("Store Rearing Pallet WSx")."""
    picking_id = await PalletizingSequence.find_store_picking(
        client, picking_ids, store_picking_type
    )
    if picking_id is None:
        logger.error("palletize_store_transport_no_picking", mo_id=mo_id)
        return False
    return await PalletizingSequence.create_t1_transport(client, picking_id)


async def finish_palletize_mo(
    client: httpx.AsyncClient,
    wo_id: int,
    mo_id: int,
    weight_kg: float,
    rfid_name: str,
) -> bool:
    """Finish ONE palletizing MO with its pallet's RFID lot + weight (kg).

    Aborts on the first failed step (the MO may be left mid-way; the log and
    the palletize_cycle_events table show where).
    """
    # Step 1: produced product (scopes the RFID lot).
    product_id, _picking_ids = (
        await PalletizingSequence.read_mo_product_and_pickings(client, mo_id)
    )
    if product_id is None:
        logger.warning("palletize_seq_mo_unreadable", mo_id=mo_id)
        return False
    # Steps 4 + 5: start / finish the workorder.
    if not await PalletizingSequence.start_operation_single(client, wo_id):
        return False
    if not await PalletizingSequence.finish_operation_single(client, wo_id):
        return False
    # Step 6a + 6b: RFID lot, bound as the producing lot before mark_done.
    lot_id = await PalletizingSequence.find_or_create_lot(client, rfid_name, product_id)
    if lot_id is None:
        logger.warning("palletize_seq_no_lot", mo_id=mo_id, rfid=rfid_name)
        return False
    if not await PalletizingSequence.set_producing_lot(client, mo_id, lot_id):
        return False
    # Step 7: mark done.
    if not await PalletizingSequence.done_mark_operation(client, [mo_id]):
        return False
    # Step 8: stamp the weight (kg) on the producing lot.
    producing_lot_id = await PalletizingSequence.read_producing_lot(client, mo_id)
    if producing_lot_id is None:
        producing_lot_id = lot_id
    return await PalletizingSequence.set_weight_on_lot(
        client, producing_lot_id, weight_kg
    )


async def run_palletize_sequence(
    wo_id: int,
    mo_id: int,
    weight: float,
    rfid_name: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> bool:
    """Run every Odoo REST call in the palletize sequence back-to-back.

    Returns True only if every step succeeds. Aborts on the first
    failure — remaining steps are NOT attempted, so the MO may be
    left mid-sequence (e.g. WO started but not finished). The
    structlog stream tells you exactly where it stopped.

    `rfid_name` defaults to `"MiddlewareTestRFID01-<mo_id>"` and is used
    as the producing lot's name (found-or-created in step 6a, scoped to
    the produced product). The per-MO suffix keeps lot names distinct
    between cycles so re-runs don't collide on stock.lot uniqueness.

    If `client` is provided, it is reused; otherwise a transient client
    is opened from OdooConfig and closed when this call returns.
    """
    if rfid_name is None:
        rfid_name = f"{RFID_NAME_PREFIX}-{mo_id}"

    if client is not None:
        return await _do_sequence(client, wo_id, mo_id, weight, rfid_name)

    config = OdooConfig()
    async with create_client(config) as owned_client:
        return await _do_sequence(owned_client, wo_id, mo_id, weight, rfid_name)


if __name__ == "__main__":
    import asyncio

    if len(sys.argv) < 4:
        print("Usage: python palletize_sequence.py <wo_id> <mo_id> <weight>")
        sys.exit(1)

    wo_id_arg = int(sys.argv[1])
    mo_id_arg = int(sys.argv[2])
    weight_arg = float(sys.argv[3])

    ok = asyncio.run(
        run_palletize_sequence(wo_id_arg, mo_id_arg, weight_arg)
    )
    print(f"Success: {ok}")
