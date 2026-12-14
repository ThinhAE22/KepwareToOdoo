"""Box-load workflow — one-shot assign + start + finish + mark_done.

4-step REST sequence for the box-loading manufacturing stage
(BOX_FILLED pulses per pallet). Takes a workorder id and its
parent MO id and runs:
    1. POST /mrp.production/action_assign    (ids=[mo_id])
       UI equivalent of "Check Availability" — reserves raw-material
       stock against the MO and populates each raw move's move_line_ids.
    2. POST /mrp.workorder/button_start      (ids=[wo_id])
    3. POST /mrp.workorder/button_finish     (ids=[wo_id])
    4. POST /mrp.production/button_mark_done (ids=[mo_id])

No HMI wiring, no state machine — a single call fires the whole
sequence. Intended for when the box-loading signal triggers the close
of one MO in one shot.

Import:
    from output_adapter.odoo_routers.box_load.box_load import run_box_load_sequence
    ok = await run_box_load_sequence(wo_id=1284, mo_id=873)

Run ad-hoc (from `Kepware_Translator/`):
    python -m output.odoo_routers.box_load.box_load <wo_id> <mo_id>
"""

import sys
from pathlib import Path

# Allow direct `python -m ...` invocation from any cwd by putting
# Kepware_Translator/ on sys.path. No-op when imported from main.py.
_PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import structlog  # noqa: E402

from internal_logic.config import OdooConfig  # noqa: E402
from output_adapter.odoo_routers.odoo_client import create_client  # noqa: E402

logger = structlog.get_logger()


async def run_box_load_sequence(wo_id: int, mo_id: int) -> bool:
    """Run the 4-step Box-Load sequence: assign raw, start WO, finish WO, mark MO done.

    Returns True only if all four REST calls succeed (HTTP 200).
    Aborts and returns False on the first failure — the remaining
    steps are NOT attempted, so the MO is left in whatever partial
    state the upstream failure produced.
    """
    config = OdooConfig()
    async with create_client(config) as client:
        # Step 1: reserve raw materials ("Check Availability" in the UI).
        # Populates each raw move's move_line_ids and flips MO state
        # confirmed -> assigned. Idempotent.
        response = await client.post(
            "/mrp.production/action_assign", json={"ids": [mo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "box_load_assign_failed",
                mo_id=mo_id,
                status=response.status_code,
                body=response.text,
            )
            return False
        logger.info("box_load_mo_raw_materials_assigned", mo_id=mo_id)

        # Step 2: start the workorder
        response = await client.post(
            "/mrp.workorder/button_start", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "box_load_start_failed",
                wo_id=wo_id,
                status=response.status_code,
                body=response.text,
            )
            return False
        logger.info("box_load_workorder_started", wo_id=wo_id)

        # Step 3: finish the workorder
        response = await client.post(
            "/mrp.workorder/button_finish", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "box_load_finish_failed",
                wo_id=wo_id,
                status=response.status_code,
                body=response.text,
            )
            return False
        logger.info("box_load_workorder_finished", wo_id=wo_id)

        # Step 4: mark the MO done
        response = await client.post(
            "/mrp.production/button_mark_done", json={"ids": [mo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "box_load_mark_done_failed",
                mo_id=mo_id,
                status=response.status_code,
                body=response.text,
            )
            return False
        logger.info("box_load_mo_marked_done", mo_id=mo_id)

    return True


if __name__ == "__main__":
    import asyncio

    if len(sys.argv) < 3:
        print("Usage: python box_load.py <wo_id> <mo_id>")
        sys.exit(1)

    wo_id_arg = int(sys.argv[1])
    mo_id_arg = int(sys.argv[2])

    success = asyncio.run(run_box_load_sequence(wo_id_arg, mo_id_arg))
    print(f"Success: {success}")
