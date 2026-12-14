"""HLF depalletize sequence — per-pallet atomic worker (one MO per pulse).

Mirrors `palletize/palletize_sequence.py` for the Harvest Larvae & Frass
depalletize chain. Used by the `DepalletizeHLFWorkflow` per-pulse close
(rising edge of `qbNextTransfer`, since 2026-05-19) to drive ONE pallet =
ONE MO (qty=1) through the full 3-stage sequence (bind lot, finish WO,
mark_done, validate downstream picking) atomically. Every pallet is its
own MO — there is no backorder chain or multi-pallet batching (single-MO
model since 2026-06-17).

One callable is exposed:

  - `run_depalletize_HLF_sequence(rfid_name, weight, mo_id, client)`
    runs stage_trigger -> stage_done -> stage_next_transfer for ONE
    pallet on ONE pinned MO. Each call creates a fresh `HLFRunState`;
    stage handlers refuse to fire on a still-active state, so per-pallet
    state isolation matters.

The 3 stage handlers in `depalletize_HLF_staged.py` are reused
unchanged — they're already resume-friendly per-state.
"""

import httpx
import structlog

from internal_logic.config import OdooConfig
from output_adapter.odoo_routers.odoo_client import create_client
from output_adapter.odoo_routers.depalletize_HLF.depalletize_HLF_staged import (
    HLFRunState,
    PRODUCT_HLF,
    PRODUCT_RAW_PALLET,
    stage_done,
    stage_next_transfer,
    stage_trigger,
)

logger = structlog.get_logger()


async def run_depalletize_HLF_sequence(
    rfid_name: str,
    weight: float,
    mo_id: int,
    client: httpx.AsyncClient | None = None,
    product_name: str = PRODUCT_HLF,
    raw_pallet_name: str = PRODUCT_RAW_PALLET,
    tag: str = "harvest",
) -> bool:
    """Run all 3 HLF stages back-to-back for one pallet on one pinned MO.

    Each call creates a fresh `HLFRunState` — stage handlers refuse to
    fire on a still-active state, so this isolation is required for
    multi-pallet drivers that reuse this function per cycle.

    `product_name` + `raw_pallet_name` default to the HLF pair so
    callers may override them.

    Returns True only if every stage succeeds. Aborts on the first
    failure (the MO may be left mid-sequence — see the staged-file
    docstrings for resume semantics; the workflow class will pick up
    the next qbNextTransfer pulse cleanly).

    If `client` is provided, it is reused; otherwise a transient client
    is opened from OdooConfig and closed when this call returns.
    """
    state = HLFRunState()

    async def _drive(c: httpx.AsyncClient) -> bool:
        if not await stage_trigger(
            c, state,
            rfid_name=rfid_name, weight_end=weight, count=1, mo_id_arg=mo_id,
            product_name=product_name, raw_pallet_name=raw_pallet_name,
            tag=tag,
        ):
            return False
        if not await stage_done(c, state):
            return False
        return await stage_next_transfer(c, state)

    if client is not None:
        return await _drive(client)

    config = OdooConfig()
    async with create_client(config) as owned_client:
        return await _drive(owned_client)
