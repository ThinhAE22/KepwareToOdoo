"""Harvest Combined (HC) depalletize — T-ONE load pull-in.

Dedicated module for the T-ONE transport request, fired on the RISING edge of
the WS session bracket (`ibDepalletizeActivateWS`) by DepalletizeHCWorkflow —
i.e. at session START, before any depalletizing. This is the inverse of
palletize, which sends finished goods AWAY at the end; HC pulls its rearing
pallets IN at the start.

Why its own module: the T-ONE request is a distinct concern from pinning /
assigning the MO (`stage_hc_active`), and a Combined-harvest session pulls in
N rearing pallets — so ALL of the MO's open transfers must be requested up
front, not just the first. The earlier design fired a single T-ONE from
inside stage_hc_active (via the single-picking `find_mo_transfer`), which
under-requested when a session had more than one inbound transfer.

`request_tone_pull_in` finds every open transfer for the MO and fires T-ONE on
each. It is idempotent-friendly: no open transfers (already requested on a
prior cycle) is a no-op success, and each picking is attempted independently
so one failure doesn't skip the rest.
"""

import httpx
import structlog

from output_adapter.odoo_routers.depalletize_HC.depalletize_HC_functions import (
    DepalletizingHCSequence,
)

logger = structlog.get_logger()


async def request_tone_pull_in(
    client: httpx.AsyncClient, mo_id: int
) -> bool:
    """Fire T-ONE on ALL of the MO's open transfer pickings.

    Returns True if every open transfer was requested (or there were none to
    request); False if at least one T-ONE call failed — but every picking is
    still attempted regardless, so a partial failure doesn't drop the others.
    """
    picking_ids = await DepalletizingHCSequence.find_all_mo_transfers(
        client, mo_id
    )
    if not picking_ids:
        logger.info("hc_tone_no_transfers_to_request", mo_id=mo_id)
        return True

    all_ok = True
    requested: list[int] = []
    for picking_id in picking_ids:
        if await DepalletizingHCSequence.create_t1_transport(client, picking_id):
            requested.append(picking_id)
        else:
            all_ok = False

    logger.info(
        "hc_tone_pull_in_requested",
        mo_id=mo_id,
        total=len(picking_ids),
        requested=requested,
        all_ok=all_ok,
    )
    return all_ok
