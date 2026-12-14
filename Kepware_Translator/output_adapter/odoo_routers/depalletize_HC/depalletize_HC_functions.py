"""Async REST primitives for the Harvest Combined (HC) depalletize sequence
— the multi-workorder MO using BOM-004to008 ("Combined harvest"), which
disassembles a rearing pallet and chains through 5 work orders:
disassemble -> dry -> press & extract -> filter -> frass treatment.

DepalletizingHCSequence is a collection of static REST helpers — one per
distinct REST call in the chain. Step numbering matches the canonical
22-step ordering used by depalletize_HC_staged.py, plus the 3a/3b T-ONE
request added 2026-07-20 (workflowHC.txt). Methods are declared in
execution order. Many helpers are reused across multiple workorders
(start/finish, bind_lot_to_move).

Per the spec frame in the original notes file:

    Step 1:  find_combined_harvest_mo    — /mrp.production/search_read
             (filter: product_name "Combined harvest", state confirmed/progress)
    Step 2:  assign_raw_materials        — /mrp.production/action_assign
             "Check Availability" — populates raw move_line_ids,
             flips MO confirmed -> assigned.
    Step 3:  set_qty_producing           — /mrp.production/write {qty_producing: 1}
    Step 3a: find_all_mo_transfers(mo)   — /stock.picking/search_read
             ALL the MO's open transfers (via the move's production group).
    Step 3b: create_t1_transport(picking)— /stock.picking/button_t1_create_transport
             Request T-ONE to bring the load(s) to the depal station. Runs at
             the START — depalletize pulls its load in (the inverse of
             palletize's send-away T-ONE tail). Orchestrated on the WS-bracket
             RISING edge by the dedicated `depalletize_HC_tone` module (fires
             one T-ONE per open transfer), NOT inside stage_hc_active.
    Step 4:  start_workorder(wo1)        — /mrp.workorder/button_start (WO1: Disassemble)
    Step 5:  finish_workorder(wo1)       — /mrp.workorder/button_finish
    Step 6:  find_lot_by_name(rfid)      — /stock.lot/search_read
             Resolve the scanned rearing-pallet RFID (e.g. "RP-001") to a lot.
    Step 7:  find_raw_pallet_move(mo)    — /stock.move/search_read
             The MO's "Rearing pallet production" raw consumption move.
    Step 8:  bind_lot_to_move(mv, lot)   — /stock.move/write {lot_ids: [[6,0,[lot]]]}
             Bind scanned RFID lot to the rearing-pallet raw move.
    Step 9:  start_workorder(wo2)        — /mrp.workorder/button_start (WO2: Thermal drying)
    Step 12: finish_workorder(wo2)       — /mrp.workorder/button_finish
             (Former steps 10-11 — middleware-driven quality.check write
             from a dryer-temperature REAL — were removed on 2026-05-12.
             The QC value is logged directly in Odoo by the operator
             before pressing `temp_measured`; the middleware just
             advances the WO.)
    Step 13: start_workorder(wo3)        — /mrp.workorder/button_start (WO3: Press & extract)
    Step 14: finish_workorder(wo3)       — /mrp.workorder/button_finish
    Step 15: find_byproduct_moves(mo)    — /stock.move/search_read
             MO's finished moves for ["Pallet", "Protein meal - big bag"].
    Step 16: create_lot(pm_product)      — /stock.lot/create
             Create a Protein-meal big-bag lot (PM-<rfid>-mo<id>).
    Step 17: bind_lot_to_move(mv, lot)   — /stock.move/write
             Bind the new Protein-meal lot to its finished move.
    Step 17a: create_lot(pal_product)    — /stock.lot/create
             Create an empty-pallet lot (EP-<rfid>-mo<id>). Required —
             Pallet is lot-tracked, mark_done errors otherwise.
    Step 17b: bind_lot_to_move(mv, lot)  — /stock.move/write
             Bind the new Pallet lot to its finished move.
    Step 18: start_workorder(wo4)        — /mrp.workorder/button_start (WO4: Filter)
    Step 19: finish_workorder(wo4)       — /mrp.workorder/button_finish
    Step 20: start_workorder(wo5)        — /mrp.workorder/button_start (WO5: Frass treatment)
    Step 21: finish_workorder(wo5)       — /mrp.workorder/button_finish
    Step 22: mark_done(mo)               — /mrp.production/button_mark_done

Orchestration (stage handlers, run state, WO ordering, resume skips)
lives in the sibling `depalletize_HC_staged.py`, with trigger wiring
in `output_adapter/odoo_routers/workflows/depalletize_HC_workflow.py`.
"""

import httpx
import structlog

logger = structlog.get_logger()


class DepalletizingHCSequence:
    """Odoo REST primitives shared by every Harvest Combined (HC) variant."""

    @staticmethod
    async def find_combined_harvest_mo(
        client: httpx.AsyncClient,
        product_name: str = "Combined harvest",
        mo_id: int | None = None,
    ) -> dict[int, dict]:
        """Step 1: confirmed / in-progress / to-close Combined Harvest MOs.

        Returns {mo_id: {display_name, product_qty, qty_producing, state,
        workorder_ids, picking_ids, move_raw_ids, move_finished_ids,
        backorder_sequence, origin}}.

        Includes `to_close` in the state filter so resume runs can pick
        up an MO whose 5 WOs all finished but mark_done failed (e.g.
        missing Pallet by-product lot — that path leaves the MO in
        to_close until the next attempt closes it).

        If `mo_id` is provided, the result is restricted to that single MO
        (still gated by product_name + state).
        """
        domain: list = [
            ["product_id.name", "=", product_name],
            ["state", "in", ["confirmed", "progress", "to_close"]],
        ]
        if mo_id is not None:
            domain.append(["id", "=", mo_id])
        payload = {
            "domain": domain,
            "fields": [
                "id", "display_name", "product_qty", "qty_producing",
                "state", "workorder_ids", "picking_ids",
                "move_raw_ids", "move_finished_ids",
                "backorder_sequence", "origin",
            ],
            "limit": 20,
        }
        response = await client.post(
            "/mrp.production/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "hc_step1_failed",
                status=response.status_code,
                body=response.text,
            )
            return {}
        return {
            mo["id"]: {
                "display_name": mo["display_name"],
                "product_qty": mo.get("product_qty"),
                "qty_producing": mo.get("qty_producing"),
                "state": mo["state"],
                "workorder_ids": mo.get("workorder_ids", []) or [],
                "picking_ids": mo.get("picking_ids", []) or [],
                "move_raw_ids": mo.get("move_raw_ids", []) or [],
                "move_finished_ids": mo.get("move_finished_ids", []) or [],
                "backorder_sequence": mo.get("backorder_sequence"),
                "origin": mo.get("origin"),
            }
            for mo in response.json()
        }

    @staticmethod
    async def assign_raw_materials(
        client: httpx.AsyncClient, mo_id: int
    ) -> bool:
        """Step 2: reserve raw-material stock against the MO's raw moves.

        REST equivalent of clicking "Check Availability" on the MO form.
        Idempotent — re-running on an already-assigned MO is a no-op.
        """
        response = await client.post(
            "/mrp.production/action_assign", json={"ids": [mo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "hc_step2_failed",
                mo_id=mo_id,
                status=response.status_code,
                body=response.text,
            )
            return False
        logger.info("hc_mo_raw_materials_assigned", mo_id=mo_id)
        return True

    @staticmethod
    async def set_qty_producing(
        client: httpx.AsyncClient, mo_id: int, qty: float = 1.0
    ) -> bool:
        """Step 3: qty_producing=1 (one rearing pallet per harvest cycle)."""
        payload = {"ids": [mo_id], "vals": {"qty_producing": qty}}
        response = await client.post("/mrp.production/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_step3_failed",
                mo_id=mo_id, qty=qty, body=response.text,
            )
            return False
        logger.info("hc_qty_producing_set", mo_id=mo_id, qty=qty)
        return True

    @staticmethod
    async def find_all_mo_transfers(
        client: httpx.AsyncClient, mo_id: int
    ) -> list[int]:
        """Step 3a: find ALL of the MO's open transfer pickings for T-ONE.

        Navigates from the picking's moves through the production group to
        the MO (`move_ids.production_group_id.production_ids.id = mo_id`),
        excluding pickings already done/cancelled. For depalletize these are
        the inbound load transfers requested at the session start (rising edge
        of the WS bracket, before any workorder). Returns EVERY matching
        picking id — a Combined-harvest session pulls in N rearing pallets, so
        there can be several open transfers, and each needs its own T-ONE
        request. Returns [] if there's nothing open (already requested on a
        prior cycle — the caller treats that as nothing-to-do, not a failure).

        Superseded the earlier single-picking `find_mo_transfer` (which
        returned only the first, so only one T-ONE ever fired). Per
        workflowHC.txt + the T-ONE-on-rising-edge rework (2026-07-21).
        """
        payload = {
            "domain": [
                ["move_ids.production_group_id.production_ids.id", "=", mo_id],
                ["state", "not in", ["done", "cancel"]],
            ],
            "fields": ["id", "name", "state"],
        }
        response = await client.post(
            "/stock.picking/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "hc_step3a_failed",
                mo_id=mo_id,
                status=response.status_code,
                body=response.text,
            )
            return []
        rows = response.json()
        if not rows:
            logger.info("hc_no_open_transfer", mo_id=mo_id)
            return []
        logger.info(
            "hc_transfers_found",
            mo_id=mo_id,
            count=len(rows),
            picking_ids=[r["id"] for r in rows],
        )
        return [r["id"] for r in rows]

    @staticmethod
    async def create_t1_transport(
        client: httpx.AsyncClient, picking_id: int
    ) -> bool:
        """Step 3b: fire the T-ONE transport button on the MO's transfer.

        Requests T-ONE to bring the load to the depal station (the inverse
        of palletize's send-away T-ONE tail). HTTP 200 is the success
        signal (mirrors palletize step 10). Per workflowHC.txt.
        """
        payload = {"ids": [picking_id]}
        response = await client.post(
            "/stock.picking/button_t1_create_transport", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "hc_step3b_failed", picking_id=picking_id, body=response.text
            )
            return False
        logger.info("hc_t1_transport_created", picking_id=picking_id)
        return True

    @staticmethod
    async def start_workorder(
        client: httpx.AsyncClient, wo_id: int
    ) -> bool:
        """Generic WO start (used for WO1..WO5 — steps 4, 9, 13, 18, 20)."""
        response = await client.post(
            "/mrp.workorder/button_start", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "hc_workorder_start_failed", wo_id=wo_id, body=response.text
            )
            return False
        logger.info("hc_workorder_started", wo_id=wo_id)
        return True

    @staticmethod
    async def finish_workorder(
        client: httpx.AsyncClient, wo_id: int
    ) -> bool:
        """Generic WO finish (used for WO1..WO5 — steps 5, 12, 14, 19, 21)."""
        response = await client.post(
            "/mrp.workorder/button_finish", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "hc_workorder_finish_failed", wo_id=wo_id, body=response.text
            )
            return False
        logger.info("hc_workorder_finished", wo_id=wo_id)
        return True

    @staticmethod
    async def find_lot_by_name(
        client: httpx.AsyncClient, name: str
    ) -> dict | None:
        """Step 6: resolve an RFID label (stock.lot.name) to its lot record.

        Returns the full row {id, name, product_id, location_id} so callers
        can inspect product / location without a follow-up read.
        """
        payload = {
            "domain": [["name", "=", name]],
            "fields": ["id", "name", "product_id", "location_id"],
            "limit": 1,
        }
        response = await client.post("/stock.lot/search_read", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_step6_failed",
                status=response.status_code,
                body=response.text,
            )
            return None
        rows = response.json()
        return rows[0] if rows else None

    @staticmethod
    async def find_lot_by_name_for_product(
        client: httpx.AsyncClient, name: str, product_name: str
    ) -> dict | None:
        """Resolve an RFID label to a lot OF A SPECIFIC PRODUCT.

        Scoped by product because serials collide across products in this
        Odoo (e.g. '00013' exists as BOTH a Pallet lot and a Rearing pallet
        production lot). The unscoped `find_lot_by_name` picks whichever the
        DB returns first, so binding it to the rearing-pallet raw move can
        fail with "The Lot/Serial number (…) is linked to another product".
        Always resolve the raw-consumption lot through this, scoped to the
        raw product, so we bind the RIGHT lot (or none). Returns the full row
        {id, name, product_id, location_id} or None.
        """
        payload = {
            "domain": [
                ["name", "=", name],
                ["product_id.name", "=", product_name],
            ],
            "fields": ["id", "name", "product_id", "location_id"],
            "limit": 1,
        }
        response = await client.post("/stock.lot/search_read", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_lot_lookup_failed",
                name=name, product_name=product_name,
                status=response.status_code, body=response.text,
            )
            return None
        rows = response.json()
        return rows[0] if rows else None

    @staticmethod
    async def find_raw_pallet_move(
        client: httpx.AsyncClient,
        mo_id: int,
        product_name: str = "Rearing pallet production",
    ) -> tuple[int | None, list]:
        """Step 7: locate the rearing-pallet raw consumption move on the MO.

        Returns (raw_move_id, existing_lot_ids). Resume-skip uses the
        existing list to avoid re-binding when a prior partial run already
        wrote a lot.
        """
        payload = {
            "domain": [
                ["raw_material_production_id", "=", mo_id],
                ["product_id.name", "=", product_name],
            ],
            "fields": ["id", "product_id", "state", "lot_ids"],
            "limit": 1,
        }
        response = await client.post(
            "/stock.move/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "hc_step7_failed",
                mo_id=mo_id,
                product_name=product_name,
                status=response.status_code,
                body=response.text,
            )
            return None, []
        rows = response.json()
        if not rows:
            logger.warning(
                "hc_no_raw_pallet_move",
                mo_id=mo_id, product_name=product_name,
            )
            return None, []
        return rows[0]["id"], rows[0].get("lot_ids", []) or []

    @staticmethod
    async def bind_lot_to_move(
        client: httpx.AsyncClient, move_id: int, lot_id: int
    ) -> bool:
        """Bind a single lot to a stock.move via the lot_ids many2many.

        Used at step 8 (rearing-pallet raw move) and step 17 (Protein-meal
        finished move). Same shape used elsewhere in this codebase
        (palletize step 6, HLF step 4 / step 10).
        """
        payload = {
            "ids": [move_id],
            "vals": {"lot_ids": [[6, 0, [lot_id]]]},
        }
        response = await client.post("/stock.move/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_bind_lot_failed",
                move_id=move_id, lot_id=lot_id, body=response.text,
            )
            return False
        logger.info("hc_lot_bound", move_id=move_id, lot_id=lot_id)
        return True

    @staticmethod
    async def bind_lots_to_move(
        client: httpx.AsyncClient, move_id: int, lot_ids: list[int]
    ) -> bool:
        """Bind MANY lots to a stock.move in one write (session close).

        A WS session consumes N rearing pallets (one per qbBatchDone), so the
        single "Combined harvest" MO's raw move takes all N scanned RFID lots
        at once via the `lot_ids` many2many replace-command `[[6, 0, [...]]]`.
        (OPEN — Odoo model: confirm the raw move accepts N lots; if the MO is
        genuinely one rearing pallet, this needs a per-RFID MO loop instead.)
        """
        payload = {
            "ids": [move_id],
            "vals": {"lot_ids": [[6, 0, list(lot_ids)]]},
        }
        response = await client.post("/stock.move/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_bind_lots_failed",
                move_id=move_id, lot_ids=lot_ids, body=response.text,
            )
            return False
        logger.info(
            "hc_lots_bound", move_id=move_id, count=len(lot_ids), lot_ids=lot_ids
        )
        return True

    @staticmethod
    async def set_weight_end(
        client: httpx.AsyncClient, lot_id: int, weight_end: float
    ) -> bool:
        """Stamp the per-pallet settled weight onto the rearing-pallet lot.

        Mirrors HLF's `DepalletizingSequence.set_weight_end` — a plain
        `/stock.lot/write` of the `weight_end` field (confirmed to exist on
        stock.lot with the Odoo designer, 2026-07-24). Closes the per-pallet
        weight delta that palletize opened via `set_weight_on_lot`
        (`weight_start`). HC binds N rearing-pallet lots per session, so this
        is called once per bound lot with that batch's stabilized weight.

        Best-effort: a failed write is logged and returns False, but the HC
        caller does NOT abort the MO close on it — the settled weight is
        supplementary (HC has always treated weight as non-blocking).
        """
        payload = {"ids": [lot_id], "vals": {"weight_end": weight_end}}
        response = await client.post("/stock.lot/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_weight_end_failed",
                lot_id=lot_id,
                weight_end=weight_end,
                body=response.text,
            )
            return False
        logger.info(
            "hc_lot_weight_end_set", lot_id=lot_id, weight_end=weight_end
        )
        return True

    @staticmethod
    async def find_byproduct_moves(
        client: httpx.AsyncClient,
        mo_id: int,
        product_names: tuple[str, ...] = ("Pallet", "Protein meal - big bag"),
    ) -> list[dict]:
        """Step 15: locate finished by-product moves on the HC MO.

        Returns a list of rows {id, product_id, lot_ids, state} — one per
        matching by-product. The orchestrator picks the Protein-meal row
        for steps 16/17 (lot create + bind).
        """
        payload = {
            "domain": [
                ["production_id", "=", mo_id],
                ["product_id.name", "in", list(product_names)],
            ],
            "fields": ["id", "product_id", "lot_ids", "state"],
        }
        response = await client.post(
            "/stock.move/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "hc_step15_failed",
                mo_id=mo_id,
                product_names=product_names,
                status=response.status_code,
                body=response.text,
            )
            return []
        return response.json()

    @staticmethod
    async def create_lot(
        client: httpx.AsyncClient,
        product_id: int,
        name: str,
    ) -> int | None:
        """Step 16: create a stock.lot for a given product.

        Volare's REST returns either [id] or id from /stock.lot/create —
        callers must handle both forms (mirrors the parse in HLF
        step 10 / test_depal_harvest).
        """
        payload = {
            "vals_list": [{"product_id": product_id, "name": name}],
        }
        response = await client.post("/stock.lot/create", json=payload)
        if response.status_code != 200:
            logger.error(
                "hc_step16_failed",
                product_id=product_id, name=name,
                body=response.text,
            )
            return None
        body = response.json()
        lot_id = body[0] if isinstance(body, list) else body
        if not isinstance(lot_id, int):
            logger.error(
                "hc_step16_unexpected_response", response_body=body,
            )
            return None
        logger.info(
            "hc_lot_created",
            lot_id=lot_id, product_id=product_id, name=name,
        )
        return lot_id

    @staticmethod
    async def mark_done(
        client: httpx.AsyncClient, mo_ids: list[int]
    ) -> bool:
        """Step 22: button_mark_done on the HC MO(s)."""
        response = await client.post(
            "/mrp.production/button_mark_done", json={"ids": mo_ids}
        )
        if response.status_code != 200:
            logger.error(
                "hc_step22_failed", mo_ids=mo_ids, body=response.text
            )
            return False
        logger.info("hc_mos_marked_done", count=len(mo_ids), mo_ids=mo_ids)
        return True
