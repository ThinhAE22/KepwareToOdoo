"""Async REST primitives for the Harvest Larvae & Frass (HLF) depalletize
sequence — the single-workorder Harvest MO that consumes a Rearing Pallet.

DepalletizingSequence is a collection of static REST helpers — one per
numbered step below. Mirrors PalletizingSequence in the palletize package,
but for product "Harvest - larvae & frass" (operator scanned an RFID at
the depal scale to identify which pallet). For the multi-WO Combined
Harvest BOM-004to008, see depalletize_HC/.

    Step 1: find_harvest_mo               — /mrp.production/search_read
            (filter: product_name; default "Harvest - larvae & frass",
             state in [confirmed, progress]; optional mo_id pin)
    Step 2: find_lot_by_name              — /stock.lot/search_read
            Resolve the scanned RFID label to a stock.lot.
    Step 3: set_weight_end                — /stock.lot/write
            Stamp the depal-scale reading onto the consumed lot's
            `weight_end` field, closing the per-pallet weight delta
            (weight_start at palletize → weight_end at depal).
    Step 4: find_raw_pallet_move          — /stock.move/search_read
            The MO's "Rearing pallet production" raw consumption move.
    Step 5: bind_raw_pallet_lot           — /stock.move/write
            Bind the scanned lot to the raw move's lot_ids so step 11
            (mark_done) has a Lot/Serial Number to consume.
    Step 6: set_qty_producing             — /mrp.production/write
                                            {"vals": {"qty_producing": 1}}
    Step 7: start_workorder               — /mrp.workorder/button_start
    Step 8: finish_workorder              — /mrp.workorder/button_finish
    Step 9: find_pallet_byproduct_move    — /stock.move/search_read
            The MO's "Pallet" by-product (empty pallet) finished move.
    Step 10: create_and_bind_empty_pallet_lot
                                          — /stock.lot/create + /stock.move/write
            Create a Pallet lot and bind it to the by-product move.
            Without this, mark_done fails with `UserError: You need to
            supply a Lot/Serial Number for product: Pallet`. The lot
            lands at the move's location_dest_id (set by the Harvest BOM)
            when mark_done completes.
    Step 11: mark_done                    — /mrp.production/button_mark_done

Orchestration (stage handlers, run state, resume skips) lives in the
sibling `depalletize_HLF_staged.py`, with trigger wiring in
`output_adapter/odoo_routers/workflows/depalletize_HLF_workflow.py`.
"""

import httpx
import structlog

logger = structlog.get_logger()


class DepalletizingSequence:
    """Odoo REST primitives shared by every depalletize / harvest variant."""

    @staticmethod
    async def find_harvest_mo(
        client: httpx.AsyncClient,
        product_name: str = "Harvest - larvae & frass",
        mo_id: int | None = None,
    ) -> dict[int, dict]:
        """Step 1: confirmed/in-progress Harvest MOs by product name.

        Returns {mo_id: {display_name, product_id, state, workorder_ids,
        move_raw_ids, move_finished_ids, lot_producing_ids}}.

        If `mo_id` is provided, the result is restricted to that single MO
        (still gated by product_name + state). Useful for tests and for
        runtime scenarios where multiple Harvest MOs are confirmed
        concurrently and the workflow already knows which one it wants.
        """
        domain: list = [
            ["product_id.name", "=", product_name],
            ["state", "in", ["confirmed", "progress"]],
        ]
        if mo_id is not None:
            domain.append(["id", "=", mo_id])
        payload = {
            "domain": domain,
            "fields": [
                "display_name",
                "product_id",
                "state",
                "workorder_ids",
                "move_raw_ids",
                "move_finished_ids",
                "lot_producing_ids",
            ],
            "limit": 20,
        }
        response = await client.post("/mrp.production/search_read", json=payload)
        if response.status_code != 200:
            logger.error(
                "depal_step1_failed",
                status=response.status_code,
                body=response.text,
            )
            return {}
        return {
            mo["id"]: {
                "display_name": mo["display_name"],
                "product_id": mo["product_id"],
                "state": mo["state"],
                "workorder_ids": mo.get("workorder_ids", []) or [],
                "move_raw_ids": mo.get("move_raw_ids", []) or [],
                "move_finished_ids": mo.get("move_finished_ids", []) or [],
                "lot_producing_ids": mo.get("lot_producing_ids", []) or [],
            }
            for mo in response.json()
        }

    @staticmethod
    async def find_lot_by_name(
        client: httpx.AsyncClient, name: str
    ) -> dict | None:
        """Step 2: resolve an RFID label (stock.lot.name) to its lot record.

        Returns the full row {id, name, product_id, quant_ids, location_id}
        so callers can inspect product / location without a follow-up read.
        """
        payload = {
            "domain": [["name", "=", name]],
            "fields": ["id", "name", "product_id", "quant_ids", "location_id"],
            "limit": 1,
        }
        response = await client.post("/stock.lot/search_read", json=payload)
        if response.status_code != 200:
            logger.error(
                "depal_step2_failed",
                status=response.status_code,
                body=response.text,
            )
            return None
        rows = response.json()
        return rows[0] if rows else None

    @staticmethod
    async def set_weight_end(
        client: httpx.AsyncClient, lot_id: int, weight_end: float
    ) -> bool:
        """Step 3: stamp the depal-scale reading onto the lot's weight_end.

        Closes the per-pallet weight delta started by palletize's
        `set_weight_on_lot` (which writes `weight_start`). Mirrors that call
        but on the consumed lot, at parse time — before the workorder runs.
        """
        payload = {"ids": [lot_id], "vals": {"weight_end": weight_end}}
        response = await client.post("/stock.lot/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "depal_step3_failed",
                lot_id=lot_id,
                weight_end=weight_end,
                body=response.text,
            )
            return False
        logger.info(
            "depal_lot_weight_end_set", lot_id=lot_id, weight_end=weight_end
        )
        return True

    @staticmethod
    async def find_raw_pallet_move(
        client: httpx.AsyncClient,
        mo_id: int,
        product_name: str = "Rearing pallet production",
    ) -> tuple[int | None, list]:
        """Step 4: locate the raw consumption move that takes the rearing pallet.

        Returns (raw_move_id, existing_lot_ids). The orchestrator uses the
        existing list to skip step 5 on resume runs (move already has a lot
        bound from a prior partial sequence).
        """
        payload = {
            "domain": [
                ["raw_material_production_id", "=", mo_id],
                ["product_id.name", "=", product_name],
            ],
            "fields": [
                "id", "product_id", "state",
                "lot_ids", "move_line_ids",
                "location_id", "location_dest_id",
            ],
            "limit": 1,
        }
        response = await client.post(
            "/stock.move/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "depal_step4_failed",
                mo_id=mo_id,
                product_name=product_name,
                status=response.status_code,
                body=response.text,
            )
            return None, []
        rows = response.json()
        if not rows:
            logger.warning(
                "depal_no_raw_pallet_move",
                mo_id=mo_id,
                product_name=product_name,
            )
            return None, []
        return rows[0]["id"], rows[0].get("lot_ids", []) or []

    @staticmethod
    async def bind_raw_pallet_lot(
        client: httpx.AsyncClient, raw_move_id: int, lot_id: int
    ) -> bool:
        """Step 5: bind the scanned RFID lot to the rearing-pallet raw move.

        Without a stock.lot bound to the raw consumption move, mark_done on
        a lot-tracked product fails with `UserError: You need to supply a
        Lot/Serial Number for product: ...`. This step closes that gap by
        writing the lot to the move's lot_ids many2many — same shape as
        palletize step 6 (assign_pallet_serial_number) and the depal-harvest
        by-product binding pattern.

        Verified on Volare's beta Odoo: cross-location binding works
        (lot at WH/WS1-LS bound to a move sourcing from WH/WS3-SS, no
        manual stock transfer required).
        """
        payload = {
            "ids": [raw_move_id],
            "vals": {"lot_ids": [[6, 0, [lot_id]]]},
        }
        response = await client.post("/stock.move/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "depal_step5_failed",
                raw_move_id=raw_move_id,
                lot_id=lot_id,
                body=response.text,
            )
            return False
        logger.info(
            "depal_raw_lot_bound", raw_move_id=raw_move_id, lot_id=lot_id
        )
        return True

    @staticmethod
    async def set_qty_producing(
        client: httpx.AsyncClient, mo_id: int, qty: float = 1.0
    ) -> bool:
        """Step 6: qty_producing=1 (one rearing pallet per harvest cycle)."""
        payload = {"ids": [mo_id], "vals": {"qty_producing": qty}}
        response = await client.post("/mrp.production/write", json=payload)
        if response.status_code != 200:
            logger.error(
                "depal_step6_failed",
                mo_id=mo_id,
                qty=qty,
                body=response.text,
            )
            return False
        logger.info("depal_qty_producing_set", mo_id=mo_id, qty=qty)
        return True

    @staticmethod
    async def start_workorder(client: httpx.AsyncClient, wo_id: int) -> bool:
        """Step 7: button_start the harvest workorder."""
        response = await client.post(
            "/mrp.workorder/button_start", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "depal_step7_failed", wo_id=wo_id, body=response.text
            )
            return False
        logger.info("depal_workorder_started", wo_id=wo_id)
        return True

    @staticmethod
    async def finish_workorder(client: httpx.AsyncClient, wo_id: int) -> bool:
        """Step 8: button_finish the harvest workorder."""
        response = await client.post(
            "/mrp.workorder/button_finish", json={"ids": [wo_id]}
        )
        if response.status_code != 200:
            logger.error(
                "depal_step8_failed", wo_id=wo_id, body=response.text
            )
            return False
        logger.info("depal_workorder_finished", wo_id=wo_id)
        return True

    @staticmethod
    async def find_pallet_byproduct_move(
        client: httpx.AsyncClient,
        mo_id: int,
        product_name: str = "Pallet",
    ) -> tuple[int | None, list]:
        """Step 9: locate the Pallet by-product finished move on the harvest MO.

        Returns (finished_move_id, existing_lot_ids). The orchestrator uses
        the existing list to skip step 10 on resume runs (move already has a
        Pallet lot bound from a prior partial sequence). Returns (None, [])
        if the MO has no Pallet by-product on its BOM.
        """
        payload = {
            "domain": [
                ["production_id", "=", mo_id],
                ["product_id.name", "=", product_name],
            ],
            "fields": ["id", "product_id", "state", "lot_ids", "location_dest_id"],
            "limit": 1,
        }
        response = await client.post(
            "/stock.move/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "depal_step9_failed",
                mo_id=mo_id,
                product_name=product_name,
                status=response.status_code,
                body=response.text,
            )
            return None, []
        rows = response.json()
        if not rows:
            logger.warning(
                "depal_no_pallet_byproduct_move",
                mo_id=mo_id,
                product_name=product_name,
            )
            return None, []
        return rows[0]["id"], rows[0].get("lot_ids", []) or []

    @staticmethod
    async def create_and_bind_empty_pallet_lot(
        client: httpx.AsyncClient,
        finished_move_id: int,
        name: str,
        product_name: str = "Pallet",
    ) -> int | None:
        """Step 10: create an empty-pallet stock.lot and bind it to the finished move.

        Without a lot on the lot-tracked Pallet by-product, step 11
        (mark_done) errors with `UserError: You need to supply a
        Lot/Serial Number for product: Pallet`. This step closes that
        gap by creating a fresh Pallet lot and binding it to the
        by-product's finished move via the same lot_ids many2many shape
        used elsewhere in this codebase.

        The lot lands at the move's location_dest_id (set by the Harvest
        BOM) automatically when mark_done runs the move chain — no
        separate transfer step is needed.

        Returns the new stock.lot id on success, None on failure.
        """
        # Resolve product id by name.
        prod_resp = await client.post(
            "/product.product/search_read",
            json={
                "domain": [["name", "=", product_name]],
                "fields": ["id"],
                "limit": 1,
            },
        )
        if prod_resp.status_code != 200:
            logger.error(
                "depal_pallet_product_lookup_failed",
                product_name=product_name,
                body=prod_resp.text,
            )
            return None
        prod_rows = prod_resp.json()
        if not prod_rows:
            logger.warning(
                "depal_pallet_product_not_found", product_name=product_name
            )
            return None
        product_id = prod_rows[0]["id"]

        # Create the lot.
        create = await client.post(
            "/stock.lot/create",
            json={"vals_list": [{"product_id": product_id, "name": name}]},
        )
        if create.status_code != 200:
            logger.error(
                "depal_step10_create_failed",
                name=name,
                product_id=product_id,
                body=create.text,
            )
            return None
        body = create.json()
        # Volare's REST returns either [id] or id; mirror depal_harvest's parse.
        lot_id = body[0] if isinstance(body, list) else body
        if not isinstance(lot_id, int):
            logger.error(
                "depal_step10_create_unexpected_response",
                response_body=body,
            )
            return None

        # Bind the new lot to the finished by-product move.
        assign = await client.post(
            "/stock.move/write",
            json={
                "ids": [finished_move_id],
                "vals": {"lot_ids": [[6, 0, [lot_id]]]},
            },
        )
        if assign.status_code != 200:
            logger.error(
                "depal_step10_bind_failed",
                lot_id=lot_id,
                finished_move_id=finished_move_id,
                body=assign.text,
            )
            return None

        logger.info(
            "depal_empty_pallet_lot_bound",
            lot_id=lot_id,
            name=name,
            finished_move_id=finished_move_id,
        )
        return lot_id

    @staticmethod
    async def mark_done(
        client: httpx.AsyncClient, mo_ids: list[int]
    ) -> bool:
        """Step 11: button_mark_done on the harvest MO(s)."""
        response = await client.post(
            "/mrp.production/button_mark_done", json={"ids": mo_ids}
        )
        if response.status_code != 200:
            logger.error(
                "depal_step11_failed", mo_ids=mo_ids, body=response.text
            )
            return False
        logger.info("depal_mos_marked_done", count=len(mo_ids), mo_ids=mo_ids)
        return True

    @staticmethod
    async def find_downstream_pickings(
        client: httpx.AsyncClient, mo_name: str
    ) -> list[dict]:
        """Step 12: locate the downstream stock.picking(s) created by the MO.

        After mark_done on the depal MO, the finished moves may chain into
        downstream pickings (e.g., move the harvested larvae from the depal
        station to the dryer infeed). Those pickings sit in `assigned` /
        `confirmed` state until someone validates them.

        Returns the picking rows whose `origin` equals the MO's display
        name and whose state is still validate-able. Empty list means no
        downstream chain — caller can treat that as success.
        """
        payload = {
            "domain": [
                ["origin", "=", mo_name],
                ["state", "in", ["assigned", "confirmed"]],
            ],
            "fields": ["id", "name", "state", "origin"],
        }
        response = await client.post(
            "/stock.picking/search_read", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "depal_step12_find_pickings_failed",
                mo_name=mo_name,
                status=response.status_code,
                body=response.text,
            )
            return []
        return response.json() or []

    @staticmethod
    async def validate_picking(
        client: httpx.AsyncClient, picking_id: int
    ) -> bool:
        """Step 13: button_validate one stock.picking.

        Transfers the picking — equivalent to the operator hitting
        Validate in the Odoo UI. Idempotent failure handling: a picking
        that's already 'done' returns 200 with no state change in Odoo's
        REST surface, so callers don't need to pre-filter on state beyond
        what find_downstream_pickings already does.
        """
        response = await client.post(
            "/stock.picking/button_validate", json={"ids": [picking_id]}
        )
        if response.status_code != 200:
            logger.error(
                "depal_step13_validate_failed",
                picking_id=picking_id,
                body=response.text,
            )
            return False
        logger.info("depal_picking_validated", picking_id=picking_id)
        return True
