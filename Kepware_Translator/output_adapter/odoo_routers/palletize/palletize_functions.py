"""Odoo REST primitives for the palletize sequence.

PalletizingSequence is a collection of static REST helpers — one per
numbered step below. The helpers are product-agnostic: the same calls
drive every rearing-pallet variant (production, pupae, incubation, ...).
Each PalletizeWorkflow instance passes its `product_name` into the
search call (step 1 / backorder lookup); the rest of the steps work on
the resolved mo_id/wo_id and don't care which variant they're for.

Orchestration (trigger wiring, state, auto-chaining) lives in
palletize_workflow.py; the per-pallet step runner is in
palletize_sequence.py.

This is the "new palletize workflow" (2026-06-17 rework): the middleware
validates the component pick itself and creates the producing lot from
the operator's RFID, instead of relying on a manual stock-transfer the
operator had to perform in Odoo beforehand.

    Step 1: read_mo_product_and_pickings — /mrp.production/read
            Reads product_id (to scope the RFID lot) and picking_ids
            (the component pick to validate now, and the outgoing T-ONE
            picking read again at the end).

    Step 2: assign_picking  — /stock.picking/action_assign
    Step 3: validate_picking — /stock.picking/button_validate
            Steps 2+3 complete the "Pick Components" transfer for any MO
            picking still in `assigned`/`confirmed`. This replaces the old
            manual-transfer prerequisite — the middleware consumes the
            components itself instead of aborting when no lot was pre-bound.

    Step 4: start_operation_single  — /mrp.workorder/button_start
    Step 5: finish_operation_single — /mrp.workorder/button_finish

    Step 6a: find_or_create_lot — /stock.lot/search_read (+ /stock.lot/create)
            Find or create the RFID stock.lot, scoped to the produced product.
    Step 6b: set_producing_lot — /mrp.production/write
            {"lot_producing_ids": [[6, 0, [lot_id]]]}
            Bind that lot as the MO's producing lot BEFORE mark_done, so the
            produced unit carries the operator's RFID rather than an
            auto-generated lot Odoo would otherwise materialize.

    Step 7: done_mark_operation — /mrp.production/button_mark_done

    Step 8: read_producing_lot + set_weight_on_lot
            — /mrp.production/read (lot_producing_ids) then /stock.lot/write
            Re-read the producing lot off the done MO and stamp weight_start.

    Step 9: read_mo_picking_ids — /mrp.production/read (returns picking_ids)
    Step 10: create_t1_transport — /stock.picking/button_t1_create_transport
            Fire T-ONE on the outgoing (last) picking.

Read example at https://thinh-tran-15291b61-2631591.postman.co/workspace/Thinh-Tran's-Workspace~476b160a-4e69-4720-8d6f-fe86261ea952/folder/53883803-d754dbcf-4624-40ee-a14f-0d90ebbbe7e8?action=share&source=copy-link&creator=53883803
"""

import httpx
import structlog

logger = structlog.get_logger()


class PalletizingSequence:
    """Odoo REST primitives shared by every rearing-pallet palletize variant."""

    @staticmethod
    async def find_produce_product_order(
        client: httpx.AsyncClient,
        product_name: str = "Rearing pallet production",
    ) -> dict[int, dict]:
        payload = {
            "domain": [
                ["product_id.name", "=", product_name],
                ["state", "in", ["confirmed", "progress"]],
            ],
            "fields": [
                "display_name",
                "product_id",
                "product_qty",
                "workorder_ids",
                "picking_ids",
            ],
            "limit": 20,
        }
        response = await client.post("/mrp.production/search_read", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step1_failed", status=response.status_code, body=response.text)
            return {}
        return {
            mo["id"]: {
                "display_name": mo["display_name"],
                "product_id": mo["product_id"],
                "product_qty": mo["product_qty"],
                "workorder_ids": mo["workorder_ids"],
                "picking_ids": mo.get("picking_ids", []) or [],
            }
            for mo in response.json()
        }

    @staticmethod
    async def find_oldest_station_order(
        client: httpx.AsyncClient,
        product_names: tuple[str, ...],
        picking_type_name: str,
        exclude_mo_ids: list[int] | None = None,
    ) -> dict[int, dict]:
        """Station-scoped MO lookup for the real-tag palletize stations.

        The station lives on the MO's operation type ("Palletizing (WS1)" /
        "Palletizing (WS2)"); the product comes from the Openness selection.
        MOs are made one pallet each (qty=1) and palletized in order, so the
        oldest-created open MO not already queued (`exclude_mo_ids`) is the
        one for the pallet just strapped.

        Returns at most one MO, same shape as `find_produce_product_order`.
        """
        domain = [
            ["product_id.name", "in", list(product_names)],
            ["state", "in", ["confirmed", "progress"]],
            ["picking_type_id.name", "=", picking_type_name],
        ]
        if exclude_mo_ids:
            domain.append(["id", "not in", list(exclude_mo_ids)])
        payload = {
            "domain": domain,
            "fields": [
                "display_name",
                "product_id",
                "product_qty",
                "workorder_ids",
                "picking_ids",
            ],
            "order": "create_date asc, id asc",
            "limit": 1,
        }
        response = await client.post("/mrp.production/search_read", json=payload)
        if response.status_code != 200:
            logger.error(
                "odoo_station_mo_lookup_failed",
                station=picking_type_name,
                status=response.status_code,
                body=response.text,
            )
            return {}
        return {
            mo["id"]: {
                "display_name": mo["display_name"],
                "product_id": mo["product_id"],
                "product_qty": mo["product_qty"],
                "workorder_ids": mo["workorder_ids"],
                "picking_ids": mo.get("picking_ids", []) or [],
            }
            for mo in response.json()
        }

    @staticmethod
    async def find_store_picking(
        client: httpx.AsyncClient,
        picking_ids: list[int],
        store_picking_type: str,
    ) -> int | None:
        """The MO's open T-ONE store transfer ("Store Rearing Pallet WSx").

        Created together with the MO. Matched on the picking type name (the
        read returns the display name, e.g. "Volare Oy: Store Rearing Pallet
        WS1", so match the suffix) and on not being done/cancelled yet.
        """
        picks = await PalletizingSequence.read_pickings(client, picking_ids)
        for p in picks:
            ptype = p.get("picking_type_id") or [None, ""]
            if str(ptype[1]).endswith(store_picking_type) and p.get("state") not in (
                "done", "cancel"
            ):
                return p["id"]
        logger.warning(
            "odoo_store_picking_not_found",
            picking_ids=picking_ids,
            store_picking_type=store_picking_type,
            pickings=[(p.get("name"), p.get("state"), p.get("picking_type_id")) for p in picks],
        )
        return None

    @staticmethod
    async def read_mo_product_and_pickings(
        client: httpx.AsyncClient, mo_id: int
    ) -> tuple[int | None, list[int]]:
        """Step 1: read the produced product_id + the MO's picking_ids.

        product_id scopes the RFID stock.lot in step 6a (lots are per
        product); picking_ids feed the component-pick validation in
        steps 2+3 and the T-ONE dispatch in steps 9+10.

        Returns (product_id, picking_ids). product_id is None if the MO
        can't be read.
        """
        payload = {
            "ids": [mo_id],
            "fields": ["id", "product_id", "state", "picking_ids"],
        }
        response = await client.post("/mrp.production/read", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step1_read_failed", mo_id=mo_id, body=response.text)
            return None, []
        data = response.json()
        if not data:
            logger.warning("odoo_step1_mo_not_found", mo_id=mo_id)
            return None, []
        row = data[0]
        product = row.get("product_id") or None
        product_id = product[0] if product else None
        picking_ids = row.get("picking_ids", []) or []
        return product_id, picking_ids

    @staticmethod
    async def read_pickings(
        client: httpx.AsyncClient, picking_ids: list[int]
    ) -> list[dict]:
        """Read state for a set of pickings (used to find the ones to validate)."""
        if not picking_ids:
            return []
        payload = {
            "ids": picking_ids,
            "fields": ["id", "name", "state", "picking_type_id"],
        }
        response = await client.post("/stock.picking/read", json=payload)
        if response.status_code != 200:
            logger.error("odoo_read_pickings_failed", body=response.text)
            return []
        return response.json() or []

    @staticmethod
    async def assign_picking(client: httpx.AsyncClient, picking_id: int) -> bool:
        """Step 2: reserve stock for a picking (UI "Check Availability")."""
        response = await client.post(
            "/stock.picking/action_assign", json={"ids": [picking_id]}
        )
        if response.status_code != 200:
            logger.error("odoo_step2_failed", picking_id=picking_id, body=response.text)
            return False
        logger.info("odoo_picking_assigned", picking_id=picking_id)
        return True

    @staticmethod
    async def validate_picking(client: httpx.AsyncClient, picking_id: int) -> bool:
        """Step 3: validate a picking (UI "Validate" — completes the transfer).

        button_validate may return an `ir.actions.act_window` wizard
        (immediate-transfer / backorder confirmation) on HTTP 200. We
        treat any 200 as success and log the wizard case so it's visible;
        the components are committed in the common path.
        """
        response = await client.post(
            "/stock.picking/button_validate", json={"ids": [picking_id]}
        )
        if response.status_code != 200:
            logger.error("odoo_step3_failed", picking_id=picking_id, body=response.text)
            return False
        try:
            body = response.json()
        except ValueError:
            body = None
        if isinstance(body, dict) and str(body.get("type", "")).startswith("ir.actions"):
            logger.warning(
                "odoo_picking_validate_wizard",
                picking_id=picking_id,
                res_model=body.get("res_model"),
                note="button_validate returned a wizard action — may need confirm",
            )
        logger.info("odoo_picking_validated", picking_id=picking_id)
        return True

    @staticmethod
    async def start_operation_single(
        client: httpx.AsyncClient, wo_id: int, mo_name: str = ""
    ) -> bool:
        response = await client.post("/mrp.workorder/button_start", json={"ids": [wo_id]})
        if response.status_code != 200:
            logger.error("odoo_step4_failed", wo_id=wo_id, mo_name=mo_name, body=response.text)
            return False
        logger.info("odoo_workorder_started", wo_id=wo_id, mo_name=mo_name)
        return True

    @staticmethod
    async def finish_operation_single(
        client: httpx.AsyncClient, wo_id: int, mo_name: str = ""
    ) -> bool:
        response = await client.post("/mrp.workorder/button_finish", json={"ids": [wo_id]})
        if response.status_code != 200:
            logger.error("odoo_step5_failed", wo_id=wo_id, mo_name=mo_name, body=response.text)
            return False
        logger.info("odoo_workorder_finished", wo_id=wo_id, mo_name=mo_name)
        return True

    @staticmethod
    async def find_or_create_lot(
        client: httpx.AsyncClient, name: str, product_id: int
    ) -> int | None:
        """Step 6a: find the RFID stock.lot for `product_id`, or create it.

        Lots are scoped per product, so the search is constrained to both
        the RFID name AND the produced product. Returns the lot id, or
        None if neither the lookup nor the create succeeds.
        """
        search = await client.post(
            "/stock.lot/search_read",
            json={
                "domain": [["name", "=", name], ["product_id", "=", product_id]],
                "fields": ["id", "name"],
                "limit": 1,
            },
        )
        if search.status_code != 200:
            logger.error("odoo_step6a_search_failed", name=name, body=search.text)
            return None
        rows = search.json()
        if rows:
            lot_id = rows[0]["id"]
            logger.info("odoo_lot_found", lot_id=lot_id, name=name, product_id=product_id)
            return lot_id

        created = await client.post(
            "/stock.lot/create",
            json={"vals_list": [{"name": name, "product_id": product_id}]},
        )
        if created.status_code != 200:
            logger.error("odoo_step6a_create_failed", name=name, body=created.text)
            return None
        body = created.json()
        lot_id = body[0] if isinstance(body, list) else body
        logger.info("odoo_lot_created", lot_id=lot_id, name=name, product_id=product_id)
        return lot_id

    @staticmethod
    async def set_producing_lot(
        client: httpx.AsyncClient, mo_id: int, lot_id: int
    ) -> bool:
        """Step 6b: bind the RFID lot as the MO's producing lot.

        Writing the producing lot before mark_done makes the produced unit
        carry the operator's RFID lot instead of an auto-generated one.

        This Odoo instance exposes the producing lot as the plural
        many2many ``lot_producing_ids`` (read in spec step 1) — the
        singular ``lot_producing_id`` does not exist on ``mrp.production``
        here — so the write uses the same ``[[6, 0, [lot_id]]]`` replace
        command this codebase uses for every other lot_ids binding.
        """
        payload = {"ids": [mo_id], "vals": {"lot_producing_ids": [[6, 0, [lot_id]]]}}
        response = await client.post("/mrp.production/write", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step6b_failed", mo_id=mo_id, lot_id=lot_id, body=response.text)
            return False
        logger.info("odoo_producing_lot_set", mo_id=mo_id, lot_id=lot_id)
        return True

    @staticmethod
    async def done_mark_operation(client: httpx.AsyncClient, mo_ids: list[int]) -> bool:
        response = await client.post("/mrp.production/button_mark_done", json={"ids": mo_ids})
        if response.status_code != 200:
            logger.error("odoo_step7_failed", mo_ids=mo_ids, body=response.text)
            return False
        logger.info("odoo_mos_marked_done", count=len(mo_ids), mo_ids=mo_ids)
        return True

    @staticmethod
    async def read_producing_lot(
        client: httpx.AsyncClient, mo_id: int
    ) -> int | None:
        """Step 8 (read half): read lot_producing_ids off the done MO.

        After mark_done this is the lot the weight gets stamped onto.
        ``lot_producing_ids`` is the plural many2many on this Odoo (the
        singular ``lot_producing_id`` does not exist) — a read returns a
        list of lot ids, so we take the first. Returns the lot id, or
        None if the MO has no producing lot.
        """
        payload = {"ids": [mo_id], "fields": ["id", "lot_producing_ids"]}
        response = await client.post("/mrp.production/read", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step8_read_failed", mo_id=mo_id, body=response.text)
            return None
        data = response.json()
        if not data:
            return None
        lot = data[0].get("lot_producing_ids") or None
        return lot[0] if lot else None

    @staticmethod
    async def set_weight_on_lot(client: httpx.AsyncClient, lot_id: int, weight: float) -> bool:
        """Step 8 (write half): stamp weight_start on the producing lot."""
        payload = {"ids": [lot_id], "vals": {"weight_start": weight}}
        response = await client.post("/stock.lot/write", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step8_write_failed", lot_id=lot_id, weight=weight, body=response.text)
            return False
        logger.info("odoo_lot_weight_set", lot_id=lot_id, weight=weight)
        return True

    @staticmethod
    async def read_mo_picking_ids(
        client: httpx.AsyncClient, mo_id: int
    ) -> list[int]:
        """Step 9: read picking_ids from the done MO (step 10 fires T-ONE on the last)."""
        payload = {"ids": [mo_id], "fields": ["id", "picking_ids"]}
        response = await client.post("/mrp.production/read", json=payload)
        if response.status_code != 200:
            logger.error("odoo_step9_failed", mo_id=mo_id, body=response.text)
            return []
        data = response.json()
        if not data:
            logger.warning("odoo_step9_mo_not_found", mo_id=mo_id)
            return []
        picking_ids = data[0].get("picking_ids", []) or []
        logger.info("odoo_mo_picking_ids_read", mo_id=mo_id, picking_ids=picking_ids)
        return picking_ids

    @staticmethod
    async def create_t1_transport(
        client: httpx.AsyncClient, picking_id: int
    ) -> bool:
        """Step 10: fire the T-ONE transport button on the MO's outgoing picking."""
        payload = {"ids": [picking_id]}
        response = await client.post(
            "/stock.picking/button_t1_create_transport", json=payload
        )
        if response.status_code != 200:
            logger.error(
                "odoo_step10_failed", picking_id=picking_id, body=response.text
            )
            return False
        logger.info("odoo_t1_transport_created", picking_id=picking_id)
        return True
