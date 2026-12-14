"""Palletize station workflow — real-tag stations (LWT_WS.WS1 / WS2).

Process per pallet (in order):
    MO (made + confirmed by an operator; its T-ONE store transfer is created
    with it; components predefined) -> Openness selection (product + station
    BOOLs) -> xRobotPalDone -> xStrapDone -> RFID -> weight -> xAGV_Complete

What the middleware does:
    xStrapDone    : check the selection, pick the oldest open MO of the selected
                    product at this station ("Palletizing (WSx)") that isn't
                    queued yet, put the pallet at the BACK of the station queue
                    (`mo_pinned`) and send the MO's store transfer to T-ONE.
    RFID + weight : detected by PalletReadingRecorder -> `pallet_readings`
                    (the scale is far after the strapping, so several strapped
                    pallets can be on their way).
    xAGV_Complete : finish the pallet at the FRONT of the queue with the oldest
                    unclaimed first-of-pallet reading taken after its strap
                    (FIFO — pallets keep their order). Missing data ->
                    placeholders (weight 99999, RFID no_rfid_<MO>). The pallet
                    leaves the queue whether or not Odoo succeeded.

The queue lives in PostgreSQL (`palletize_cycle_events`, insert-only), so it
survives restarts and every pallet can be traced / finished by hand.

Safety switch: with PALLETIZE_STATION_ODOO=false (default) nothing is written
to Odoo — the MO lookup still runs (read-only), the queue events are still
written, and every Odoo action is logged as `palletize_dry_run`.

Invalid selection (no product BOOL, more than one, or the station BOOL off)
-> nothing happens, `palletize_selection_invalid` is logged (procedure issue).
"""

import json
import uuid
from datetime import datetime

import httpx
import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import DispatchContext
from output_adapter.adapters.postgres_adapter import PostgresDispatchContext
from output_adapter.odoo_routers.palletize.palletize_functions import (
    PalletizingSequence,
)
from output_adapter.odoo_routers.palletize.palletize_sequence import (
    finish_palletize_mo,
    request_store_transport,
)

logger = structlog.get_logger()

# Openness selection key -> exact Odoo product name ("Empty Box pallet" has a
# capital B in Odoo).
PRODUCT_SELECTION: dict[str, str] = {
    "production": "Rearing pallet production",
    "incubation": "Rearing pallet incubation",
    "pupae": "Rearing pallet pupae",
    "empty_box": "Empty Box pallet",
}

SELECTION_PREFIX = "volare/volare01/op/hmi01/palletize_select"

PLACEHOLDER_WEIGHT_KG = 99999.0

_CLOSING_EVENTS = ["mo_finished", "mo_finish_failed", "cycle_closed"]


def _rising_edge(point: UNSDataPoint, previous: UNSDataPoint | None) -> bool:
    if point.value is not True:
        return False
    return previous is None or previous.value is not True


class PalletizeStationWorkflow:
    def __init__(
        self,
        station: str,                       # "WS1" / "WS2"
        topic_prefix: str,                  # UNS prefix of the station's tags
        dry_run: bool = True,
        events_table: str = "palletize_cycle_events",
        readings_table: str = "pallet_readings",
        selection_prefix: str = SELECTION_PREFIX,
    ) -> None:
        self._station = station
        self._dry_run = dry_run
        self._events = events_table
        self._readings = readings_table
        self._mo_picking_type = f"Palletizing ({station})"
        self._store_picking_type = f"Store Rearing Pallet {station}"

        self.TOPIC_STRAP = f"{topic_prefix}/middle/cmd/value"   # xStrapDone
        self.TOPIC_AGV = f"{topic_prefix}/end/cmd/value"        # xAGV_Complete
        self._product_topics = {
            key: f"{selection_prefix}/product/{key}/pv/value"
            for key in PRODUCT_SELECTION
        }
        self._station_topic = (
            f"{selection_prefix}/station/{station.lower()}/pv/value"
        )

    @property
    def triggers(self):
        return {
            self.TOPIC_STRAP: self._handle_strap,
            self.TOPIC_AGV: self._handle_agv,
        }

    # ------------------------------------------------------------ selection

    def _selected_product(self, context: DispatchContext) -> str | None:
        def on(topic: str) -> bool:
            p = context.state.get(topic)
            return p is not None and p.value is True

        products = [k for k, t in self._product_topics.items() if on(t)]
        station_on = on(self._station_topic)
        if len(products) != 1 or not station_on:
            logger.warning(
                "palletize_selection_invalid",
                station=self._station,
                products_on=products,
                station_on=station_on,
                note="need exactly one product BOOL + this station's BOOL; "
                     "nothing done (procedure issue)",
            )
            return None
        return PRODUCT_SELECTION[products[0]]

    # ------------------------------------------------------------ queue (PG)

    async def _queue(self, pg: PostgresDispatchContext) -> list[dict]:
        """Open cycles of this station, oldest (front) first."""
        rows = await pg.query_all(
            f"SELECT p.cycle_id, p.mo_id, p.mo_name, p.product, "
            f"       p.value->>'wo_id', p.timestamp "
            f"FROM {self._events} p "
            f"WHERE p.station = %s AND p.event = 'mo_pinned' "
            f"  AND NOT EXISTS (SELECT 1 FROM {self._events} f "
            f"                  WHERE f.cycle_id = p.cycle_id "
            f"                    AND f.event = ANY(%s)) "
            f"ORDER BY p.id",
            (self._station, _CLOSING_EVENTS),
        )
        return [
            {
                "cycle_id": r[0],
                "mo_id": r[1],
                "mo_name": r[2],
                "product": r[3],
                "wo_id": int(r[4]) if r[4] not in (None, "") else None,
                "pinned_at": r[5],
            }
            for r in rows
        ]

    async def _write_event(
        self,
        pg: PostgresDispatchContext,
        ts: datetime,
        cycle_id: str,
        event: str,
        mo_id: int | None = None,
        mo_name: str | None = None,
        product: str | None = None,
        value: dict | None = None,
    ) -> None:
        row = {
            "timestamp": ts,
            "station": self._station,
            "cycle_id": cycle_id,
            "mo_id": mo_id,
            "mo_name": mo_name,
            "product": product,
            "event": event,
            "value": value or {},
        }
        sql = (
            f"INSERT INTO {self._events} "
            "(timestamp, station, cycle_id, mo_id, mo_name, product, event, value) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)"
        )
        params = (
            ts, self._station, cycle_id, mo_id, mo_name, product, event,
            json.dumps(value or {}, default=str),
        )
        await pg.execute_or_fallback(self._events, sql, params, row)

    async def _claim_reading(
        self, pg: PostgresDispatchContext, after: datetime
    ) -> dict | None:
        """Oldest first-of-pallet reading after `after` not yet used by a cycle."""
        rows = await pg.query_all(
            f"SELECT r.id, r.rfid, r.rfid_fresh, r.weight_kg, r.weight_raw, "
            f"       r.pallet_type "
            f"FROM {self._readings} r "
            f"WHERE r.station = %s AND r.first_of_pallet "
            f"  AND r.weight_timestamp > %s "
            f"  AND NOT EXISTS (SELECT 1 FROM {self._events} e "
            f"                  WHERE e.station = %s "
            f"                    AND e.value ? 'reading_id' "
            f"                    AND (e.value->>'reading_id')::bigint = r.id) "
            f"ORDER BY r.id LIMIT 1",
            (self._station, after, self._station),
        )
        if not rows:
            return None
        r = rows[0]
        return {
            "reading_id": r[0],
            "rfid": r[1],
            "rfid_fresh": bool(r[2]),
            "weight_kg": r[3],
            "weight_raw": r[4],
            "pallet_type": r[5],
        }

    # ------------------------------------------------------------ handlers

    async def _handle_strap(
        self,
        client: httpx.AsyncClient,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext | None = None,
    ) -> None:
        if not _rising_edge(point, context.previous):
            return
        if pg is None:
            logger.error("palletize_no_pg_ctx", station=self._station)
            return
        product = self._selected_product(context)
        if product is None:
            return

        queue = await self._queue(pg)
        queued_mo_ids = [q["mo_id"] for q in queue if q["mo_id"] is not None]
        cycle_id = uuid.uuid4().hex
        queue_len = len(queue) + 1

        mos = await PalletizingSequence.find_oldest_station_order(
            client,
            product_names=(product,),
            picking_type_name=self._mo_picking_type,
            exclude_mo_ids=queued_mo_ids,
        )
        if not mos:
            # Planning fault — still queue the pallet so the FIFO stays
            # aligned with the physical pallets.
            logger.error(
                "palletize_no_mo_for_pallet",
                station=self._station,
                product=product,
                queue_len=queue_len,
            )
            await self._write_event(
                pg, point.timestamp, cycle_id, "mo_pinned", product=product,
                value={"queue_len": queue_len, "no_mo": True},
            )
            return

        mo_id, info = next(iter(mos.items()))
        mo_name = info.get("display_name")
        wo_ids = info.get("workorder_ids") or []
        await self._write_event(
            pg, point.timestamp, cycle_id, "mo_pinned",
            mo_id=mo_id, mo_name=mo_name, product=product,
            value={"wo_id": wo_ids[0] if wo_ids else None, "queue_len": queue_len},
        )
        logger.info(
            "palletize_mo_pinned",
            station=self._station, product=product, mo_id=mo_id,
            mo_name=mo_name, queue_len=queue_len,
        )

        if self._dry_run:
            logger.info(
                "palletize_dry_run", station=self._station,
                action="request_store_transport", mo_id=mo_id, mo_name=mo_name,
            )
            return
        ok = await request_store_transport(
            client, mo_id, info.get("picking_ids") or [], self._store_picking_type
        )
        await self._write_event(
            pg, point.timestamp, cycle_id,
            "transport_requested" if ok else "transport_failed",
            mo_id=mo_id, mo_name=mo_name, product=product,
        )

    async def _handle_agv(
        self,
        client: httpx.AsyncClient,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext | None = None,
    ) -> None:
        if not _rising_edge(point, context.previous):
            return
        if pg is None:
            logger.error("palletize_no_pg_ctx", station=self._station)
            return

        queue = await self._queue(pg)
        if not queue:
            logger.warning("palletize_queue_empty", station=self._station)
            return
        front = queue[0]
        queue_len = len(queue) - 1

        reading = await self._claim_reading(pg, front["pinned_at"])
        label = front["mo_name"] or front["cycle_id"][:8]
        rfid_ok = bool(reading and reading["rfid_fresh"] and reading["rfid"])
        rfid = reading["rfid"] if rfid_ok else f"no_rfid_{label}"
        weight_kg = reading["weight_kg"] if reading else PLACEHOLDER_WEIGHT_KG
        detail = {
            "reading_id": reading["reading_id"] if reading else None,
            "rfid": rfid,
            "weight_kg": weight_kg,
            "weight_raw": reading["weight_raw"] if reading else None,
            "pallet_type": reading["pallet_type"] if reading else None,
            "rfid_placeholder": not rfid_ok,
            "weight_placeholder": reading is None,
            "queue_len": queue_len,
        }
        if detail["rfid_placeholder"] or detail["weight_placeholder"]:
            logger.warning("palletize_placeholder_used", station=self._station, **detail)

        common = dict(
            mo_id=front["mo_id"], mo_name=front["mo_name"], product=front["product"],
        )
        if front["mo_id"] is None:
            # Pallet queued without an MO (planning fault): just remove it.
            await self._write_event(
                pg, point.timestamp, front["cycle_id"], "cycle_closed",
                value=detail, **common,
            )
            logger.warning("palletize_cycle_closed_no_mo", station=self._station, **detail)
            return

        if self._dry_run:
            logger.info(
                "palletize_dry_run", station=self._station, action="finish_mo",
                mo_id=front["mo_id"], mo_name=front["mo_name"], **detail,
            )
            await self._write_event(
                pg, point.timestamp, front["cycle_id"], "mo_finished",
                value={**detail, "dry_run": True}, **common,
            )
            return

        ok = False
        if front["wo_id"] is None:
            logger.error("palletize_no_workorder", station=self._station, **common)
        else:
            ok = await finish_palletize_mo(
                client, front["wo_id"], front["mo_id"], weight_kg, rfid
            )
        await self._write_event(
            pg, point.timestamp, front["cycle_id"],
            "mo_finished" if ok else "mo_finish_failed",
            value=detail, **common,
        )
        log = logger.info if ok else logger.error
        log(
            "palletize_complete" if ok else "palletize_finish_failed",
            station=self._station, **common, **detail,
        )
