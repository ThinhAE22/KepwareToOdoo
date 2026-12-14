"""Pallet reading recorder — writes one row per settled pallet weight (+ RFID).

Feeds every weight / RFID sample of a real-tag palletize station into a
`PalletReadingDetector` (pallet_reading.py) and INSERTs each reading into the
`pallet_readings` table. That table is:
  - the quality log (pallet type, every stable reading — prototype CSV columns);
  - the source of RFID + weight for the palletize station workflow, which pairs
    each queued pallet with the first reading of a pallet (`first_of_pallet`).

Lives in input_adapter/ like StabilizedValueRecorder because it reads the UNS
stream; PostgresRouter dispatches it like any other recorder. It runs whenever
VOLARE_DB_ENABLED=true — independent of Odoo — so readings are logged even
while the Odoo side is off (rollout stage 1).

Expected table (DDL: table_initiate/palletize_tables.py — the router never
runs DDL):

    pallet_readings
      id               BIGSERIAL PRIMARY KEY
      station          TEXT NOT NULL            -- WS1 / WS2
      pallet_type      TEXT NOT NULL            -- production pallet / wrong / empty / unknown
      weight_kg        DOUBLE PRECISION NOT NULL
      weight_raw       DOUBLE PRECISION NOT NULL
      weight_timestamp TIMESTAMPTZ NOT NULL     -- PLC time of the settling sample
      rfid             TEXT                     -- NULL if nothing read yet
      rfid_timestamp   TIMESTAMPTZ
      rfid_fresh       BOOLEAN NOT NULL         -- differs from the previous pallet's RFID
      first_of_pallet  BOOLEAN NOT NULL         -- first reading since the scale was empty
      inserted_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
"""

import structlog

from input_adapter.pallet_reading import (
    PalletReading,
    PalletReadingDetector,
    StationConfig,
)
from internal_logic.models import Quality, UNSDataPoint
from output_adapter.adapter_interface import DispatchContext
from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    RecordHandler,
)

logger = structlog.get_logger()


class PalletReadingRecorder:
    """One instance per station."""

    def __init__(self, config: StationConfig, table: str = "pallet_readings") -> None:
        self._config = config
        self._table = table
        self._detector = PalletReadingDetector(config)

    @property
    def triggers(self) -> dict[str, RecordHandler]:
        return {
            self._config.weight_topic: self._handle_weight,
            self._config.rfid_topic: self._handle_rfid,
        }

    async def _handle_rfid(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
        if point.quality is not Quality.GOOD:
            return
        self._detector.on_rfid(point.value, point.timestamp)

    async def _handle_weight(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
        if point.quality is not Quality.GOOD:
            return
        reading = self._detector.on_weight(point.value, point.timestamp)
        if reading is None:
            return
        await self._insert(reading, pg)

    async def _insert(self, r: PalletReading, pg: PostgresDispatchContext) -> None:
        row = {
            "station": r.station,
            "pallet_type": r.pallet_type,
            "weight_kg": r.weight_kg,
            "weight_raw": r.weight_raw,
            "weight_timestamp": r.weight_timestamp,
            "rfid": r.rfid or None,
            "rfid_timestamp": r.rfid_timestamp,
            "rfid_fresh": r.rfid_fresh,
            "first_of_pallet": r.first_of_pallet,
        }
        sql = (
            f"INSERT INTO {self._table} "
            "(station, pallet_type, weight_kg, weight_raw, weight_timestamp, "
            "rfid, rfid_timestamp, rfid_fresh, first_of_pallet) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
        )
        await pg.execute_or_fallback(self._table, sql, tuple(row.values()), row)
        logger.info("pallet_reading", **{k: str(v) for k, v in row.items()})
        if r.first_of_pallet and not r.rfid_fresh:
            logger.warning(
                "pallet_reading_rfid_not_fresh",
                station=r.station,
                rfid=r.rfid,
                note="no new RFID read for this pallet; the MO will get a placeholder",
            )
