"""Recorder — one row per rearing-pallet-production palletize trigger.

Listens for the rising edge of one BOOL trigger topic and inserts a row
into a single Postgres table. Same shape as Odoo's PalletizeWorkflow:
parameterized by `topic_prefix` and `table` so the same class can serve
production / pupae / incubation by registering multiple instances on
PostgresRouter (default has just the production variant).

Expected row shape — provision the table out-of-band (DBA, init script,
ops process). The router does NOT issue DDL.

    rearing_pallet_production
      id            BIGSERIAL PRIMARY KEY
      triggered_at  TIMESTAMPTZ NOT NULL    -- PLC source timestamp
      rfid          TEXT                    -- staged RFID at trigger time (NULL if absent)
      weight        REAL                    -- staged weight at trigger time (NULL if absent)
      pallet_count  INT NOT NULL DEFAULT 1
      topic_prefix  TEXT NOT NULL
      inserted_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()

If the connection is down or the INSERT raises (missing table, schema
drift, etc.), the row falls through to the FailedEventsLog (JSONL)
managed by PostgresRouter.
"""

from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    RecordHandler,
)
from output_adapter.adapter_interface import DispatchContext
from internal_logic.models import UNSDataPoint


def _rising_edge_bool(
    point: UNSDataPoint, previous: UNSDataPoint | None
) -> bool:
    if point.value is not True:
        return False
    return previous is None or previous.value is not True


class RearingPalletProductionRecorder:
    """Records one row per palletize trigger press for one product variant."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/palletize",
        table: str = "rearing_pallet_production",
        # Pulse that writes one summary row. Default = simulated
        # qbPalletizeTrigger; production (real tags) passes "start/cmd/value".
        trigger_suffix: str = "trigger/cmd/value",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table

        self.TOPIC_TRIGGER = f"{topic_prefix}/{trigger_suffix}"
        self.TOPIC_RFID    = f"{topic_prefix}/rfid/pv/value"
        self.TOPIC_WEIGHT  = f"{topic_prefix}/weight/pv/value"
        self.TOPIC_COUNT   = f"{topic_prefix}/count/cmd/value"

    @property
    def triggers(self) -> dict[str, RecordHandler]:
        return {self.TOPIC_TRIGGER: self._handle_trigger}

    async def _handle_trigger(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
        if not _rising_edge_bool(point, context.previous):
            return

        rfid = self._read_string(context.state.get(self.TOPIC_RFID))
        weight = self._read_float(context.state.get(self.TOPIC_WEIGHT))
        pallet_count = self._read_int(context.state.get(self.TOPIC_COUNT)) or 1

        row = {
            "triggered_at": point.timestamp,
            "rfid": rfid,
            "weight": weight,
            "pallet_count": pallet_count,
            "topic_prefix": self._topic_prefix,
        }
        sql = (
            f"INSERT INTO {self._table} "
            "(triggered_at, rfid, weight, pallet_count, topic_prefix) "
            "VALUES (%s, %s, %s, %s, %s)"
        )
        params = (
            row["triggered_at"],
            row["rfid"],
            row["weight"],
            row["pallet_count"],
            row["topic_prefix"],
        )
        await pg.execute_or_fallback(self._table, sql, params, row)

    @staticmethod
    def _read_string(point: UNSDataPoint | None) -> str | None:
        if point is None or point.value in (None, ""):
            return None
        return str(point.value).strip() or None

    @staticmethod
    def _read_float(point: UNSDataPoint | None) -> float | None:
        if point is None or point.value is None:
            return None
        if isinstance(point.value, bool):
            return None
        try:
            return float(point.value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _read_int(point: UNSDataPoint | None) -> int | None:
        if point is None or point.value is None:
            return None
        if isinstance(point.value, bool):
            return None
        try:
            return int(point.value)
        except (TypeError, ValueError):
            return None
