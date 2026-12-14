"""Recorder — one row per HLF depalletize trigger press.

Listens for the rising edge of the qbDepalletizeTrigger BOOL topic and
inserts a row into the `depalletize_hlf` summary table. Mirrors
RearingPalletProductionRecorder's shape — parameterized by `topic_prefix`
and `table` so the same class can serve multiple HLF stations.

Note (2026-05-19): after the per-pulse rework, qbDepalletizeTrigger
is no longer the workflow entry point. This recorder still fires on
the trigger pulse for AUDIT purposes only — "operator pressed the
trigger button at time X for this station". The Odoo work is now
driven by the rising edge of qbNextTransfer (one pallet per pulse).

Expected row shape — provision the table out-of-band (see
table_initiate/depalletize_hlf.py):

    depalletize_hlf
      id            BIGSERIAL PRIMARY KEY
      triggered_at  TIMESTAMPTZ NOT NULL    -- PLC source timestamp
      rfid          TEXT                    -- staged RFID at trigger time
      weight        REAL                    -- staged weight at trigger time
      pallet_count  INT NOT NULL DEFAULT 1
      topic_prefix  TEXT NOT NULL
      inserted_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()

If the connection is down or the INSERT raises, the row falls through
to the FailedEventsLog (JSONL) managed by PostgresRouter.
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


class DepalletizeHLFRecorder:
    """Records one row per HLF depalletize trigger press for one station."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/depalletize_HLF",
        table: str = "depalletize_hlf",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table

        self.TOPIC_TRIGGER = f"{topic_prefix}/trigger/cmd/value"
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
