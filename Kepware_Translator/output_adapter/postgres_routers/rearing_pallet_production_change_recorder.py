"""Change-log recorder for the rearing-pallet-production palletize topics.

Sibling to RearingPalletProductionRecorder. Where that recorder writes
ONE summary row per trigger press (the operator's intent), this
recorder writes ONE row per VALUE CHANGE on any of the five palletize
topics — a full audit trail of what the operator staged, when, and
how it evolved leading up to (and after) each press.

Listens on:
  - <prefix>/trigger/cmd/value         (BOOL — qbPalletizeTrigger, audit-only press pulse)
  - <prefix>/active/pv/value           (BOOL — ibPalletizeActivateWS, audit-only sequence-in-progress level)
  - <prefix>/next_transfer/cmd/value   (BOOL — qbNextTransfer, the Odoo workflow trigger as of 2026-05-19)
  - <prefix>/count/cmd/value           (INT  — staged count)
  - <prefix>/rfid/pv/value             (STRING — staged RFID)
  - <prefix>/weight/pv/value           (REAL — staged weight)

The change-log row for next_transfer is what PalletizeWorkflow's bootstrap
query reads after a middleware restart to discover the prior pulse
boundary; if next_transfer isn't logged here, the first pulse after a
restart degrades to an unbounded "everything since datetime.min" scan.

On-change semantics: skips the event if `point.value == previous.value`.
First-ever values (previous is None) are recorded.

Expected row shape — provision the table out-of-band. The router does
NOT issue DDL.

    rearing_pallet_production_changes
      id           BIGSERIAL PRIMARY KEY
      topic        TEXT NOT NULL
      value        JSONB                  -- type varies (bool/int/float/string)
      quality      TEXT NOT NULL          -- "good" / "bad" / "uncertain" / "stale"
      timestamp    TIMESTAMPTZ NOT NULL   -- PLC source timestamp
      data_type    TEXT                   -- "BOOL" / "INT" / "REAL" / "STRING"
      unit         TEXT                   -- "kg" etc., or NULL
      topic_prefix TEXT NOT NULL          -- which palletize variant
      inserted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()

Schema rationale: JSONB for `value` because the column hosts four
different SCADA types and you don't want four nullable columns + a
discriminator. Queries use ->> and JSON casts.
"""

import json

from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    RecordHandler,
)
from output_adapter.adapter_interface import DispatchContext
from internal_logic.models import UNSDataPoint


# Simulated-block topic set (pupae / empty box still use it).
DEFAULT_TOPIC_SUFFIXES: tuple[str, ...] = (
    "trigger/cmd/value",
    "active/pv/value",
    "next_transfer/cmd/value",
    "count/cmd/value",
    "rfid/pv/value",
    "weight/pv/value",
)

# Real-tag stage model (production LWT_WS.WS1, incubation LWT_WS.WS2):
# start = xRobotPalDone, middle = xStrapDone (Odoo close trigger + weight
# gate), end = xAGV_Complete (AGV left, station empty — audit only),
# active = xStartStatus.
STAGE_TOPIC_SUFFIXES: tuple[str, ...] = (
    "start/cmd/value",
    "middle/cmd/value",
    "end/cmd/value",
    "active/pv/value",
    "rfid/pv/value",
    "weight/pv/value",
)


class RearingPalletProductionChangeRecorder:
    """Records every value change of the rearing-pallet-production topics."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/palletize",
        table: str = "rearing_pallet_production_changes",
        topic_suffixes: tuple[str, ...] = DEFAULT_TOPIC_SUFFIXES,
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table
        self._topics = tuple(f"{topic_prefix}/{s}" for s in topic_suffixes)

    @property
    def triggers(self) -> dict[str, RecordHandler]:
        return {topic: self._handle_change for topic in self._topics}

    async def _handle_change(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
        # On-change filter — skip if the value didn't move. First-ever
        # value (previous is None) is recorded.
        if (
            context.previous is not None
            and context.previous.value == point.value
        ):
            return

        row = {
            "topic": point.topic,
            "value": point.value,
            "quality": point.quality.value,
            "timestamp": point.timestamp,
            "data_type": point.data_type,
            "unit": point.unit,
            "topic_prefix": self._topic_prefix,
        }
        sql = (
            f"INSERT INTO {self._table} "
            "(topic, value, quality, timestamp, data_type, unit, topic_prefix) "
            "VALUES (%s, %s::jsonb, %s, %s, %s, %s, %s)"
        )
        params = (
            row["topic"],
            json.dumps(row["value"]),  # bool/int/float/str/None all JSON-serializable
            row["quality"],
            row["timestamp"],
            row["data_type"],
            row["unit"],
            row["topic_prefix"],
        )
        await pg.execute_or_fallback(self._table, sql, params, row)
