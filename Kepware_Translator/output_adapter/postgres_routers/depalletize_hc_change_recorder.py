"""Change-log recorder for Harvest Combined (HC) depalletize topics.

Structurally identical to DepalletizeHLFChangeRecorder — ONE row per VALUE
CHANGE on each subscribed topic — but the topic set is parameterized so a
single class serves BOTH HC audit tables (per the "parameterize, don't
duplicate" rule):

  - `depalletize_hc`        — depal-side topics (rfid, weight, next_transfer,
                              active, trigger, done, count)
  - `depalletize_hc_batch`  — thermal/batch-side topics (thermal_drying,
                              thermal_drying_done, press_done, filter_done,
                              frass_done, batch_done)

Both tables share the polymorphic `_changes` schema (JSONB `value` hosts
bool/int/real/string). Register one instance per table in PostgresRouter.

The HC workflow is a pure consumer of `depalletize_hc`: at the WS-session
falling edge it reads back all `rfid` rows logged in the session window to
bind every rearing-pallet lot to the single "Combined harvest" MO — the same
DB-sourced pattern palletize/HLF use. Nothing here drives Odoo directly.

On-change semantics: skips the event if `point.value == previous.value`.
First-ever values (previous is None) are recorded.

Expected row shape — provision the tables out-of-band (see
table_initiate/change_tables.py, which adds both table names):

    <table>
      id           BIGSERIAL PRIMARY KEY
      topic        TEXT NOT NULL
      value        JSONB                  -- bool / int / real / string
      quality      TEXT NOT NULL
      timestamp    TIMESTAMPTZ NOT NULL
      data_type    TEXT
      unit         TEXT
      topic_prefix TEXT NOT NULL
      inserted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
"""

import json

from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    RecordHandler,
)
from output_adapter.adapter_interface import DispatchContext
from internal_logic.models import UNSDataPoint


# Topic suffixes for each HC audit table, appended to the shared topic_prefix.
DEPAL_TOPIC_SUFFIXES = (
    "rfid/pv/value",
    "weight/pv/value",
    "next_transfer/cmd/value",
    "active/pv/value",
    "trigger/cmd/value",
    "done/cmd/value",
    "count/cmd/value",
)
BATCH_TOPIC_SUFFIXES = (
    "thermal_drying/pv/value",
    "thermal_drying_done/cmd/value",
    "press_done/cmd/value",
    "filter_done/cmd/value",
    "frass_done/cmd/value",
    "batch_done/cmd/value",
)


class DepalletizeHCChangeRecorder:
    """Records every value change of one HC topic group into its table."""

    def __init__(
        self,
        topic_prefix: str,
        table: str,
        topic_suffixes: tuple[str, ...],
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table
        self._topics = tuple(
            f"{topic_prefix}/{suffix}" for suffix in topic_suffixes
        )

    @property
    def triggers(self) -> dict[str, RecordHandler]:
        return {topic: self._handle_change for topic in self._topics}

    async def _handle_change(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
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
            json.dumps(row["value"]),
            row["quality"],
            row["timestamp"],
            row["data_type"],
            row["unit"],
            row["topic_prefix"],
        )
        await pg.execute_or_fallback(self._table, sql, params, row)
