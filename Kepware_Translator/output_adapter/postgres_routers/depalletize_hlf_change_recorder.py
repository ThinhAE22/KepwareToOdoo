"""Change-log recorder for HLF depalletize topics.

Sibling to DepalletizeHLFRecorder. Where that recorder writes ONE
summary row per trigger press, this recorder writes ONE row per VALUE
CHANGE on any of the 7 HLF topics — a full audit trail of what the
operator staged + the workflow's gating signals.

Listens on:
  - <prefix>/trigger/cmd/value         (BOOL — qbDepalletizeTrigger, audit-only)
  - <prefix>/done/cmd/value            (BOOL — qbDepalletizeDone, audit-only)
  - <prefix>/next_transfer/cmd/value   (BOOL — qbNextTransfer, the Odoo workflow trigger as of 2026-05-19)
  - <prefix>/active/pv/value           (BOOL — ibDepalletizeActivateWS, audit-only since 2026-05-19)
  - <prefix>/count/cmd/value           (INT — iDepalletizeCount, audit-only)
  - <prefix>/rfid/pv/value             (STRING — sDepalletizeRFID, consumed on close)
  - <prefix>/weight/pv/value           (REAL — lrDepalletizeWeight, consumed on close)

On-change semantics: skips the event if `point.value == previous.value`.
First-ever values (previous is None) are recorded.

Expected row shape — provision the table out-of-band (see
table_initiate/depalletize_hlf_changes.py):

    depalletize_hlf_changes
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


class DepalletizeHLFChangeRecorder:
    """Records every value change of the HLF depalletize topics."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/depalletize_HLF",
        table: str = "depalletize_hlf_changes",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table
        self._topics = (
            f"{topic_prefix}/trigger/cmd/value",
            f"{topic_prefix}/done/cmd/value",
            f"{topic_prefix}/next_transfer/cmd/value",
            f"{topic_prefix}/active/pv/value",
            f"{topic_prefix}/count/cmd/value",
            f"{topic_prefix}/rfid/pv/value",
            f"{topic_prefix}/weight/pv/value",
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
