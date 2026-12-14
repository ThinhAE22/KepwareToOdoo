"""Stabilized-value recorder — logs the settled analog reading per pulse.

Gated on the RISING edge of a configurable pulse topic (`gate_suffix`,
default `next_transfer/cmd/value` — PLC `qbNextTransfer`; HC gates on
`batch_done/cmd/value` — PLC `qbBatchDone`, one row per rearing pallet
consumed). On that edge it snapshots the weight from in-memory UNSState,
asks UNSState how long that value has held within its per-tag
`stability_tolerance` (`value_stable_seconds`), compares that against the
weight tag's per-tag `stability_seconds` threshold (configured in
`uns_mappings.yaml`), and writes ONE row to the shared `stabilized_values`
table.

A row is written on EVERY pulse — the `stable` boolean records whether the
hold actually met the threshold, so unstable presses leave an auditable
trail rather than vanishing. This recorder is read-only w.r.t. the
workflow: it neither blocks nor alters the palletize/depalletize close.

Parameterized by `topic_prefix` + `table` so one class serves every
workflow variant (palletize production/pupae/incubation/empty box,
depalletize HLF, HC); every instance writes to the same `stabilized_values`
table and is told apart by the `topic` / `topic_prefix` columns.

Timing note: `value_stable_seconds` is measured in PLC source-timestamp
time and only advances when fresh samples arrive — it answers "how long had
the weight held as of the last sample before this pulse", which is the
right question for "was the scale settled when the operator pressed".

Expected row shape — provision the table out-of-band (DBA, init script).
The router does NOT issue DDL.

    stabilized_values
      id             BIGSERIAL PRIMARY KEY
      topic          TEXT NOT NULL          -- the analog topic measured (weight)
      value          DOUBLE PRECISION       -- the stabilized reading (NULL if none staged)
      stable         BOOLEAN NOT NULL       -- did the hold meet stability_seconds?
      stable_seconds REAL NOT NULL          -- how long it had held within tolerance
      threshold_s    REAL NOT NULL          -- the stability_seconds requirement
      tolerance      REAL NOT NULL          -- the stability_tolerance dead-band
      quality        TEXT NOT NULL          -- "good" / "bad" / "uncertain" / "stale"
      triggered_at   TIMESTAMPTZ NOT NULL   -- PLC timestamp of the gating pulse
      topic_prefix   TEXT NOT NULL          -- which workflow variant
      inserted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()

If the connection is down or the INSERT raises, the row falls through to
the FailedEventsLog (JSONL) managed by PostgresRouter.
"""

import structlog

from output_adapter.adapters.postgres_adapter import (
    PostgresDispatchContext,
    RecordHandler,
)
from output_adapter.adapter_interface import DispatchContext
from internal_logic.models import UNSDataPoint

logger = structlog.get_logger()


def _rising_edge_bool(
    point: UNSDataPoint, previous: UNSDataPoint | None
) -> bool:
    if point.value is not True:
        return False
    return previous is None or previous.value is not True


class StabilizedValueRecorder:
    """Records the stabilized weight on each next_transfer pulse, one variant."""

    def __init__(
        self,
        topic_prefix: str = "volare/volare01/op/hmi01/palletize",
        table: str = "stabilized_values",
        gate_suffix: str = "next_transfer/cmd/value",
    ) -> None:
        self._topic_prefix = topic_prefix
        self._table = table

        # The gating pulse: palletize/HLF gate on qbNextTransfer; HC gates
        # on qbBatchDone (one settled-weight row per rearing pallet consumed).
        self.TOPIC_GATE   = f"{topic_prefix}/{gate_suffix}"
        self.TOPIC_WEIGHT = f"{topic_prefix}/weight/pv/value"

    @property
    def triggers(self) -> dict[str, RecordHandler]:
        return {self.TOPIC_GATE: self._handle_pulse}

    async def _handle_pulse(
        self,
        point: UNSDataPoint,
        context: DispatchContext,
        pg: PostgresDispatchContext,
    ) -> None:
        if not _rising_edge_bool(point, context.previous):
            return

        weight_point = context.state.get(self.TOPIC_WEIGHT)
        value = self._read_float(weight_point)
        held = context.state.value_stable_seconds(self.TOPIC_WEIGHT)
        threshold = weight_point.stability_seconds if weight_point else 0.0
        tolerance = weight_point.stability_tolerance if weight_point else 0.0
        quality = weight_point.quality.value if weight_point else "bad"

        # Stable only if a weight is present AND it held within tolerance
        # for at least the configured threshold. A threshold of 0 means
        # "no hold required" — any present reading counts as stable.
        stable = weight_point is not None and held >= threshold

        row = {
            "topic": self.TOPIC_WEIGHT,
            "value": value,
            "stable": stable,
            "stable_seconds": round(held, 3),
            "threshold_s": threshold,
            "tolerance": tolerance,
            "quality": quality,
            "triggered_at": point.timestamp,
            "topic_prefix": self._topic_prefix,
        }
        sql = (
            f"INSERT INTO {self._table} "
            "(topic, value, stable, stable_seconds, threshold_s, tolerance, "
            "quality, triggered_at, topic_prefix) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
        )
        params = (
            row["topic"],
            row["value"],
            row["stable"],
            row["stable_seconds"],
            row["threshold_s"],
            row["tolerance"],
            row["quality"],
            row["triggered_at"],
            row["topic_prefix"],
        )
        await pg.execute_or_fallback(self._table, sql, params, row)

        if not stable:
            logger.warning(
                "stabilized_value_unstable",
                topic=self.TOPIC_WEIGHT,
                value=value,
                held_s=round(held, 3),
                threshold_s=threshold,
                tolerance=tolerance,
                note="weight had not held within tolerance for the required "
                     "stability_seconds at pulse time",
            )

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
