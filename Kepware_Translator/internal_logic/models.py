"""Core data models for the translator.

Defines all data structures: raw input, normalized output, mappings, quality.
"""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any


# --- Raw tag update (from Kepware, before normalization) ---

@dataclass(frozen=True, slots=True)
class RawTagUpdate:
    """A single raw tag reading from Kepware, before normalization."""

    kepware_path: str       # e.g. "Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT"
    value: Any              # raw value: int, float, bool, or str
    quality: bool           # True = good, False = bad
    timestamp: datetime     # source timestamp from PLC/Kepware
    received_at: datetime   # when the middleware received it


class Quality(str, Enum):
    """Data quality indicator.

    Kepware sends true/false → mapped to GOOD/BAD at ingestion.
    UNCERTAIN and STALE are set by the middleware when appropriate.
    """

    GOOD = "good"
    BAD = "bad"
    UNCERTAIN = "uncertain"
    STALE = "stale"


@dataclass(frozen=True, slots=True)
class TagMapping:
    """One row from uns_mappings.yaml — maps a Kepware path to a UNS topic."""

    kepware_path: str       # "Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT"
    uns_topic: str          # "volare/volare01/re/kre01/scale1/weight/pv/value"
    data_type: str          # "REAL", "BOOL", "INT", "STRING"
    unit: str | None        # "kg", "degC", "%", None
    codex_tag: str | None   # "=PR-KDR1-TICA131.08"
    plc_tag: str | None     # original PLC tag name
    area: str | None        # "pr", "re", "fe", etc.
    equipment: str | None   # "kdr1", "kre01", etc.
    device: str | None      # "tica131-08", "scale1", etc.
    # CCP validation bounds (C3) — values outside this range get quality=BAD
    ccp: bool = False
    valid_min: float | None = None
    valid_max: float | None = None
    # Per-tag stability tolerance — how much an analog value can fluctuate
    # and still be considered "stable" (default 2.0 if not set in YAML)
    stability_tolerance: float = 2.0
    # Seconds the value must hold within tolerance before it counts as stable.
    # 0.0 disables stability-based triggers (consumer-queried via UNSState).
    stability_seconds: float = 0.0
    # Per-tag staleness threshold — seconds without update before flagging stale (C4)
    max_stale_s: float = 300.0


@dataclass(frozen=True, slots=True)
class UNSDataPoint:
    """A normalized UNS data point — the core internal data structure.

    Immutable because data points are facts that should not change.
    Slots for memory efficiency under high throughput.
    """

    topic: str                    # "volare/volare01/re/kre01/scale1/weight/pv/value"
    value: Any                    # 647.3, True, "RFID-001"
    quality: Quality              # Quality.GOOD
    timestamp: datetime           # source timestamp from PLC/Kepware
    ingested_at: datetime         # when middleware received it
    data_type: str                # "REAL", "BOOL", "INT", "STRING"
    unit: str | None = None       # "kg", "degC", "%"
    codex_tag: str | None = None  # "=PR-KDR1-TICA131.08"
    plc_tag: str | None = None    # original PLC tag name
    area: str | None = None       # "pr"
    equipment: str | None = None  # "kdr1"
    device: str | None = None     # "tica131-08"
    stability_tolerance: float = 2.0  # per-tag tolerance for stability detection
    stability_seconds: float = 0.0    # required stable-hold window (0 = disabled)
    max_stale_s: float = 300.0        # seconds before this topic is considered stale
