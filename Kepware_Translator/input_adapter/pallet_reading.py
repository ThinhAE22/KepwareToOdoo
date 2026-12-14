"""Pallet reading detector — one settled weight (+ RFID) per pallet, per station.

Pure logic, no I/O: port of the MQTT prototype `record_rfid_weight.py`, now fed
by the Kepware IoT gateway via the UNS stream. `PalletReadingRecorder`
(pallet_reading_recorder.py) feeds it samples and writes the readings to
PostgreSQL; the palletize station workflow later pairs them with MOs.

Rules (same as the prototype):
  1. The weight must stay within +/- band_kg of the window's first value for
     stable_seconds before a reading is produced.
  2. A station produces another reading for the SAME pallet only when the
     stable weight falls into a different pallet type (quality log only —
     just the first reading of a pallet is used for the MO).
  3. Weight < reset_below_kg = scale empty, ready for the next pallet.
  4. RFID order "before" (palletize): the RFID is read before the weight
     settles -> take the latest RFID. `sRFID` HOLDS its value until the next
     read (for the operator HMI) and real RFIDs are always different, so an
     RFID only counts as fresh if it differs from the previous pallet's. The
     "after" order (depalletize) is not implemented yet.

Timing uses the PLC source timestamps of the samples. No background timer is
needed: the scale value jitters on its own, so samples keep arriving while a
pallet is on it.

Station numbering: the prototype's WS2 / WS3 / WS6 are the real WS1 / WS2 / WS3.
"""

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class StationConfig:
    name: str                     # "WS1"
    topic_prefix: str             # UNS prefix carrying this station's weight + rfid
    decimals: int                 # raw value decimals: 60000 with 2 = 600.00 kg
    band_kg: float                # +/- window the weight must stay within
    stable_seconds: float         # how long it must stay within the band
    reset_below_kg: float         # below this the scale counts as empty
    rfid_order: str = "before"    # "before" (palletize); "after" not implemented
    # (lower kg, upper kg, name) — limits exclusive, None = no limit.
    pallet_types: tuple[tuple[float | None, float | None, str], ...] = ()

    @property
    def weight_topic(self) -> str:
        return f"{self.topic_prefix}/weight/pv/value"

    @property
    def rfid_topic(self) -> str:
        return f"{self.topic_prefix}/rfid/pv/value"


# Prototype ranges (WS1 values; WS2 ranges are still a TODO in the prototype).
_DEFAULT_PALLET_TYPES = (
    (500, None, "production pallet"),
    (120, 400, "wrong pallet"),
    (50, 100, "empty pallet"),
)

# Real-tag palletize stations. The topic prefixes keep their historical
# product names: /palletize = WS1 (LWT_WS.WS1), /palletize_incubation = WS2.
PALLET_STATIONS: dict[str, StationConfig] = {
    "WS1": StationConfig(
        name="WS1",
        topic_prefix="volare/volare01/op/hmi01/palletize",
        decimals=2,              # diWeight raw / 100 = kg
        band_kg=0.1,
        stable_seconds=5.0,
        reset_below_kg=1.0,
        rfid_order="before",
        pallet_types=_DEFAULT_PALLET_TYPES,
    ),
    "WS2": StationConfig(
        name="WS2",
        topic_prefix="volare/volare01/op/hmi01/palletize_incubation",
        decimals=1,              # diWeight raw / 10 = kg
        band_kg=1.0,
        stable_seconds=5.0,
        reset_below_kg=1.0,
        rfid_order="before",     # TODO (from prototype): confirm WS2 order
        pallet_types=_DEFAULT_PALLET_TYPES,  # TODO (from prototype): real WS2 ranges
    ),
}


@dataclass(frozen=True)
class PalletReading:
    station: str
    pallet_type: str
    weight_kg: float
    weight_raw: float
    weight_timestamp: datetime
    rfid: str                     # "" if nothing has been read yet
    rfid_timestamp: datetime | None
    rfid_fresh: bool              # RFID differs from the previous pallet's
    first_of_pallet: bool         # first reading since the scale was empty


def classify(kg: float, types) -> str:
    for low, high, name in types:
        if (low is None or kg > low) and (high is None or kg < high):
            return name
    return "unknown"


@dataclass
class PalletReadingDetector:
    """Stateful per-station detector. Feed it every weight + RFID sample."""

    config: StationConfig
    _ref_kg: float | None = None
    _since: datetime | None = None
    _last_type: str | None = None
    _rfid: str = ""
    _rfid_ts: datetime | None = None
    _last_pallet_rfid: str | None = field(default=None)

    def on_rfid(self, value, ts: datetime) -> None:
        self._rfid = "" if value is None else str(value).strip()
        self._rfid_ts = ts

    def on_weight(self, raw, ts: datetime) -> PalletReading | None:
        """Process one weight sample; return a reading when one is due."""
        cfg = self.config
        try:
            raw_f = float(raw)
        except (TypeError, ValueError):
            return None
        kg = round(raw_f / (10 ** cfg.decimals), cfg.decimals)

        if kg < cfg.reset_below_kg:
            # Scale empty: ready for the next pallet.
            self._last_type = None
            self._ref_kg = kg
            self._since = ts
            return None

        # Restart the stability window when the weight leaves the band.
        if self._ref_kg is None or abs(kg - self._ref_kg) > cfg.band_kg:
            self._ref_kg = kg
            self._since = ts
            return None

        if self._since is None or (ts - self._since).total_seconds() < cfg.stable_seconds:
            return None

        ptype = classify(kg, cfg.pallet_types)
        if ptype == self._last_type:
            return None  # already logged for this pallet

        first = self._last_type is None
        self._last_type = ptype

        rfid_fresh = False
        if first:
            rfid_fresh = self._rfid != "" and self._rfid != self._last_pallet_rfid
            if rfid_fresh:
                self._last_pallet_rfid = self._rfid

        return PalletReading(
            station=cfg.name,
            pallet_type=ptype,
            weight_kg=kg,
            weight_raw=raw_f,
            weight_timestamp=ts,
            rfid=self._rfid,
            rfid_timestamp=self._rfid_ts,
            rfid_fresh=rfid_fresh,
            first_of_pallet=first,
        )
