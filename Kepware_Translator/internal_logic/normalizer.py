"""Normalizer — translates raw Kepware tags into clean UNS data points.

Looks up each incoming tag in the mapping table, coerces the value to
the expected type, validates CCP ranges, and filters out bad data.

Security:
    - CCP range validation: values outside valid_min/valid_max get quality=BAD (C3)
    - NaN/Inf filtering: non-finite floats are rejected (L1)
"""

import math
from pathlib import Path
from typing import Any

import structlog
import yaml

from internal_logic.models import Quality, TagMapping, UNSDataPoint, RawTagUpdate

logger = structlog.get_logger()


class Normalizer:
    #Transforms RawTagUpdates into UNSDataPoints using the mapping table.

    # region
    def __init__(self, mappings: dict[str, TagMapping]) -> None:
        self._mappings = mappings
        self._unmapped_seen: set[str] = set()
    # endregion


    #Load tag mappings from a YAML file.
    # region
    @classmethod
    def from_yaml(cls, path: Path) -> "Normalizer":
        with open(path) as f:
            raw = yaml.safe_load(f)

        mappings: dict[str, TagMapping] = {}
        for entry in raw.get("mappings", []):
            mapping = TagMapping(
                kepware_path=entry["kepware_path"],
                uns_topic=entry["uns_topic"],
                data_type=entry.get("data_type", "STRING"),
                unit=entry.get("unit"),
                codex_tag=entry.get("codex_tag"),
                plc_tag=entry.get("plc_tag"),
                area=entry.get("area"),
                equipment=entry.get("equipment"),
                device=entry.get("device"),
                ccp=entry.get("ccp", False),
                valid_min=entry.get("valid_min"),
                valid_max=entry.get("valid_max"),
                stability_tolerance=entry.get("stability_tolerance", 2.0),
                stability_seconds=entry.get("stability_seconds", 0.0),
                max_stale_s=entry.get("max_stale_s", 300.0),
            )
            mappings[mapping.kepware_path] = mapping

        ccp_count = sum(1 for m in mappings.values() if m.ccp)
        logger.info("normalizer_loaded", mapping_count=len(mappings), ccp_count=ccp_count)
        return cls(mappings)
    # endregion

    # region
    def normalize(self, raw: RawTagUpdate) -> UNSDataPoint | None:
        #Translate a raw tag update to a UNS data point.

        #Returns None if the tag has no mapping (logged and dropped).
        mapping = self._mappings.get(raw.kepware_path)
        if mapping is None:
            if raw.kepware_path not in self._unmapped_seen:
                self._unmapped_seen.add(raw.kepware_path)
                logger.warning(
                    "unmapped_tag",
                    kepware_path=raw.kepware_path,
                    msg="Tag has no UNS mapping — dropped",
                )
            return None

        # Coerce value to expected type
        value, coercion_ok = self._coerce_value(raw.value, mapping.data_type)
        quality = Quality.GOOD if raw.quality else Quality.BAD
        if not coercion_ok:
            quality = Quality.BAD

        # L1: Reject NaN/Inf for numeric types
        if isinstance(value, float) and not math.isfinite(value):
            logger.warning(
                "non_finite_value",
                topic=mapping.uns_topic,
                value=value,
                plc_tag=mapping.plc_tag,
            )
            quality = Quality.BAD

        # C3: CCP range validation
        if mapping.valid_min is not None or mapping.valid_max is not None:
            if isinstance(value, (int, float)) and math.isfinite(value):
                out_of_range = False
                if mapping.valid_min is not None and value < mapping.valid_min:
                    out_of_range = True
                if mapping.valid_max is not None and value > mapping.valid_max:
                    out_of_range = True
                if out_of_range:
                    logger.warning(
                        "ccp_value_out_of_range",
                        topic=mapping.uns_topic,
                        value=value,
                        valid_min=mapping.valid_min,
                        valid_max=mapping.valid_max,
                        ccp=mapping.ccp,
                        plc_tag=mapping.plc_tag,
                    )
                    quality = Quality.BAD

        #Final return after checking the conditions
        return UNSDataPoint(
            topic=mapping.uns_topic,
            value=value,
            quality=quality,
            timestamp=raw.timestamp,
            ingested_at=raw.received_at,
            data_type=mapping.data_type,
            unit=mapping.unit,
            codex_tag=mapping.codex_tag,
            plc_tag=mapping.plc_tag,
            area=mapping.area,
            equipment=mapping.equipment,
            device=mapping.device,
            stability_tolerance=mapping.stability_tolerance,
            stability_seconds=mapping.stability_seconds,
            max_stale_s=mapping.max_stale_s,
        )
    # endregion

    # count mapped tags from YAML and unmapped tags received from Kepware
    # region
    @property
    def mapping_count(self) -> int:
        return len(self._mappings)

    @property
    def unmapped_count(self) -> int:
        return len(self._unmapped_seen)
    # endregion


    # type casting the kepware payload 
    # region
    @staticmethod
    def _coerce_value(value: Any, data_type: str) -> tuple[Any, bool]:
        """Coerce a raw value to the expected type.

        Returns (coerced_value, success). On failure the raw value is
        returned unchanged and success is False.
        """
        try:
            match data_type:
                case "REAL":
                    return float(value), True
                case "INT" | "DINT" | "WORD":
                    return int(value), True
                case "BOOL":
                    if isinstance(value, str):
                        return value.lower() in ("true", "1", "yes"), True
                    return bool(value), True
                case "STRING":
                    return str(value), True
                case _:
                    return value, True
        except (ValueError, TypeError):
            logger.warning(
                "coerce_failed",
                value=value,
                data_type=data_type,
                msg="Could not coerce value — quality set to BAD",
            )
            return value, False
    
    # endregion
