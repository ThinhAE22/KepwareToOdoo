"""Pydantic validation models for Kepware IoT Gateway payloads. (H2)"""

from pydantic import BaseModel, Field, conlist


class TagValue(BaseModel):
    """One tag reading inside a Kepware IoT Gateway push payload."""

    id: str = Field(max_length=256)
    v: int | float | bool | str
    q: bool = True
    t: int = Field(gt=0)


class IoTPayload(BaseModel):
    """The full payload from Kepware IoT Gateway REST Client."""

    timestamp: int = 0
    values: conlist(TagValue, max_length=10_000)  # type: ignore[valid-type]
