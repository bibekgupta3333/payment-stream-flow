"""The wire contract used by both HTTP and dataset replay."""

from datetime import timedelta
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator


class Payment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    amountCents: int = Field(strict=True, gt=0, le=2**63 - 1)
    currency: Literal["USD"]
    status: Literal["SETTLED", "DECLINED"]
    eventTime: AwareDatetime
    op: Literal["UPSERT", "DELETE"]

    @field_validator("eventTime")
    @classmethod
    def require_utc(cls, value):
        if value.utcoffset() != timedelta(0):
            raise ValueError("Use UTC timestamps")
        return value
