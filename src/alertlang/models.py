"""Versioned public contracts. The model never sets execution policy."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal, Protocol, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, model_validator

Name = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,79}$")]
Identifier = Annotated[str, Field(min_length=1, max_length=160, pattern=r"^[a-zA-Z0-9_.:@/-]+$")]
WindowKind = Literal["rolling", "today", "previous_day", "instant"]


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)


class Scope(Model):
    actor_id: Identifier
    tenant_id: Identifier | None = None

    @property
    def storage_tenant(self) -> str:
        """An empty internal namespace is disjoint from every valid named tenant."""
        return self.tenant_id if self.tenant_id is not None else ""


class Window(Model):
    kind: WindowKind
    seconds: int | None = Field(default=None, ge=60, le=604800, multiple_of=60)

    @model_validator(mode="after")
    def validate_length(self) -> Self:
        if (self.kind == "rolling") != (self.seconds is not None):
            raise ValueError("Only a rolling window requires seconds")
        return self


class Comparison(Model):
    kind: Literal["threshold", "percentage_change"]
    operator: Literal["gt", "gte", "lt", "lte", "eq"]
    value: Annotated[str, Field(pattern=r"^-?[0-9]{1,20}(\.[0-9]{1,12})?$")]


class Expression(Model):
    schema_version: Literal[1]
    metric: Name
    metric_version: int = Field(ge=1)
    filters: dict[Name, Annotated[str, Field(min_length=1, max_length=150)]] = Field(max_length=16)
    window: Window
    comparison: Comparison
    unit: str = Field(min_length=1, max_length=40)

    @model_validator(mode="after")
    def comparable(self) -> Self:
        if self.window.kind == "instant" and self.comparison.kind != "threshold":
            raise ValueError("A gauge needs a scalar threshold")
        return self


class Proposal(Model):
    status: Literal["draft", "clarification", "unsupported"]
    expression: Expression | None = None
    question: str | None = Field(default=None, min_length=1, max_length=500)

    @model_validator(mode="after")
    def check_shape(self) -> Self:
        if (self.status == "draft") != (self.expression is not None) or (self.question is None) != (
            self.status == "draft"
        ):
            raise ValueError("Return an expression or explain the missing information")
        return self


class Policy(Model):
    timezone: str = "UTC"
    cadence: int = Field(default=60, ge=60, le=86400)
    recovery: bool = False
    reminder: int | None = Field(default=None, ge=60, le=31536000)

    @model_validator(mode="after")
    def check_zone(self) -> Self:
        try:
            ZoneInfo(self.timezone)
        except ZoneInfoNotFoundError as exc:
            raise ValueError("Unknown IANA timezone") from exc
        return self


class Plan(Model):
    expression: Expression
    policy: Policy
    replaces: Identifier | None = None
    base_revision: int = 0


class Draft(Model):
    status: Literal["draft", "clarification", "unsupported"]
    question: str | None = None
    preview: str | None = None
    confirmation_token: str | None = Field(default=None, repr=False)

    @property
    def needs_clarification(self) -> bool:
        return self.status != "draft"


class Rule(Model):
    id: Identifier
    scope: Scope
    revision: int
    plan: Plan
    destination_id: Identifier
    status: Literal["active", "paused", "deleted"] = "active"


class Request(Model):
    id: str
    metric: str
    version: int
    filters: dict[str, str]
    start: datetime | None
    end: datetime


class Reading(Model):
    value: Decimal | None
    as_of: datetime
    status: Literal["ok", "missing", "error"] = "ok"
    complete: bool = True

    @model_validator(mode="after")
    def validate_value(self) -> Self:
        if self.as_of.utcoffset() is None:
            raise ValueError("as_of must be aware")
        if self.value is not None:
            _, digits, exponent = self.value.as_tuple()
            if len(digits) > 40 or abs(int(exponent)) > 40:
                raise ValueError("Reading is outside supported precision")
        return self


Reader = Callable[[Scope, list[Request]], Awaitable[dict[str, Reading]]]


@dataclass(frozen=True)
class Metric:
    name: str
    description: str
    kind: Literal["count", "sum", "gauge"]
    unit: str
    read_many: Reader
    version: int = 1
    dimensions: tuple[str, ...] = ()
    windows: tuple[WindowKind, ...] = ()
    freshness: int = 300
    batch_size: int = 100

    def catalog(self) -> dict[str, object]:
        default = ("instant",) if self.kind == "gauge" else ("rolling", "today", "previous_day")
        return dict(
            metric=self.name,
            metric_version=self.version,
            description=self.description,
            kind=self.kind,
            unit=self.unit,
            dimensions=self.dimensions,
            windows=self.windows or default,
        )


class Compiler(Protocol):
    async def compile(self, text: str, metrics: list[dict[str, object]]) -> Proposal: ...


@dataclass(frozen=True)
class Access:
    action: str
    scope: Scope
    metric: str | None = None
    destination_id: str | None = None
    expression: Expression | None = None
    worker_id: str | None = None


Authorize = Callable[[Access], bool]


class Event(Model):
    id: str
    scope: Scope
    rule_id: str
    revision: int
    incident_id: str
    kind: Literal["opening", "recovery", "reminder"]
    destination_id: str
    slot: datetime
    metric: str
    value: str
    unit: str
    baseline: str | None = None
    comparison: Comparison


class PermanentFailure(Exception):
    """Do not automatically retry this delivery."""


class RetryLater(Exception):
    def __init__(self, seconds: int) -> None:
        self.seconds = seconds
        super().__init__("Temporary delivery failure")
