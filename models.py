"""Typed owner-state wire, with no caller-specified identities or endpoints."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel

DEFAULT_MS = 2 * 3600_000
MAX_MS = 7 * 24 * 3600_000
UNDO_MS = 120_000
SOURCE_MS = 120_000
CONTROL_REPLY = "Done."


class Wire(BaseModel):
    """Strict camelCase JSON, without sensitive values in exception strings."""

    model_config = ConfigDict(alias_generator=to_camel, extra="forbid", strict=True, hide_input_in_errors=True)


SafeInt = Annotated[int, Field(ge=0, le=2**53 - 1)]
EventID = Annotated[str, Field(max_length=512, pattern=r"^\$.+")]


def reply_event_id(value: str, source_event_id: str, thread_id: str | None) -> bool:
    """Accept a Matrix reply ID distinct from the authored source and thread root."""
    return len(value) >= 2 and value.startswith("$") and value not in {source_event_id, thread_id}


class ChangeBase(Wire):
    """Every mutation names the last state observed by its issuer."""

    revision: SafeInt


def _nonblank(text: str) -> str:
    if not text.strip() or "\x00" in text:
        msg = "Invalid status text"
        raise ValueError(msg)
    return text


class SetStatus(ChangeBase):
    """Create or replace a verbatim note with a default or absolute expiry."""

    action: Literal["set"]
    text: Annotated[str, Field(min_length=1, max_length=2000, repr=False), AfterValidator(_nonblank)]
    expires_at: SafeInt | None = None


class Extend(ChangeBase):
    """Extend from the stored expiry, not from the device's clock."""

    action: Literal["extend"]
    by_ms: Annotated[int, Field(gt=0, le=MAX_MS)]


class Clear(ChangeBase):
    """Clear the note, including its pending automatic work."""

    action: Literal["clear"]


class Undo(ChangeBase):
    """Invert the current, delivered explicit conversation change once."""

    action: Literal["undo"]


DestinationID = Annotated[str, Field(pattern=r"^d_[0-9a-f]{64}$")]


class Configure(ChangeBase):
    """Replace the approved destinations and setting; capture an optional IANA time zone."""

    action: Literal["configure"]
    audience: Annotated[list[DestinationID], Field(max_length=256)]
    automatic: bool
    time_zone: Annotated[str, Field(max_length=128)] | None = None

    @field_validator("time_zone")
    @classmethod
    def _time_zone_exists(cls, value: str | None) -> str | None:
        if value is not None:
            try:
                ZoneInfo(value)
            except (ValueError, ZoneInfoNotFoundError):
                msg = "Invalid time zone"
                raise ValueError(msg) from None
        return value


Change = Annotated[SetStatus | Extend | Clear | Undo | Configure, Field(discriminator="action")]


class Projection(Wire):
    """Server-built response models also accept snake_case in Python."""

    model_config = ConfigDict(validate_by_name=True)


class Available(Projection):
    """Names and a non-secret route label, not a capability or a URL."""

    id: str
    recipient_id: str
    agent_name: str
    model: str
    model_id: str
    provider: str
    endpoint_host: str


class Receipt(Projection):
    """The successful final Matrix response, never the source or an intermediate event."""

    room_id: str
    thread_id: str | None
    event_id: str
    can_undo: bool


class Setter(Projection):
    """Agent identity is shown only while still available to this owner."""

    kind: Literal["self", "agent"]
    recipient_id: str | None = None
    name: str | None = None


class Status(Projection):
    """The current note projected to its owner."""

    text: str = Field(repr=False)
    setter: Setter
    created_at: int
    expires_at: int


class Row(Projection):
    """Exact Matrix coordinates and responder, used only as a lookup key."""

    model_config = ConfigDict(frozen=True)
    room_id: Annotated[str, Field(max_length=512, pattern=r"^!.+")]
    thread_id: EventID | None
    event_id: EventID
    sender_id: Annotated[str, Field(max_length=512, pattern=r"^@.+:.+")]


class State(Projection):
    """The authoritative owner projection for both success and conflict."""

    revision: int
    server_now: int
    automatic: bool
    audience: tuple[str, ...]
    available: tuple[Available, ...]
    time_zone: str
    status: Status | None
    can_undo: bool
    receipt: Receipt | None = None
    presentations: tuple[Row, ...] = ()


@dataclass(frozen=True, slots=True)
class Source:
    """Facts from a verified, current authored turn, never taken from an HTTP body or model."""

    turn_id: str
    event_id: str
    source_revision: tuple[int, str]
    origin_ms: int
    room_id: str
    thread_id: str | None
    destination_id: str
    span_id: str | None = None


@dataclass(frozen=True, slots=True)
class FinalDelivery:
    """The host's actual final response facts, supplied only after an authorized successful delivery."""

    turn_id: str
    room_id: str
    thread_id: str | None
    destination_id: str
    event_id: str
    event_revision_id: str
