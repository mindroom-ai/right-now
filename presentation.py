"""Small, primary-local projections keyed only by verified terminal replies."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import ConfigDict, Field

from .models import EventID, Projection, Row, SafeInt

if TYPE_CHECKING:
    from asyncio import Task

    from .models import Source
    from .store import Ticket


class Present(Row):
    """The client names the exact row and account revision it observed, never a destination or an owner."""

    model_config = ConfigDict(validate_by_name=False)
    revision: SafeInt
    effective_event_id: EventID
    revision_proof: Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{43}$", repr=False)] | None = None

    def row(self) -> Row:
        """Remove the revision from the key; it is compared independently."""
        return Row(room_id=self.room_id, thread_id=self.thread_id, event_id=self.event_id, sender_id=self.sender_id)


class Rendition(Projection):
    """Only this authorized, non-cacheable response can carry private answer prose."""

    text: str | None = Field(default=None, repr=False)
    show_receipt: bool = False
    effective_event_id: str | None = Field(default=None, exclude_if=lambda value: value is None)

    @classmethod
    def verified(cls, terminal: str, answer: PrivateAnswer | None, *, show_receipt: bool) -> Rendition:
        """Return a replacement only when the exact row has approved prose."""
        return cls(
            text=answer.text if answer is not None else None,
            show_receipt=show_receipt,
            effective_event_id=terminal if show_receipt or answer is not None else None,
        )


type Control = Literal["done", "inspect", "undone", "refused", "discussion"]


@dataclass(frozen=True, slots=True)
class Pending:
    """No source or note text (or retained callback) between authored and terminal hooks."""

    owner: str
    source: Source
    revision: int
    until: int
    control: Control | None = None
    receipt_ticket: Ticket | None = None
    information_approved: bool = False
    finishing: bool = False

    @property
    def key(self) -> tuple[str, str]:
        """Keep the admitted owner and turn together, independently from the room's latest turn."""
        return self.owner, self.source.turn_id


@dataclass(frozen=True, slots=True)
class PrivateAnswer:
    """A bounded replacement for one native reply, never used as context on another turn."""

    source: Source
    event_revision_id: str
    revision: int
    until: int
    text: str = field(repr=False)


def _evict[K, V](items: dict[tuple[str, K], V], owner: str, limit: int) -> None:
    own = [key for key in items if key[0] == owner]
    if len(own) >= limit:
        del items[own[0]]
    if len(items) >= 256:
        del items[next(iter(items))]


class Presentations:
    """Transient state owned by the lifespan; normal expiry also drops abandoned pending turns."""

    def __init__(self, receipt_reads: dict[str, Task[tuple[str, str] | None]] | None = None) -> None:
        self.pending: dict[tuple[str, str], Pending] = {}
        self.answers: dict[tuple[str, Row], PrivateAnswer] = {}
        self.receipt_reads = receipt_reads if receipt_reads is not None else {}

    def clear(self) -> None:
        """Drop all transient state at a runtime authority boundary."""
        self.pending.clear()
        self.answers.clear()

    def prune(self, now: int) -> None:
        """Remove expired text even when no client revalidates it."""
        for key, pending in tuple(self.pending.items()):
            if pending.until <= now:
                self.pending.pop(key, None)
        for key, answer in tuple(self.answers.items()):
            if answer.until <= now:
                self.answers.pop(key, None)

    def stage(self, item: Pending, now: int) -> None:
        """Bound simultaneous admitted turns by owner and across the process."""
        self.prune(now)
        if item.until <= now or item.key in self.pending:
            return
        _evict(self.pending, item.owner, 8)
        self.pending[item.key] = item

    def begin(self, owner: str, turn: str) -> Pending | None:
        """Claim a single terminal callback, without losing the ability to cancel it while it awaits I/O."""
        if (item := self.pending.get((owner, turn))) is not None and not item.finishing:
            claimed = replace(item, finishing=True)
            self.pending[claimed.key] = claimed
            return claimed
        return None

    def discard(self, item: Pending) -> None:
        """Finish this claim without affecting other pending turns."""
        if self.pending.get(item.key) is item:
            self.pending.pop(item.key)

    def publish(self, owner: str, row: Row, answer: PrivateAnswer, now: int) -> None:
        """Keep at most four current answers per owner and 256 in this primary process."""
        self.prune(now)
        if answer.until <= now or any(
            key[0] == owner and previous.revision > answer.revision for key, previous in self.answers.items()
        ):
            return
        for key, previous in tuple(self.answers.items()):
            if key[0] == owner and previous.revision < answer.revision:
                del self.answers[key]
        key = (owner, row)
        if key not in self.answers:
            _evict(self.answers, owner, 4)
        self.answers[key] = answer

    def rows(self, owner: str, revision: int, now: int) -> tuple[Row, ...]:
        """Owner state carries only the row metadata, not the private answers."""
        self.prune(now)
        rows: list[Row] = []
        for key, answer in tuple(self.answers.items()):
            if key[0] == owner:
                if answer.revision == revision:
                    rows.append(key[1])
                elif answer.revision < revision:
                    self.answers.pop(key, None)
        return tuple(rows)
