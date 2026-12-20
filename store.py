"""The primary's single owner record: current state, replay fence, and at most one bounded undo."""

from __future__ import annotations

import os
import sqlite3
import stat
import time
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass
from threading import Lock
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field

from .models import (
    DEFAULT_MS,
    MAX_MS,
    SOURCE_MS,
    UNDO_MS,
    Clear,
    Configure,
    Extend,
    Receipt,
    SetStatus,
    Source,
    Undo,
    reply_event_id,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Generator
    from pathlib import Path

    from .models import Change, FinalDelivery

_FILE = "right-now.sqlite3"
type Reset = Literal["disable", "consent"]
_CREATION_LOCK = Lock()
_WATCH_LOCK = Lock()
_SCHEMA = """
CREATE TABLE IF NOT EXISTS state (owner TEXT PRIMARY KEY, record TEXT NOT NULL, due INTEGER);
CREATE INDEX IF NOT EXISTS state_due ON state (due) WHERE due IS NOT NULL;
"""


def now_ms() -> int:
    """Return UTC milliseconds from the primary's wall clock."""
    return time.time_ns() // 1_000_000


class _Private(BaseModel):
    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)


class Preferences(_Private):
    """Consent is exact and opt-in; timezone records the owner's local date context."""

    automatic: bool = False
    audience: tuple[str, ...] = ()
    time_zone: str = "UTC"


class StoredStatus(_Private):
    """The sole active note, attributed to its original setter."""

    text: str = Field(repr=False)
    setter_destination: str | None
    created_at: int
    expires_at: int


class _Undo(_Private):
    prior: StoredStatus | None
    until: int


class _Anchor(_Private):
    source: Source
    until: int  # Source deadline for an unbound anchor that lacks ACK recovery authority.
    event_id: str | None = None
    event_revision_id: str | None = None
    recoverable: bool = False


@dataclass(frozen=True, slots=True)
class Ticket:
    """Bound to one admitted owner, source, revision and original clock; not a portable credential."""

    owner: str
    source: Source
    revision: int


@dataclass(eq=False, slots=True)
class WireWatch:
    """A short-lived veto, invalidated by every primary write that moves this owner's revision."""

    revision: int
    valid: bool = True


_WATCHES: dict[tuple[Path, str], set[WireWatch]] = {}


@dataclass(frozen=True, slots=True)
class Snapshot:
    """A consistent read with no prior text or unverified receipt IDs."""

    revision: int
    server_now: int
    preferences: Preferences
    status: StoredStatus | None
    receipt: Receipt | None
    can_undo: bool
    receipt_source: Source | None = None
    receipt_revision_id: str | None = None
    receipt_until: int | None = None
    pending_source: Source | None = None
    pending_automatic: bool = False


class ConflictError(Exception):
    """The authoritative snapshot after a stale or no longer admissible change."""

    def __init__(self, snapshot: Snapshot) -> None:
        super().__init__("Right now state changed")
        self.snapshot = snapshot


class InvalidChangeError(ValueError):
    """The requested expiry or consent is not permitted."""


class _Record(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    revision: int = 0
    boundary: int = 0
    watermark: int = 0
    # Special manual precedence lasts for this adjacent automatic revision, not for a wall-clock interval.
    auto_base: int | None = None
    preferences: Preferences = Preferences()
    status: StoredStatus | None = None
    undo: _Undo | None = None
    anchor: _Anchor | None = None

    def fence(self, now: int, *, timezone_only: bool = False, keep_receipt: bool = False) -> None:
        self.revision += 1
        self.boundary = max(self.boundary, now)
        self.auto_base = None
        if not timezone_only:
            self.undo = None
        anchor = self.anchor
        if (
            anchor is None
            or anchor.event_id is None
            or not (timezone_only or (keep_receipt and anchor.event_revision_id is not None))
        ):
            self.anchor = None

    def expire(self, now: int) -> None:
        if (status := self.status) is not None and status.expires_at <= now:
            self.status = None
            self.fence(status.expires_at)
        if self.undo is not None and self.undo.until <= now:
            self.undo = None
        if self.receipt_until is None or ((until := self._live_only_until) is not None and until <= now):
            self.anchor = None

    def disable(self, now: int) -> None:
        self.status = None
        self.preferences = Preferences(time_zone=self.preferences.time_zone)
        self.fence(now)

    def reconcile(self, allowed: Collection[str], now: int) -> None:
        retained = tuple(item for item in self.preferences.audience if item in allowed)
        if retained != self.preferences.audience:
            self.preferences = Preferences(
                automatic=self.preferences.automatic and bool(retained),
                audience=retained,
                time_zone=self.preferences.time_zone,
            )
            self.fence(now)

    def can_recover(self, anchor: _Anchor) -> bool:
        # An automatic Set creates its anchor and adjacent auto_base in the same revision.
        return anchor.source.span_id is not None and (anchor.recoverable or self.auto_base == self.revision - 1)

    @property
    def receipt_until(self) -> int | None:
        if self.status is not None:
            return self.status.expires_at
        return self.undo.until if self.undo is not None else None

    @property
    def _live_only_until(self) -> int | None:
        anchor = self.anchor
        if anchor is not None and anchor.event_id is None and not self.can_recover(anchor):
            return anchor.until
        return None

    def snapshot(self, now: int) -> Snapshot:
        anchor = self.anchor
        can_undo = self.undo is not None
        if anchor is None or anchor.event_id is None:
            pending = anchor.source if anchor is not None and self.can_recover(anchor) else None
            return Snapshot(
                self.revision,
                now,
                self.preferences,
                self.status,
                None,
                can_undo,
                receipt_until=self.receipt_until if pending is not None else None,
                pending_source=pending,
                pending_automatic=pending is not None and self.auto_base == self.revision - 1,
            )
        receipt = Receipt(
            room_id=anchor.source.room_id,
            thread_id=anchor.source.thread_id,
            event_id=anchor.event_id,
            can_undo=can_undo,
        )
        return Snapshot(
            self.revision,
            now,
            self.preferences,
            self.status,
            receipt,
            can_undo,
            anchor.source,
            anchor.event_revision_id,
            self.receipt_until,
        )

    @property
    def due(self) -> int | None:
        deadlines: list[int] = []
        if self.status is not None:
            deadlines.append(self.status.expires_at)
        if self.undo is not None:
            deadlines.append(self.undo.until)
        if (until := self._live_only_until) is not None:
            deadlines.append(until)
        return min(deadlines, default=None)


def _private_file(path: Path) -> None:
    # Once opened by SQLite, use lstat rather than closing a second FD (which can release process POSIX locks).
    with _CREATION_LOCK:
        try:
            info = path.lstat()
        except FileNotFoundError:
            try:
                fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                info = path.lstat()
            else:
                try:
                    os.fchmod(fd, 0o600)
                finally:
                    os.close(fd)
                return
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1:
            msg = "Private Right now storage is unavailable"
            raise PermissionError(msg)


@contextmanager
def _db(path: Path, *, exclusive: bool = False) -> Generator[sqlite3.Connection]:
    _private_file(path)
    with closing(sqlite3.connect(path, isolation_level=None, timeout=2)) as db:
        if db.execute("PRAGMA journal_mode").fetchone() != ("delete",):
            msg = "Unexpected Right now journal mode"
            raise sqlite3.OperationalError(msg)
        db.execute("PRAGMA secure_delete=ON")
        db.executescript(_SCHEMA)
        # Guarded work must wait for rollback-journal readers before editing, not after its final veto at COMMIT.
        db.execute("BEGIN EXCLUSIVE" if exclusive else "BEGIN IMMEDIATE")
        with db:
            yield db


def _save(db: sqlite3.Connection, path: Path, owner: str, record: _Record) -> None:
    # Invalidate before commit; even an aborted write may conservatively revoke an in-flight call.
    with _WATCH_LOCK:
        for watch in _WATCHES.get((path.absolute(), owner), ()):
            if watch.revision != record.revision:
                watch.valid = False
    db.execute(
        "INSERT OR REPLACE INTO state (owner, record, due) VALUES (?, ?, ?)",
        (owner, record.model_dump_json(), record.due),
    )


def _retry_reset(
    root: Path,
    directory: int,
    kind: Reset,
    *,
    armed: bool,
    reconcile: Callable[[str], Collection[str]] | None = None,
) -> None:
    marker = f".{kind}-pending"
    if armed:
        try:
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
            fd = os.open(marker, flags, 0o600, dir_fd=directory)
        except FileExistsError:
            reconcile = None  # A leftover obligation must not adopt consent from a later config.
        except OSError:
            pass  # An unavailable marker cannot excuse the scrub; the primary still has its latch.
        else:
            with suppress(OSError):
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                    os.fsync(directory)
        _sweep_rows(root, reconcile, reset=kind if reconcile is None else None)
    try:
        info = os.stat(marker, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return
    if (
        not stat.S_ISREG(info.st_mode)
        or stat.S_IMODE(info.st_mode) & ~0o600
        or info.st_uid != os.geteuid()
        or info.st_dev != os.fstat(directory).st_dev
        or info.st_nlink != 1
        or info.st_size != 0
    ):
        msg = "Right now maintenance marker is not private and empty"
        raise PermissionError(msg)
    if not armed:
        _sweep_rows(root, None, reset=kind)
    os.unlink(marker, dir_fd=directory)
    os.fsync(directory)


def sweep(
    root: Path,
    allowed: Callable[[str], Collection[str]] | None = None,
    *,
    check_resets: bool = False,
    pending: Reset | None = None,
    fresh: bool = False,
) -> None:
    """Recover interrupted privacy sweeps before reconciling current consent or opening access."""
    if check_resets:
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            _retry_reset(root, directory, "disable", armed=pending == "disable")
            _retry_reset(root, directory, "consent", armed=pending == "consent", reconcile=allowed if fresh else None)
        finally:
            os.close(directory)
    if not check_resets or (allowed is not None and not fresh):
        _sweep_rows(root, allowed)


def _sweep_rows(root: Path, allowed: Callable[[str], Collection[str]] | None, *, reset: Reset | None = None) -> None:
    path = root / _FILE
    try:
        path.lstat()
    except FileNotFoundError:
        return
    with _db(path) as db:
        now = now_ms()
        rows = (
            db.execute("SELECT owner, record, due FROM state WHERE due <= ?", (now,))
            if allowed is None and reset is None
            else db.execute("SELECT owner, record, due FROM state")
        )
        for owner, data, due in rows.fetchall():
            record = _Record.model_validate_json(data)
            before = record.model_copy()
            if reset == "disable":
                record.disable(now)
            else:
                record.expire(now)
                if record.preferences.audience:
                    if reset == "consent":
                        record.reconcile((), now)
                    elif allowed is not None:
                        record.reconcile(allowed(owner), now)
            # Reindex pending anchors written when ACK recovery was limited to the source window.
            if record != before or record.due != due:
                _save(db, path, owner, record)


class Store:
    """SQLite transactions for one trusted canonical owner and the caller's current catalog IDs."""

    def __init__(
        self,
        state_root: Path,
        owner: str,
        *,
        clock: Callable[[], int] | None = None,
        active: Callable[[], bool] | None = None,
    ) -> None:
        self.path = state_root / _FILE
        self.owner = owner
        self.clock = clock or now_ms
        self.active = active

    @contextmanager
    def _edit(self, allowed: Collection[str]) -> Generator[tuple[_Record, int]]:
        refusal = None
        with _db(self.path, exclusive=self.active is not None) as db:
            self._require_active()
            row = db.execute("SELECT record FROM state WHERE owner = ?", (self.owner,)).fetchone()
            now = self.clock()
            record = _Record.model_validate_json(row[0]) if row else _Record()
            before = record.model_copy()
            record.expire(now)
            record.reconcile(allowed, now)
            try:
                yield record, now
            except (ConflictError, InvalidChangeError) as error:
                # Persist expiry/revocation even when refusing a change; mutation validates before touching the record.
                refusal = error
            self._require_active()
            if record != before:
                _save(db, self.path, self.owner, record)
                self._require_active()  # The staged SQL write can itself outlast the authority proof.
        if refusal is not None:
            raise refusal

    def _require_active(self) -> None:
        if self.active is not None and not self.active():
            msg = "Right now authority is no longer active"
            raise RuntimeError(msg)

    @contextmanager
    def watch(self, revision: int) -> Generator[WireWatch]:
        """Subscribe before the authoritative read, and discard the veto even on failure or cancellation."""
        key = self.path.absolute(), self.owner
        watch = WireWatch(revision)
        with _WATCH_LOCK:
            _WATCHES.setdefault(key, set()).add(watch)
        try:
            yield watch
        finally:
            watch.valid = False
            with _WATCH_LOCK:
                watchers = _WATCHES[key]
                watchers.remove(watch)
                if not watchers:
                    del _WATCHES[key]

    def snapshot(self, allowed: Collection[str]) -> Snapshot:
        """Read only current state, expiring material and withdrawing unresolvable consent first."""
        with self._edit(allowed) as (record, now):
            return record.snapshot(now)

    def observe(self, source: Source, allowed: Collection[str]) -> Snapshot | None:
        """Read a fresh opted-in source against the committed boundary without advancing the mutation fence."""
        with self._edit(allowed) as (record, now):
            if source.origin_ms > record.boundary and self._fresh_source(record, now, source):
                return record.snapshot(now)
        return None

    def admit(
        self,
        source: Source,
        allowed: Collection[str],
        *,
        revision: int | None = None,
    ) -> tuple[Ticket, Snapshot] | None:
        """Claim a strictly newer mutation candidate at its observed revision, once."""
        with self._edit(allowed) as (record, now):
            if (
                (revision is not None and record.revision != revision)
                or source.origin_ms <= max(record.boundary, record.watermark)
                or not self._fresh_source(record, now, source)
            ):
                return None
            record.watermark = source.origin_ms
            return Ticket(self.owner, source, record.revision), record.snapshot(now)

    @staticmethod
    def _fresh_source(record: _Record, now: int, source: Source) -> bool:
        return 0 <= now - source.origin_ms < SOURCE_MS and source.destination_id in record.preferences.audience

    def mutate(
        self,
        change: Change,
        allowed: Collection[str],
        *,
        ticket: Ticket | None = None,
        automatic: bool = False,
    ) -> Snapshot:
        """Apply an owner CAS or one authorized conversation mutation; a retry never renews the original ticket."""
        with self._edit(allowed) as (record, now):
            if not self._can_mutate(record, change, now, ticket, automatic):
                raise ConflictError(record.snapshot(now))
            previous, preferences = record.status, record.preferences
            destination = ticket.source.destination_id if ticket is not None else None
            record.status = _new_status(record, change, now, destination, allowed)
            old_revision = record.revision
            current = record.preferences
            record.fence(
                now,
                timezone_only=(
                    current.time_zone != preferences.time_zone
                    and (current.automatic, current.audience) == (preferences.automatic, preferences.audience)
                ),
                keep_receipt=ticket is None and isinstance(change, Extend),
            )
            if automatic:
                record.auto_base = old_revision
            if ticket is not None and not isinstance(change, Undo):
                record.anchor = _Anchor(
                    source=ticket.source,
                    until=ticket.source.origin_ms + SOURCE_MS,
                    recoverable=not automatic and ticket.source.span_id is not None,
                )
                if not automatic and (previous is not None or record.status is not None):
                    until = min(now + UNDO_MS, previous.expires_at) if previous else now + UNDO_MS
                    record.undo = _Undo(prior=previous, until=until)
            return record.snapshot(now)

    def _can_mutate(self, record: _Record, change: Change, now: int, ticket: Ticket | None, automatic: bool) -> bool:
        if ticket is None:
            return not automatic and (
                change.revision == record.revision
                or (isinstance(change, SetStatus) and change.revision == record.auto_base)
            )
        source = ticket.source
        return (
            ticket.owner == self.owner
            and ticket.revision == change.revision == record.revision
            and source.origin_ms == record.watermark
            and source.origin_ms > record.boundary
            and self._fresh_source(record, now, source)
            and not isinstance(change, Configure)
            and (
                not automatic
                or (isinstance(change, SetStatus) and record.preferences.automatic and record.status is None)
            )
        )

    def delivery_current(self, source: Source, revision: int, allowed: Collection[str]) -> Snapshot | None:
        """Check the callback's verified source, exact committed revision and consent, not the mutation fence."""
        with self._edit(allowed) as (record, now):
            if record.revision == revision and self._fresh_source(record, now, source):
                return record.snapshot(now)
        return None

    def anchor(
        self,
        ticket: Ticket,
        revision: int,
        delivery: FinalDelivery,
        allowed: Collection[str],
        *,
        recovering: bool = False,
    ) -> bool:
        """Bind the exact current mutation to its verified final response after authorized delivery."""
        with self._edit(allowed) as (record, now):
            anchor, source, event_id = record.anchor, ticket.source, delivery.event_id
            if (
                ticket.owner != self.owner
                or record.revision != revision
                or source.origin_ms > now
                or source.destination_id not in record.preferences.audience
                or revision != ticket.revision + 1
                or anchor is None
                or anchor.source != source
                or (not recovering and now - source.origin_ms >= SOURCE_MS)
                or (recovering and (not record.can_recover(anchor) or anchor.event_id is not None))
                or (delivery.turn_id, delivery.room_id, delivery.thread_id, delivery.destination_id)
                != (source.turn_id, source.room_id, source.thread_id, source.destination_id)
                or not reply_event_id(event_id, source.event_id, source.thread_id)
                or not reply_event_id(delivery.event_revision_id, source.event_id, source.thread_id)
            ):
                return False
            terminal = delivery.event_revision_id
            if anchor.event_id is not None:
                return anchor.event_id == event_id and (anchor.event_revision_id or event_id) == terminal
            record.anchor = anchor.model_copy(update={"event_id": event_id, "event_revision_id": terminal})
            return True


def _new_status(
    record: _Record,
    change: Change,
    now: int,
    destination: str | None,
    allowed: Collection[str],
) -> StoredStatus | None:
    status = record.status
    if isinstance(change, Configure):
        audience = tuple(sorted(set(change.audience)))
        if (
            len(audience) != len(change.audience)
            or not set(audience).issubset(allowed)
            or (change.automatic and not audience)
        ):
            raise InvalidChangeError
        record.preferences = Preferences(
            automatic=change.automatic,
            audience=audience,
            time_zone=change.time_zone or record.preferences.time_zone,
        )
        return status
    if isinstance(change, Clear):
        return None
    if isinstance(change, Undo):
        if (undo := record.undo) is None:
            raise ConflictError(record.snapshot(now))
        return undo.prior
    if isinstance(change, Extend):
        if status is None:
            raise ConflictError(record.snapshot(now))
        expires_at = status.expires_at + change.by_ms
    else:
        expires_at = change.expires_at if change.expires_at is not None else now + DEFAULT_MS
    if not now < expires_at <= now + MAX_MS:
        raise InvalidChangeError
    if isinstance(change, Extend):
        assert status is not None
        return status.model_copy(update={"expires_at": expires_at})
    return StoredStatus(text=change.text, setter_destination=destination, created_at=now, expires_at=expires_at)
