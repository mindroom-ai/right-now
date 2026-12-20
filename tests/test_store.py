# ruff: noqa: INP001 - these pytest files must not shadow the paired Core tests package
"""Transactional behavior against two independently opened SQLite connections."""

from __future__ import annotations

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from dataclasses import dataclass, replace
from threading import Barrier
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import pytest
from pydantic import TypeAdapter
from right_now.models import SOURCE_MS, UNDO_MS, Change, FinalDelivery, Receipt, Row, Source
from right_now.presentation import Pending, Presentations, PrivateAnswer
from right_now.store import ConflictError, Store, sweep

if TYPE_CHECKING:
    from pathlib import Path

    from mindroom.plugin_api import PluginLifecycle
    from right_now.store import Snapshot, Ticket

_OWNER = "@alice:localhost"
_DEST = "d_" + "a" * 64
_ALLOWED = {_DEST}
_CHANGE = TypeAdapter(Change)


@dataclass
class Clock:
    """Wall clock moved in milliseconds, without a sleep in transaction tests."""

    now: int = 1_800_000_000_000

    def __call__(self) -> int:
        """Return the injected wall clock."""
        return self.now


def change(action: str, revision: int, **fields: object) -> Change:
    """Use the same validation as a real mutation."""
    return _CHANGE.validate_python({"action": action, "revision": revision, **fields})


def source(clock: Clock, number: int = 1) -> Source:
    """Facts normally supplied by the verified authored-turn hook, not the HTTP body."""
    return Source(
        f"turn-{number}",
        f"$source-{number}",
        (0, "original"),
        clock.now,
        "!private:localhost",
        "$thread",
        _DEST,
    )


def delivery(authored: Source, event_id: str = "$reply") -> FinalDelivery:
    """Construct the final delivery proof used by the Task 4 integration."""
    return FinalDelivery(
        authored.turn_id,
        authored.room_id,
        authored.thread_id,
        authored.destination_id,
        event_id,
        event_id,
    )


def _admit(store: Store, authored: Source) -> tuple[Ticket, Snapshot]:
    result = store.admit(authored, _ALLOWED)
    assert result is not None
    return result


def stores(tmp_path: Path, clock: Clock) -> tuple[Store, Store]:
    """Enable exactly one destination on two handles with the same physical primary."""
    a, b = (Store(tmp_path, _OWNER, clock=clock) for _ in range(2))
    a.mutate(change("configure", 0, automatic=True, audience=[_DEST], timeZone="America/Los_Angeles"), _ALLOWED)
    clock.now += 1
    return a, b


@pytest.mark.parametrize("manual_first", [True, False])
def test_manual_wins_both_orders(tmp_path: Path, manual_first: bool) -> None:
    """Only the immediately racing automatic fill can be superseded with an empty revision."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    ticket, empty = _admit(a, source(clock))
    assert empty.status is None
    assert empty.preferences.time_zone == "America/Los_Angeles"
    manual = change("set", empty.revision, text="user wording", expiresAt=clock.now + 600_000)
    auto = change("set", empty.revision, text="agent proposal")
    if manual_first:
        saved = b.mutate(manual, _ALLOWED)
        with pytest.raises(ConflictError):
            a.mutate(auto, _ALLOWED, ticket=ticket, automatic=True)
    else:
        a.mutate(auto, _ALLOWED, ticket=ticket, automatic=True)
        saved = b.mutate(manual, _ALLOWED)
    assert saved.status is not None
    assert saved.status.text == "user wording"
    assert saved.status.expires_at == clock.now + 600_000
    with pytest.raises(ConflictError) as stale:
        a.mutate(manual, _ALLOWED)
    assert stale.value.snapshot == saved
    assert b.snapshot(_ALLOWED) == saved


def test_concurrent_writers_serialize_read_and_cas(tmp_path: Path) -> None:
    """Independent SQLite transactions contend on the primary; the manual editor wins either way."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    ticket, empty = _admit(a, source(clock))
    ready = Barrier(2, timeout=3)

    def automatic() -> None:
        ready.wait()
        with suppress(ConflictError):
            a.mutate(change("set", empty.revision, text="automatic"), _ALLOWED, ticket=ticket, automatic=True)

    with ThreadPoolExecutor(max_workers=1) as worker:
        background = worker.submit(automatic)
        ready.wait()
        b.mutate(change("set", empty.revision, text="manual"), _ALLOWED)
        background.result(timeout=3)
    saved = a.snapshot(_ALLOWED)
    assert saved.status is not None
    assert saved.status.text == "manual"


def test_retry_never_refreshes_source_deadline(tmp_path: Path) -> None:
    """An original source can neither acquire a second lease nor commit after its initial deadline."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    authored = source(clock)
    ticket, state = _admit(a, authored)
    clock.now += 119_999
    assert b.admit(authored, _ALLOWED) is None
    clock.now += 1
    with pytest.raises(ConflictError):
        b.mutate(change("set", state.revision, text="never saved"), _ALLOWED, ticket=ticket, automatic=True)
    assert a.snapshot(_ALLOWED).status is None


def test_admission_watermark_clear_and_restart(tmp_path: Path) -> None:
    """Newer admission invalidates unfinished older work, and clear fences delayed or replayed sources."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    old = source(clock)
    admitted = _admit(a, old)
    assert b.admit(old, _ALLOWED) is None
    clock.now += 1
    recent = source(clock, 2)
    newer = _admit(b, recent)
    old_ticket, state = admitted
    with pytest.raises(ConflictError):
        a.mutate(change("set", state.revision, text="older"), _ALLOWED, ticket=old_ticket, automatic=True)
    cleared = a.mutate(change("clear", state.revision), _ALLOWED)
    restarted = Store(tmp_path, _OWNER, clock=clock)
    assert restarted.snapshot(_ALLOWED) == cleared
    assert restarted.admit(recent, _ALLOWED) is None
    assert restarted.admit(old, _ALLOWED) is None
    newest_ticket, _ = newer
    with pytest.raises(ConflictError):
        restarted.mutate(change("set", state.revision, text="late"), _ALLOWED, ticket=newest_ticket, automatic=True)
    clock.now += 1
    assert restarted.admit(source(clock, 3), _ALLOWED) is not None


def test_policy_change_cuts_off_admission_and_consent(tmp_path: Path) -> None:
    """Revocation fences a pending write and never adopts the replacement route on reappearance."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    ticket, state = _admit(a, source(clock))
    with pytest.raises(ConflictError):
        b.mutate(change("set", state.revision, text="private"), set(), ticket=ticket, automatic=True)
    saved = a.snapshot(_ALLOWED)
    assert not saved.preferences.automatic
    assert not saved.preferences.audience
    assert saved.revision > state.revision
    assert saved.status is None
    assert b.admit(source(clock, 2), _ALLOWED) is None


def test_receipt_is_final_single_and_undo_is_revision_bound(tmp_path: Path) -> None:
    """Undo already exists, but only a confirmed exact terminal can supply a receipt."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    prior = a.mutate(change("set", 1, text="prior"), _ALLOWED)
    clock.now += 1
    authored = replace(source(clock), span_id="owned-span")
    ticket, _ = _admit(b, authored)
    written = b.mutate(change("set", prior.revision, text="explicit"), _ALLOWED, ticket=ticket)
    assert written.receipt is None
    assert written.can_undo
    assert not a.anchor(ticket, written.revision, delivery(authored, authored.event_id), _ALLOWED)
    assert not a.anchor(ticket, written.revision, replace(delivery(authored), thread_id="$other"), _ALLOWED)
    assert a.anchor(ticket, written.revision, delivery(authored), _ALLOWED)
    assert a.anchor(ticket, written.revision, delivery(authored), _ALLOWED)
    assert not a.anchor(ticket, written.revision, delivery(authored), _ALLOWED, recovering=True)
    assert not a.anchor(ticket, written.revision, delivery(authored, "$different"), _ALLOWED)
    anchored = b.snapshot(_ALLOWED)
    assert anchored.receipt == Receipt(room_id=authored.room_id, thread_id="$thread", event_id="$reply", can_undo=True)
    with pytest.raises(ConflictError):
        a.mutate(change("undo", prior.revision), _ALLOWED)
    restored = a.mutate(change("undo", anchored.revision), _ALLOWED)
    assert restored.status == prior.status
    assert restored.receipt is None
    assert not restored.can_undo
    with pytest.raises(ConflictError):
        a.mutate(change("undo", restored.revision), _ALLOWED)
    assert not b.anchor(ticket, written.revision, delivery(authored), _ALLOWED)


def test_extend_preserves_age_and_never_restores_elapsed_prior(tmp_path: Path) -> None:
    """The undo deadline is capped by the previous note's expiry, even during an extension."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    prior = a.mutate(change("set", 1, text="prior", expiresAt=clock.now + 1000), _ALLOWED)
    clock.now += 1
    admitted = a.admit(source(clock), _ALLOWED)
    assert prior.status is not None
    assert admitted is not None
    ticket, state = admitted
    extended = b.mutate(change("extend", state.revision, byMs=3600000), _ALLOWED, ticket=ticket)
    assert extended.status is not None
    assert extended.status.created_at == prior.status.created_at
    assert extended.status.expires_at == prior.status.expires_at + 3600000
    assert a.anchor(ticket, extended.revision, delivery(ticket.source), _ALLOWED)
    clock.now += 1000
    with pytest.raises(ConflictError):
        b.mutate(change("undo", extended.revision), _ALLOWED)
    snapshot = a.snapshot(_ALLOWED)
    assert snapshot.status == extended.status
    assert snapshot.receipt is not None
    assert not snapshot.receipt.can_undo


@pytest.mark.parametrize("confirmed", [True, False])
def test_owner_extend_keeps_only_a_bound_receipt_and_fences_undo(tmp_path: Path, confirmed: bool) -> None:
    """An account extension changes expiry without replacing the note or reviving an unbound receipt."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    authored = replace(source(clock), span_id="owned-span")
    ticket, before = _admit(a, authored)
    written = a.mutate(change("set", before.revision, text="new"), _ALLOWED, ticket=ticket)
    proof = replace(delivery(authored), event_revision_id="$terminal")
    if confirmed:
        assert a.anchor(ticket, written.revision, proof, _ALLOWED)
    else:
        assert written.pending_source == authored
    saved = a.snapshot(_ALLOWED)
    clock.now += 1
    interrupted = source(clock, 2)
    clock.now += 1

    with a.watch(saved.revision) as watch:
        updated = b.mutate(change("extend", saved.revision, byMs=3_600_000), _ALLOWED)
        assert not watch.valid
    assert saved.status is not None
    assert updated.status == saved.status.model_copy(update={"expires_at": saved.status.expires_at + 3_600_000})
    assert updated.revision == saved.revision + 1
    assert not updated.can_undo
    assert updated.pending_source is None
    assert a.admit(interrupted, _ALLOWED) is None
    assert not a.anchor(ticket, saved.revision, proof, _ALLOWED, recovering=True)
    assert not a.anchor(ticket, updated.revision, proof, _ALLOWED, recovering=True)
    with pytest.raises(ConflictError):
        a.mutate(change("undo", updated.revision), _ALLOWED)
    if confirmed:
        assert saved.receipt is not None
        assert updated.receipt == saved.receipt.model_copy(update={"can_undo": False})
        assert updated.receipt_source == authored
        assert updated.receipt_revision_id == "$terminal"
        assert updated.status is not None
        assert updated.receipt_until == updated.status.expires_at
    else:
        assert updated.receipt is None
    assert a.snapshot(_ALLOWED).receipt == updated.receipt


@pytest.mark.parametrize("action", ["set", "clear"])
@pytest.mark.parametrize("finish", ["undo", "expire", "revoke"])
def test_time_zone_only_preserves_delivered_receipt(tmp_path: Path, action: str, finish: str) -> None:
    """Change the CAS and source boundary, not the delivered proof or original Undo deadline."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    prior = a.mutate(change("set", 1, text="prior"), _ALLOWED)
    clock.now += 1
    authored = source(clock)
    ticket, before = _admit(b, authored)
    written = b.mutate(
        change(action, before.revision, **({"text": "new"} if action == "set" else {})),
        _ALLOWED,
        ticket=ticket,
    )
    deadline = clock.now + UNDO_MS
    assert a.anchor(ticket, written.revision, delivery(authored), _ALLOWED)
    anchored = a.snapshot(_ALLOWED)
    clock.now += 25
    with a.watch(written.revision) as watch:
        updated = b.mutate(
            change("configure", written.revision, automatic=True, audience=[_DEST], timeZone="UTC"),
            _ALLOWED,
        )
        assert not watch.valid
    assert updated.revision == written.revision + 1
    assert updated.preferences.time_zone == "UTC"
    assert updated.receipt == anchored.receipt
    assert updated.receipt_source == authored
    assert updated.receipt_revision_id == anchored.receipt_revision_id
    assert updated.receipt_until == anchored.receipt_until
    if action == "clear":
        assert updated.receipt_until == deadline
    assert b.delivery_current(authored, written.revision, _ALLOWED) is None
    assert b.observe(authored, _ALLOWED) is None
    with pytest.raises(ConflictError):
        b.mutate(change("undo", written.revision), _ALLOWED)
    if finish == "revoke":
        current = a.mutate(change("configure", updated.revision, automatic=False, audience=[_DEST]), _ALLOWED)
        assert current.receipt is None
    else:
        clock.now = deadline - (finish == "undo")
        current = a.snapshot(_ALLOWED)
        if finish == "undo":
            assert a.mutate(change("undo", current.revision), _ALLOWED).status == prior.status
            return
        if action == "clear":
            assert current.receipt is None
        else:
            assert current.receipt is not None
            assert not current.receipt.can_undo
    with pytest.raises(ConflictError):
        b.mutate(change("undo", current.revision), _ALLOWED)


@pytest.mark.parametrize("automatic", [False, True])
def test_time_zone_only_fences_provisional_delivery_and_auto_precedence(tmp_path: Path, automatic: bool) -> None:
    """A timezone edit cannot finish an unconfirmed receipt or retain the adjacent manual race bypass."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    authored = replace(source(clock), span_id="owned-span")
    ticket, before = _admit(a, authored)
    written = a.mutate(change("set", before.revision, text="pending"), _ALLOWED, ticket=ticket, automatic=automatic)
    assert written.pending_source == authored
    assert written.pending_automatic is automatic
    configure = change("configure", written.revision, automatic=True, audience=[_DEST], timeZone="UTC")
    updated = b.mutate(configure, _ALLOWED)
    assert updated.receipt is None
    assert updated.pending_source is None
    assert not updated.pending_automatic
    assert not a.anchor(ticket, written.revision, delivery(ticket.source), _ALLOWED)
    with pytest.raises(ConflictError):
        b.mutate(change("set", before.revision, text="stale manual"), _ALLOWED)
    assert updated.can_undo is not automatic
    if automatic:
        with pytest.raises(ConflictError):
            b.mutate(change("undo", updated.revision), _ALLOWED)
    else:
        assert b.mutate(change("undo", updated.revision), _ALLOWED).status is None


@pytest.mark.parametrize("timezone_edit", [False, True])
@pytest.mark.parametrize("finish", ["undo", "deadline", "revoke"])
def test_unconfirmed_clear_undo_outlives_pending_anchor(
    tmp_path: Path,
    timezone_edit: bool,
    finish: str,
) -> None:
    """An undelivered Clear retains only its original Undo, including after opening a fresh Store."""
    clock = Clock()
    a, _ = stores(tmp_path, clock)
    prior = a.mutate(change("set", 1, text="prior"), _ALLOWED)
    clock.now += 1
    authored = source(clock)
    admitted = _admit(a, authored)
    clock.now += 250  # The source's age and the mutation's age are distinct.
    cleared = a.mutate(change("clear", prior.revision), _ALLOWED, ticket=admitted[0])
    deadline = clock.now + UNDO_MS
    if timezone_edit:
        a.mutate(change("configure", cleared.revision, automatic=True, audience=[_DEST], timeZone="UTC"), _ALLOWED)
    clock.now = authored.origin_ms + SOURCE_MS
    reopened = Store(tmp_path, _OWNER, clock=clock)
    assert not reopened.anchor(admitted[0], cleared.revision, delivery(authored), _ALLOWED)
    view = reopened.snapshot(_ALLOWED)
    assert view.can_undo
    assert view.receipt is None
    assert view.receipt_source is None
    if finish == "revoke":
        view = reopened.mutate(change("configure", view.revision, automatic=False, audience=[]), _ALLOWED)
    elif finish == "deadline":
        clock.now = deadline
        view = reopened.snapshot(_ALLOWED)
    else:
        clock.now = deadline - 1
        view = reopened.mutate(change("undo", view.revision), _ALLOWED)
        assert view.status == prior.status
    assert not view.can_undo
    assert view.receipt is None
    with pytest.raises(ConflictError):
        reopened.mutate(change("undo", view.revision), _ALLOWED)


@pytest.mark.parametrize("undo_valid", [True, False])
def test_ack_only_clear_recovery_uses_original_undo_deadline(tmp_path: Path, undo_valid: bool) -> None:
    """Clear may bind after source freshness lapses, but only through ACK and before Undo expires."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    prior = a.mutate(change("set", 1, text="prior"), _ALLOWED)
    clock.now += 1
    authored = replace(source(clock), span_id="owned-span")
    ticket, _ = _admit(a, authored)
    clock.now += 250
    cleared = a.mutate(change("clear", prior.revision), _ALLOWED, ticket=ticket)
    deadline = clock.now + UNDO_MS
    clock.now = deadline - 1 if undo_valid else deadline
    assert clock.now > authored.origin_ms + SOURCE_MS
    assert b.observe(authored, _ALLOWED) is None
    assert b.delivery_current(authored, cleared.revision, _ALLOWED) is None
    assert not b.anchor(ticket, cleared.revision, delivery(authored), _ALLOWED)
    assert b.anchor(ticket, cleared.revision, delivery(authored), _ALLOWED, recovering=True) is undo_valid
    view = b.snapshot(_ALLOWED)
    assert view.can_undo is undo_valid
    assert view.receipt_until == (deadline if undo_valid else None)
    clock.now = deadline
    view = b.snapshot(_ALLOWED)
    assert not view.can_undo
    assert view.receipt is None


def fake_lifecycle(path: Path) -> PluginLifecycle:
    """The state-only lifespan fixture; host publication is covered by the routes tests."""
    context = SimpleNamespace(state_root=path, config=object())
    return cast(
        "PluginLifecycle",
        SimpleNamespace(context=lambda: context, is_current=lambda: True, process_state={}, stop_reason=None),
    )


@pytest.mark.asyncio
async def test_lifespan_physically_scrubs_expired_note_without_reader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owned background sweeper erases text and leaves a monotonic empty revision before any snapshot runs."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    note = "invented-physical-purge-sentinel"
    written = a.mutate(change("set", 1, text=note, expiresAt=clock.now + 1), _ALLOWED)
    assert note.encode() in a.path.read_bytes()
    monkeypatch.setattr("right_now.lifecycle.SWEEP_SECONDS", 0.01)
    monkeypatch.setattr("right_now.store.now_ms", clock)
    monkeypatch.setattr("right_now.lifecycle.catalog", lambda _view, _owner: _ALLOWED)
    lifecycle = fake_lifecycle(tmp_path)
    from right_now.lifecycle import lifespan  # noqa: PLC0415 - only the lifespan tests need the paired Core plugin API

    async with lifespan(lifecycle), asyncio.timeout(2):
        assert note.encode() in a.path.read_bytes()
        clock.now += 2
        while note.encode() in a.path.read_bytes():  # noqa: ASYNC110 - inspect the physical file, not store state
            await asyncio.sleep(0.01)
    with closing(sqlite3.connect(a.path)) as db:
        assert db.execute("SELECT count(*) FROM state").fetchone() == (1,)
    expired = b.snapshot(_ALLOWED)
    assert expired.revision > written.revision
    assert expired.status is None
    assert (
        b.admit(Source("old", "$old", (0, "original"), clock.now - 1, "!private:localhost", None, _DEST), _ALLOWED)
        is None
    )


def test_clear_undo_has_a_physical_deadline_without_a_reader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the latest explicit change retains prior text, and even an anchored clear loses it on schedule."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    note = "invented-bounded-undo-sentinel"
    prior = a.mutate(change("set", 1, text=note), _ALLOWED)
    clock.now += 1
    ticket, _ = _admit(b, source(clock))
    cleared = b.mutate(change("clear", prior.revision), _ALLOWED, ticket=ticket)
    assert cleared.status is None
    assert a.anchor(ticket, cleared.revision, delivery(ticket.source), _ALLOWED)
    assert note.encode() in a.path.read_bytes()
    clock.now += 120_000
    monkeypatch.setattr("right_now.store.now_ms", clock)
    sweep(tmp_path)
    assert note.encode() not in a.path.read_bytes()
    with pytest.raises(ConflictError):
        a.mutate(change("undo", cleared.revision), _ALLOWED)
    assert a.snapshot(_ALLOWED).receipt is None


@pytest.mark.parametrize("cleanup", ["admission", "sweep"])
def test_late_cleanup_fences_at_actual_expiry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cleanup: str) -> None:
    """Reject the old or equal source, but admit a statement sent after expiry and before cleanup."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    expiry = clock.now + 100
    a.mutate(change("set", 1, text="expired", expiresAt=expiry), _ALLOWED)
    clock.now = expiry
    old = source(clock)
    clock.now += 3
    fresh = source(clock, 2)
    clock.now += 1
    if cleanup == "sweep":
        monkeypatch.setattr("right_now.store.now_ms", clock)
        sweep(tmp_path)
    assert b.admit(old, _ALLOWED) is None
    ticket, state = _admit(a, fresh)
    assert state.status is None
    assert (
        b.mutate(change("set", state.revision, text="fresh"), _ALLOWED, ticket=ticket, automatic=True).status
        is not None
    )


@pytest.mark.asyncio
async def test_lifespan_purges_before_yield_even_on_immediate_shutdown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expired text must already be absent when the host observes startup complete."""
    clock = Clock()
    a, _ = stores(tmp_path, clock)
    note = "invented-startup-expiry-sentinel"
    a.mutate(change("set", 1, text=note, expiresAt=clock.now + 1), _ALLOWED)
    clock.now += 2
    monkeypatch.setattr("right_now.store.now_ms", clock)
    monkeypatch.setattr("right_now.lifecycle.catalog", lambda _view, _owner: _ALLOWED)
    lifecycle = fake_lifecycle(tmp_path)
    from right_now.lifecycle import lifespan  # noqa: PLC0415 - only the lifespan tests need the paired Core plugin API

    async with lifespan(lifecycle):
        assert note.encode() not in a.path.read_bytes()
    assert note.encode() not in a.path.read_bytes()


def test_expiry_does_not_move_an_existing_newer_fence_backwards(tmp_path: Path) -> None:
    """After a wall-clock setback an earlier expiry cannot reopen the existing policy boundary."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    boundary = clock.now
    a.mutate(change("clear", 1), _ALLOWED)
    clock.now -= 10
    note = a.mutate(change("set", 2, text="short after setback", expiresAt=clock.now + 2), _ALLOWED)
    clock.now += 3
    assert b.admit(source(clock), _ALLOWED) is None
    assert b.snapshot(_ALLOWED).revision == note.revision + 1
    clock.now = boundary + 1
    assert b.admit(source(clock, 2), _ALLOWED) is not None


def test_parallel_admission_does_not_fence_delivery_or_allow_an_old_mutation(tmp_path: Path) -> None:
    """The newer thread advances the mutation watermark but does not replace the accepted receipt."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    ticket, initial = _admit(a, source(clock))
    committed = a.mutate(change("set", initial.revision, text="one step"), _ALLOWED, ticket=ticket)
    clock.now += 1
    other = replace(source(clock, 2), thread_id="$other-thread")
    second = _admit(b, other)
    assert a.delivery_current(ticket.source, committed.revision, _ALLOWED) is not None
    assert a.anchor(ticket, committed.revision, delivery(ticket.source), _ALLOWED)
    assert a.admit(ticket.source, _ALLOWED) is None
    clock.now += 1
    _admit(b, source(clock, 3))
    still_current = b.delivery_current(second[0].source, committed.revision, _ALLOWED)
    assert still_current is not None
    assert still_current.receipt is not None
    with pytest.raises(ConflictError):
        a.mutate(change("clear", committed.revision), _ALLOWED, ticket=second[0])


@pytest.mark.parametrize("revoke", ["consent", "revision", "expiry"])
def test_parallel_delivery_still_requires_current_permission_and_revision(tmp_path: Path, revoke: str) -> None:
    """Only unrelated reads are harmless; replacement, opt-out or expiry still wins."""
    clock = Clock()
    a, b = stores(tmp_path, clock)
    ticket, initial = _admit(a, source(clock))
    committed = a.mutate(change("set", initial.revision, text="one step"), _ALLOWED, ticket=ticket)
    clock.now += 1
    assert b.admit(replace(source(clock, 2), thread_id="$other-thread"), _ALLOWED) is not None
    if revoke == "consent":
        b.mutate(change("configure", committed.revision, automatic=False, audience=[]), _ALLOWED)
    elif revoke == "revision":
        b.mutate(change("set", committed.revision, text="different"), _ALLOWED)
    else:
        clock.now += SOURCE_MS
    assert a.delivery_current(ticket.source, committed.revision, _ALLOWED) is None
    assert not a.anchor(ticket, committed.revision, delivery(ticket.source), _ALLOWED)
    assert b.snapshot(_ALLOWED).receipt is None


def test_parallel_pending_is_per_turn_and_cancellation_removes_only_one() -> None:
    """The primary's small transient cache does not evict all work when the owner opens another thread."""
    clock = Clock()
    cache = Presentations()
    for number in (1, 2):
        note_source = replace(source(clock, number), thread_id=f"$thread-{number}")
        cache.stage(Pending(_OWNER, note_source, 1, clock.now + SOURCE_MS), clock.now)
    claimed = cache.begin(_OWNER, "turn-1")
    assert claimed is not None
    assert cache.begin(_OWNER, "turn-1") is None
    cache.pending.pop((_OWNER, "turn-2"))
    assert tuple(cache.pending) == ((_OWNER, "turn-1"),)
    assert cache.pending[claimed.key] is claimed
    cache.discard(claimed)
    assert not cache.pending


@pytest.mark.parametrize("transition", ["unrelated_admit", "revoke_regrant", "expiry", "observer"])
def test_dispatch_watch_detects_an_intervening_committed_revision(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    transition: str,
) -> None:
    """Watchers are scoped to the admitted owner and revision, and close even when the call fails."""
    clock = Clock()
    monkeypatch.setattr("right_now.store.now_ms", clock)
    writer, reader = stores(tmp_path, clock)
    status = writer.mutate(change("set", 1, text="private", expiresAt=clock.now + 1000), _ALLOWED)
    clock.now += 1
    with reader.watch(status.revision) as watch:
        ticket, view = _admit(reader, source(clock))
        assert reader.delivery_current(ticket.source, view.revision, _ALLOWED) is not None
        assert watch.valid
        if transition == "unrelated_admit":
            clock.now += 1
            assert writer.admit(replace(source(clock, 2), thread_id="$other-thread"), _ALLOWED) is not None
            other = Store(tmp_path, "@bob:localhost", clock=clock)
            other.mutate(change("set", 0, text="different owner"), _ALLOWED)
        elif transition == "revoke_regrant":
            revoked = writer.mutate(change("configure", view.revision, audience=[], automatic=False), _ALLOWED)
            writer.mutate(change("configure", revoked.revision, audience=[_DEST], automatic=True), _ALLOWED)
        elif transition == "expiry":
            clock.now += 1000
            sweep(tmp_path)
        else:
            sweep(tmp_path, lambda _owner: set())
        assert watch.valid is (transition == "unrelated_admit")
    assert not watch.valid


@pytest.mark.asyncio
async def test_cancelled_dispatch_closes_an_unwritten_watch(tmp_path: Path) -> None:
    """Cancellation retires the on-stack wire callback even when no transaction ran."""
    store = Store(tmp_path, _OWNER)
    entered = asyncio.Event()
    live = []

    async def dispatch() -> None:
        with store.watch(1) as watch:
            live.append(watch)
            entered.set()
            await asyncio.Future()

    task = asyncio.create_task(dispatch())
    await asyncio.wait_for(entered.wait(), timeout=2)
    assert live[0].valid
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not live[0].valid


def test_stale_snapshot_and_publish_cannot_remove_newer_answer() -> None:
    """Delayed reads and terminal replies cannot evict a more recent device view."""
    clock = Clock()
    item = source(clock)
    row = Row(room_id=item.room_id, thread_id=item.thread_id, event_id="$new", sender_id="@helper:localhost")
    newer = PrivateAnswer(item, "$new", 2, clock.now + 100, "newest")
    private = Presentations()
    private.publish(_OWNER, row, newer, clock.now)
    assert private.rows(_OWNER, 1, clock.now) == ()
    assert private.rows(_OWNER, 2, clock.now) == (row,)
    private.publish(_OWNER, row, replace(newer, revision=1), clock.now)
    assert private.answers == {(_OWNER, row): newer}
    assert private.rows(_OWNER, 3, clock.now) == ()
    assert not private.answers
