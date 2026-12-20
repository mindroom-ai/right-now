"""The account editor uses only the authenticated, non-cacheable direct HTTPS surface."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from contextvars import Context
from dataclasses import dataclass
from functools import partial
from threading import Event
from time import monotonic
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute
from mindroom.plugin_http import (
    acknowledged_authored_reply,
    client_session_guard,
    plugin_context,
    require_client_user,
    require_room_member,
    verified_message_room_state,
)

from .access import catalog, exact_owner, opaque_id, trusted_users
from .lifecycle import runtime
from .models import CONTROL_REPLY, Change, FinalDelivery, Setter, State, Status
from .presentation import Present, Rendition
from .room import ROOM_TYPES, private_room
from .store import ConflictError, InvalidChangeError, Store, Ticket, now_ms

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from mindroom.plugin_api import PluginContext

    from .access import Destination
    from .lifecycle import Runtime
    from .models import Row, Source
    from .presentation import Presentations
    from .store import Snapshot

_RECEIPT_PROOF_SECONDS = 1.0
_MAX_RECEIPT_READS = 2  # Leave headroom even in Core's smaller PostgreSQL journal reader pool.
_HEADERS = {"Cache-Control": "no-store", "Vary": "Authorization", "X-Content-Type-Options": "nosniff"}
_ERRORS = {
    401: "Sign in to use Right now.",
    403: "Right now is not available for this account.",
    422: "Invalid Right now request.",
    503: "Right now is temporarily unavailable.",
}


class _PrivateRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def private(request: Request) -> Response:
            try:
                response = await handler(request)
            except (RequestValidationError, InvalidChangeError):
                response = JSONResponse({"detail": _ERRORS[422]}, status_code=422)
            except Exception as error:  # May contain private input; do not log or attach it to the response.
                code = error.status_code if isinstance(error, HTTPException) and error.status_code in _ERRORS else 503
                response = JSONResponse({"detail": _ERRORS[code]}, status_code=code)
            response.headers.update(_HEADERS)
            return response

        return private


router = APIRouter(route_class=_PrivateRoute)


async def _owner(request: Request) -> str:
    # Do not register the host's standard auth function as a FastAPI dependency: that opts into Matrix HTTP mounting.
    return (await require_client_user(request)).user_id


_Owner = Annotated[str, Depends(_owner)]


def _direct_session(request: Request, owner: str) -> Callable[[], None]:
    current = client_session_guard(request, user_id=owner)

    def require_current() -> None:
        if not current():
            raise HTTPException(401)

    return require_current


def _same_runtime_authority(
    api: PluginContext,
    running: PluginContext,
    owner: str,
    available: dict[str, Destination],
) -> bool:
    # Core may reparse and republish equal API config while deliberately leaving the runtime generation unchanged.
    api_config, running_config = api.config, running.config
    return (
        api.runtime_paths == running.runtime_paths
        and api.state_root == running.state_root
        and exact_owner(owner, running_config, running.runtime_paths)
        and (
            api_config is running_config
            or api_config.effective_reload_state() == running_config.effective_reload_state()
        )
        and catalog(running, owner) == available
    )


@dataclass(frozen=True, slots=True)
class _RequestAuthority:
    request: Request
    owner: str
    context: PluginContext
    live: Runtime
    available: dict[str, Destination]
    require_session: Callable[[], None]

    def _current(self) -> PluginContext | None:
        current = plugin_context(self.request)
        if (
            current.config is self.context.config
            and current.runtime_paths == self.context.runtime_paths
            and current.state_root == self.live.root
            and runtime() is self.live
        ):
            return current
        return None

    def active(self, *, receipt: bool = False) -> bool:
        current = self._current()
        allowed = current is not None and (
            not receipt
            or (
                exact_owner(self.owner, current.config, current.runtime_paths)
                and catalog(current, self.owner) == self.available
            )
        )
        self.require_session()
        return allowed

    def verified(self) -> bool:
        current = self._current()
        return (
            current is not None
            and catalog(current, self.owner) == self.available
            and _same_runtime_authority(current, self.live.lifecycle.context(), self.owner, self.available)
        )


def _authority(request: Request, owner: str) -> _RequestAuthority | None:
    require_session = _direct_session(request, owner)
    context = plugin_context(request)
    config = context.config
    if not exact_owner(owner, config, context.runtime_paths):
        raise HTTPException(403)
    if (live := runtime()) is None:
        return None
    available = catalog(context, owner)
    if not _same_runtime_authority(context, live.lifecycle.context(), owner, available):
        return None
    return _RequestAuthority(request, owner, context, live, available, require_session)


def _work(
    store: Store,
    available: dict[str, Destination],
    change: Change | None,
) -> tuple[Snapshot, int]:
    try:
        snapshot = store.snapshot(available) if change is None else store.mutate(change, available)
    except ConflictError as error:
        return error.snapshot, 409
    return snapshot, 200


def _projection(snapshot: Snapshot, available: dict[str, Destination]) -> State:
    status = None
    if (stored := snapshot.status) is not None:
        setter = Setter(kind="self")
        if stored.setter_destination is not None:
            label = available.get(stored.setter_destination)
            setter = Setter(
                kind="agent",
                recipient_id=label.option.recipient_id if label else None,
                name=label.option.agent_name if label else None,
            )
        status = Status(text=stored.text, setter=setter, created_at=stored.created_at, expires_at=stored.expires_at)
    return State(
        revision=snapshot.revision,
        server_now=snapshot.server_now,
        automatic=snapshot.preferences.automatic,
        audience=snapshot.preferences.audience,
        time_zone=snapshot.preferences.time_zone,
        available=tuple(item.option for item in available.values()),
        status=status,
        can_undo=snapshot.can_undo,
        receipt=snapshot.receipt,
    )


def _state_response(state: State, owner: str, code: int, if_none_match: str | None) -> Response:
    exclude = set()
    if state.receipt is None:
        exclude.add("receipt")
    if not state.presentations:
        exclude.add("presentations")
    wire = state.model_dump(by_alias=True, mode="json", exclude=exclude)
    # Revalidate the entire view without hashing note text; its revision already identifies content changes.
    etag_view = state.model_dump(mode="json", exclude={"server_now": True, "status": {"text"}})
    etag = '"' + opaque_id("v", owner, etag_view) + '"'
    headers = {"ETag": etag}
    if if_none_match == etag:
        return Response(status_code=304, headers=headers)
    return JSONResponse(wire, status_code=code, headers=headers)


async def _wait_for_receipt_proof(
    reads: dict[str, asyncio.Task[tuple[str, str] | None]],
    owner: str,
    prove: Callable[[], Coroutine[Any, Any, tuple[str, str] | None]],
    deadline: float,
) -> tuple[str, str] | None:
    def reap(task: asyncio.Task[tuple[str, str] | None]) -> None:
        del reads[owner]
        if not task.cancelled():
            task.exception()  # Consume failures without retaining or logging their contents.

    proof = asyncio.create_task(prove(), name="right-now-receipt-proof", context=Context())
    reads[owner] = proof
    proof.add_done_callback(reap, context=Context())
    try:
        done, _ = await asyncio.wait({proof}, timeout=max(0.0, deadline - monotonic()))
        return proof.result() if done and not proof.cancelled() else None
    finally:
        # Core keeps ownership of the read until its worker settles; never join that drain on this request.
        if not proof.done():
            proof.cancel()


async def _read_receipt_proof(
    request: Request,
    owner: str,
    source: Source,
    sender: str,
    current: Callable[[], bool],
    *,
    expected_body: str | None,
) -> tuple[str, str] | None:
    if source.span_id is None or not current():
        return None
    try:
        delivery = await acknowledged_authored_reply(
            request,
            source.room_id,
            sender_id=sender,
            source_event_id=source.event_id,
            source_timestamp_ms=source.origin_ms,
            span_id=source.span_id,
            thread_id=source.thread_id,
            expected_body=expected_body,
        )
        if delivery is not None and current() and (await require_room_member(request, source.room_id)).user_id == owner:
            return delivery
    except HTTPException as error:
        if error.status_code == 401:
            raise
    except Exception:
        return None  # Optional journal or membership failure must not break authenticated state reads.
    return None


async def _recover_receipt(
    request: Request,
    store: Store,
    cache: Presentations,
    available: dict[str, Destination],
    view: Snapshot,
    active: Callable[[], bool],
) -> Snapshot:
    source, until = view.pending_source, view.receipt_until
    if source is None or until is None or source.destination_id not in view.preferences.audience:
        return view
    destination = available.get(source.destination_id)
    owner = store.owner

    def idle() -> bool:
        callback = cache.pending.get((owner, source.turn_id))
        return callback is None or not callback.finishing

    reads = cache.receipt_reads
    if destination is None or not idle() or owner in reads or len(reads) >= _MAX_RECEIPT_READS:
        return view
    deadline = monotonic() + _RECEIPT_PROOF_SECONDS
    closed = Event()

    def can_bind() -> bool:
        return (
            not closed.is_set()
            and active()
            and idle()
            and monotonic() < deadline
            and source.origin_ms <= store.clock() < until
        )

    # Automatic recovery binds only a completed native reply's coordinates, never its text.
    prove = partial(
        _read_receipt_proof,
        request,
        owner,
        source,
        destination.user_id,
        can_bind,
        expected_body=None if view.pending_automatic else CONTROL_REPLY,
    )
    try:
        delivery = await _wait_for_receipt_proof(reads, owner, prove, deadline)
    except asyncio.CancelledError:
        closed.set()
        raise
    if delivery is not None and await _owner(request) == owner and can_bind():
        ticket = Ticket(owner, source, view.revision - 1)
        facts = FinalDelivery(source.turn_id, source.room_id, source.thread_id, source.destination_id, *delivery)
        guard = Store(store.path.parent, owner, clock=store.clock, active=can_bind)
        try:
            # Do not time out a to_thread write; the same cutoff is checked inside its transaction.
            with suppress(RuntimeError):
                await asyncio.to_thread(guard.anchor, ticket, view.revision, facts, available, recovering=True)
        finally:
            closed.set()  # Also veto a queued or staged worker if the caller cancels.
    return await asyncio.to_thread(store.snapshot, available)


async def _serve(request: Request, owner: str, change: Change | None = None) -> Response:
    if (auth := _authority(request, owner)) is None:
        raise HTTPException(503)
    store = Store(auth.live.root, owner, active=auth.active)
    view, code = await asyncio.to_thread(_work, store, auth.available, change)
    cache = auth.live.presentations
    if change is None and view.pending_source is not None:
        view = await _recover_receipt(request, store, cache, auth.available, view, partial(auth.active, receipt=True))
    if await _owner(request) != owner:
        raise HTTPException(401)
    auth.require_session()
    if not auth.verified():
        raise HTTPException(503)
    state = _projection(view, auth.available)
    state.presentations = cache.rows(owner, state.revision, state.server_now)
    auth.require_session()
    return _state_response(state, owner, code, request.headers.get("if-none-match") if change is None else None)


@router.get("/state", response_model=State)
async def state(request: Request, owner: _Owner) -> Response:
    """Read only the authenticated human's current server state."""
    return await _serve(request, owner)


@router.post("/change", response_model=State, responses={409: {"model": State}})
async def change(request: Request, owner: _Owner, payload: Change) -> Response:
    """Conditionally mutate the owner's state, returning the current view even on conflict."""
    return await _serve(request, owner, payload)


def _receipt(view: Snapshot, row: Row) -> Source | None:
    receipt = view.receipt
    if receipt is not None and (receipt.room_id, receipt.thread_id, receipt.event_id) == (
        row.room_id,
        row.thread_id,
        row.event_id,
    ):
        return view.receipt_source
    return None


@router.post("/presentation", response_model=Rendition)
async def presentation(request: Request, owner: _Owner, payload: Present) -> Rendition:
    """Verify the authenticated owner, source, terminal revision, and complete room state."""
    denied = Rendition()
    if (auth := _authority(request, owner)) is None:
        return denied
    available, cache = auth.available, auth.live.presentations
    store = Store(auth.live.root, owner, active=auth.active)
    with store.watch(payload.revision) as watch:
        view = await asyncio.to_thread(store.snapshot, available)
        if view.revision != payload.revision or not watch.valid:
            return denied
        row = payload.row()
        cache.prune(view.server_now)
        answer = cache.answers.get((owner, row))
        if answer is not None and answer.revision != view.revision:
            answer = None
        receipt_source = _receipt(view, row)
        source = answer.source if answer is not None else receipt_source
        destination = available.get(source.destination_id) if source is not None else None
        terminal = answer.event_revision_id if answer is not None else view.receipt_revision_id
        if (
            source is None
            or terminal is None
            or terminal != payload.effective_event_id
            or destination is None
            or destination.user_id != row.sender_id
            or source.destination_id not in view.preferences.audience
        ):
            return denied
        room = await verified_message_room_state(
            request,
            row.room_id,
            event_id=row.event_id,
            revision_event_id=terminal,
            sender_id=row.sender_id,
            thread_id=row.thread_id,
            event_types=ROOM_TYPES,
            revision_proof=payload.revision_proof,
            source_event_id=source.event_id,
            source_timestamp_ms=source.origin_ms,
        )
        trusted = trusted_users(available, view.preferences.audience)
        # Core holds its live session, responder and observed room proof through its final I/O.
        if not private_room(room, owner, row.sender_id, trusted) or not auth.verified():
            return denied  # A missing device proof is not an owner-wide revocation.
        now = now_ms()
        if view.status is not None and view.status.expires_at <= now:
            return denied
        if answer is not None and (cache.answers.get((owner, row)) is not answer or answer.until <= now):
            answer = None
        show_receipt = (
            source == receipt_source
            and view.receipt_revision_id == terminal
            and view.receipt_until is not None
            and now < view.receipt_until
        )
        approved = Rendition.verified(terminal, answer, show_receipt=show_receipt)
        auth.require_session()
        return approved if watch.valid else denied
