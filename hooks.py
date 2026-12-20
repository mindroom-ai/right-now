"""Use only callback-local authored authority, then join to the actual successful native reply."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from mindroom.plugin_api import (
    EVENT_MESSAGE_AFTER_RESPONSE,
    EVENT_MESSAGE_CANCELLED,
    EVENT_TURN_AUTHORED,
    AfterResponseContext,
    AuthoredReply,
    AuthoredTurnContext,
    CancelledResponseContext,
    hook,
)

from . import guidance
from .access import catalog, trusted_users
from .conversation import interpret
from .lifecycle import reconcile_config as reconcile_config  # noqa: PLC0414 - Core discovers this re-export
from .lifecycle import runtime
from .models import CONTROL_REPLY, SOURCE_MS, FinalDelivery, Row, Source, Undo, reply_event_id
from .presentation import Pending, PrivateAnswer
from .room import ROOM_TYPES, private_room
from .store import ConflictError, InvalidChangeError, Store, now_ms

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from mindroom.plugin_api import AuthoredTurn, Config, IsolatedModelRoute, PluginLifecycle

    from .access import Destination
    from .conversation import Intent
    from .presentation import Presentations
    from .store import Snapshot, WireWatch

_INSPECT_REPLY = "I checked."
_REFUSED_REPLY = "I couldn\u2019t complete that request."
_PRIVATE_CONTROL_REPLIES = {"undone": "The status change was undone.", "refused": "The status did not change."}
_CLARIFY_REPLY = "Could you share the relevant details or the decision you\u2019re facing? I can suggest next steps."
_DISCUSSION_SECONDS = 8
_AUTHORED_WINDOW_SECONDS = 22


@dataclass(frozen=True, slots=True)
class _Scope:
    lifecycle: PluginLifecycle
    task: asyncio.Task[object]
    cache: Presentations
    config: Config
    owner: str
    available: dict[str, Destination]
    destination: str
    route: IsolatedModelRoute
    store_root: Path
    authority: Callable[[], bool]
    delivery: Pending | None = None

    @property
    def store(self) -> Store:
        return Store(self.store_root, self.owner, active=self.active)

    def active(self) -> bool:
        live = runtime()
        return (
            not self.task.done()
            and not self.task.cancelling()
            and live is not None
            and live.lifecycle is self.lifecycle
            and (self.delivery is None or self.cache.pending.get(self.delivery.key) is self.delivery)
            and self.lifecycle.context().config is self.config
            and self.authority() is True
        )

    async def prove(
        self,
        ctx: AuthoredTurnContext | AfterResponseContext,
        turn: AuthoredTurn,
        view: Snapshot,
    ) -> Callable[[], bool] | None:
        if not self.active() or not ctx.is_active() or self.destination not in view.preferences.audience:
            return None
        state = await ctx.query_room_state_snapshot(turn.room_id, ROOM_TYPES)
        trusted = trusted_users(self.available, view.preferences.audience)
        if (
            not private_room(state, self.owner, turn.agent_user_id, trusted)
            or not await turn.source_is_current()
            or turn.model_route() != self.route
        ):
            return None

        def permit() -> bool:
            return (
                0 <= now_ms() - turn.server_timestamp_ms < SOURCE_MS
                and catalog(self.lifecycle.context(), self.owner) == self.available
                and self.active()
            )

        return permit if permit() else None


def _scope(ctx: AuthoredTurnContext | AfterResponseContext, turn: AuthoredTurn) -> _Scope | None:
    if (
        ctx.parent_turn_id is not None
        or not ctx.is_active()
        or (live := runtime()) is None
        or (task := asyncio.current_task()) is None
        or (authority := turn.capture_authority()) is None
    ):
        return None
    lifecycle, cache = live.lifecycle, live.presentations
    context = lifecycle.context()
    if (
        context.runtime_paths != ctx.runtime_paths
        or context.config is not ctx.config
        or (route := turn.model_route()) is None
    ):
        return None
    available = catalog(context, turn.author_id)
    for key, destination in available.items():
        if destination.matches(turn.agent_name, turn.agent_user_id, route):
            return _Scope(
                lifecycle,
                task,
                cache,
                context.config,
                turn.author_id,
                available,
                key,
                route,
                context.state_root,
                authority,
            )
    return None


def _source(turn: AuthoredTurn, destination: str) -> Source:
    return Source(
        turn.turn_id,
        turn.source_event_id,
        turn.revision,
        turn.server_timestamp_ms,
        turn.room_id,
        turn.thread_id,
        destination,
        turn.span_id,
    )


def _question(turn: AuthoredTurn, scope: _Scope) -> str:
    # The display label is punctuation, not authority; it needs the admitted original's exact structured target.
    text = turn.text.lstrip()
    if not text.startswith("@"):
        return text
    target = re.escape(turn.agent_user_id)
    if turn.mention_user_ids == (turn.agent_user_id,):
        name = scope.available[scope.destination].option.agent_name
        if name and not any(char in name for char in "@,:\n\r"):
            target = rf"(?:{target}|{re.escape(f'@{name}')})"
    elif turn.mention_user_ids:
        return ""
    return re.sub(rf"^{target}[:,]?[ \t\u00a0]+", "", text, count=1)


@hook(EVENT_TURN_AUTHORED)
async def authored(ctx: object) -> AuthoredReply | None:
    """Handle approved standalone controls and discussion before any ordinary tool planning."""
    if not isinstance(ctx, AuthoredTurnContext):
        return None
    try:
        return await _authored(ctx)
    except Exception:
        return None  # Optional authority is unavailable; never report exception contents or private input.


async def _authored(ctx: AuthoredTurnContext) -> AuthoredReply | None:
    deadline = asyncio.get_running_loop().time() + _AUTHORED_WINDOW_SECONDS
    turn = ctx.turn
    if (scope := _scope(ctx, turn)) is None:
        return None
    source = _source(turn, scope.destination)
    available = scope.available
    view = await asyncio.to_thread(scope.store.observe, source, available)
    if view is None:
        return None
    question = _question(turn, scope)
    # Only interpret stated deadlines at the source time; admission and writes still use live time.
    intent = interpret(question, replace(view, server_now=source.origin_ms))
    classification = guidance.classification_prompt(question) if intent is None and view.status is not None else None
    if (intent is None and classification is None) or await scope.prove(ctx, turn, view) is None:
        return None
    pending = Pending(scope.owner, source, view.revision, source.origin_ms + SOURCE_MS)
    if classification is not None and view.status is not None and guidance.discussion_only(view.status.text):
        return await _discussion(ctx, turn, scope, pending, question, classification, deadline)
    if intent is not None:
        pending = await _apply(ctx, turn, scope, intent, pending, view)
    if pending.control is not None or pending.receipt_ticket is not None or classification is not None:
        scope.cache.stage(pending, now_ms())
    return AuthoredReply(_fixed_reply(pending)) if pending.control is not None else None


def _fixed_reply(pending: Pending) -> str:
    if pending.control == "discussion":
        return _CLARIFY_REPLY
    if pending.control == "refused":
        return _REFUSED_REPLY
    return _INSPECT_REPLY if pending.control == "inspect" else CONTROL_REPLY


async def _discussion(
    ctx: AuthoredTurnContext,
    turn: AuthoredTurn,
    scope: _Scope,
    pending: Pending,
    question: str,
    classification: str,
    deadline: float,
) -> AuthoredReply | None:
    until = min(deadline, asyncio.get_running_loop().time() + _DISCUSSION_SECONDS)
    instructions = guidance.CLASSIFICATION_INSTRUCTIONS
    with scope.store.watch(pending.revision) as watch:
        async with asyncio.timeout_at(until):
            label = await _isolated(ctx, turn, scope, pending, watch, classification, instructions)
    if not guidance.needs_context(question):
        if label == guidance.OWNER_INFORMATION:
            scope.cache.stage(replace(pending, information_approved=True), now_ms())
        elif label == guidance.OWNER_DELIBERATION:
            scope.cache.stage(replace(pending, control="discussion"), now_ms())
    # Claim the turn before tool planning, but never put a note-selected answer on Matrix.
    return AuthoredReply(_CLARIFY_REPLY) if label == guidance.OWNER_DELIBERATION else None


async def _apply(
    ctx: AuthoredTurnContext,
    turn: AuthoredTurn,
    scope: _Scope,
    intent: Intent,
    pending: Pending,
    view: Snapshot,
) -> Pending:
    """A fresh proof is still required even for the one store transaction following admission."""
    action = intent.action
    if action == "inspect":
        return replace(pending, control="inspect")
    if intent.automatic and (not view.preferences.automatic or view.status is not None):
        return pending
    admitted = await asyncio.to_thread(scope.store.admit, pending.source, scope.available, revision=view.revision)
    if admitted is None:
        return _refused(intent, pending)
    ticket, verified = admitted
    if (permit := await scope.prove(ctx, turn, verified)) is None:
        return _refused(intent, pending)
    store = Store(scope.store_root, scope.owner, active=permit)
    try:
        saved = await asyncio.to_thread(
            store.mutate,
            action,
            scope.available,
            ticket=ticket,
            automatic=intent.automatic,
        )
    except (ConflictError, InvalidChangeError, RuntimeError):
        return _refused(intent, pending)
    scope.cache.rows(scope.owner, saved.revision, saved.server_now)
    undone = isinstance(action, Undo)
    return replace(
        pending,
        revision=saved.revision,
        control=("undone" if undone else "done") if intent.standalone else None,
        receipt_ticket=None if undone else ticket,
    )


def _refused(intent: Intent, pending: Pending) -> Pending:
    return replace(pending, control="refused") if intent.standalone else pending


@hook(EVENT_MESSAGE_CANCELLED)
async def cancelled(ctx: object) -> None:
    """A failed/cancelled reply cannot leave a presentable result."""
    if isinstance(ctx, CancelledResponseContext) and ctx.turn_id is not None and (live := runtime()) is not None:
        live.presentations.pending.pop((ctx.info.envelope.requester_id, ctx.turn_id), None)


def _row(ctx: AfterResponseContext, turn: AuthoredTurn) -> tuple[Row, str] | None:
    result = ctx.result
    envelope, event = result.envelope, result.response_event_id
    room, thread = envelope.room_id, envelope.target.resolved_thread_id
    if (
        ctx.turn_id != turn.turn_id
        or (envelope.requester_id, envelope.agent_name, room, thread)
        != (turn.author_id, turn.agent_name, turn.room_id, turn.thread_id)
        or result.response_kind != "ai"
        or not reply_event_id(event, turn.source_event_id, thread)
    ):
        return None
    terminal = result.response_event_revision_id
    if terminal is None or not reply_event_id(terminal, turn.source_event_id, thread):
        return None
    return Row(room_id=room, thread_id=thread, event_id=event, sender_id=turn.agent_user_id), terminal


def _inspect(view: Snapshot) -> str:
    if (status := view.status) is None:
        return "There is no active Right now status."
    expiry = datetime.fromtimestamp(status.expires_at / 1000, UTC).astimezone(ZoneInfo(view.preferences.time_zone))
    return f"{status.text}\n\nClears at {expiry:%Y-%m-%d %H:%M %Z}."


# A separate optional provider call uses the host's authored-call budget, not the short notification-hook default.
@hook(EVENT_MESSAGE_AFTER_RESPONSE, timeout_ms=30_000)
async def after_response(ctx: object) -> None:
    """The Matrix event already carries the safe answer; only the direct channel may replace its prose."""
    if not isinstance(ctx, AfterResponseContext):
        return
    try:
        await _after_response(ctx)
    except Exception:
        return  # In particular never log a provider body, refusal, prompt, or local private rendition.


async def _after_response(ctx: AfterResponseContext) -> None:
    if (turn := ctx.authored_turn) is None or (scope := _scope(ctx, turn)) is None:
        return
    delivered = _row(ctx, turn)
    if delivered is None or (pending := scope.cache.begin(turn.author_id, turn.turn_id)) is None:
        return
    try:
        if pending.source == _source(turn, scope.destination) and pending.until > now_ms():
            await _deliver(ctx, turn, replace(scope, delivery=pending), pending, *delivered)
    finally:
        scope.cache.discard(pending)


async def _deliver(
    ctx: AfterResponseContext,
    turn: AuthoredTurn,
    scope: _Scope,
    pending: Pending,
    row: Row,
    terminal: str,
) -> None:
    answer = ctx.result.response_text
    if not _matches_reply(ctx, scope, pending) and not _fallback_receipt(ctx, scope, pending):
        return
    with scope.store.watch(pending.revision) as watch:
        if (current := await _current(ctx, turn, scope, pending, watch)) is None:
            return
        view, permit = current
        if (ticket := pending.receipt_ticket) is not None:
            delivery = FinalDelivery(
                turn.turn_id,
                row.room_id,
                row.thread_id,
                scope.destination,
                row.event_id,
                terminal,
            )
            store = Store(scope.store_root, scope.owner, active=permit)
            await asyncio.to_thread(store.anchor, ticket, view.revision, delivery, scope.available)
            return  # A receipt never runs a classifier or private rendition, even when binding fails.
        text = await _private_answer(ctx, turn, scope, pending, answer, view, watch)
        if text is None or not permit():
            return
        until = view.status.expires_at if view.status is not None else pending.until
        scope.cache.publish(
            scope.owner,
            row,
            PrivateAnswer(
                pending.source,
                terminal,
                view.revision,
                until,
                text,
            ),
            now_ms(),
        )


def _matches_reply(ctx: AfterResponseContext, scope: _Scope, pending: Pending) -> bool:
    if pending.control is not None:
        return ctx.result.response_text == _fixed_reply(pending)
    run = ctx.run
    return run is None or (
        run.fallback_from is None
        and run.parent_run_id is None
        and run.workflow_run_id is None
        and run.model_name in (None, scope.route.model_name)
    )


def _fallback_receipt(ctx: AfterResponseContext, scope: _Scope, pending: Pending) -> bool:
    # Core projects the original model as fallback_from and the settled root model as model_name.
    run = ctx.run
    return (
        pending.receipt_ticket is not None
        and pending.control is None
        and run is not None
        and run.parent_run_id is None
        and run.workflow_run_id is None
        and run.fallback_from == scope.route.model_name
        and run.model_name not in (None, scope.route.model_name)
    )


async def _private_answer(
    ctx: AfterResponseContext,
    turn: AuthoredTurn,
    scope: _Scope,
    pending: Pending,
    answer: str,
    view: Snapshot,
    watch: WireWatch,
) -> str | None:
    if (control := pending.control) is not None:
        if control == "discussion" and view.status is not None:
            prompt = guidance.discussion_prompt(view.status, view.server_now, _question(turn, scope))
            async with asyncio.timeout(_DISCUSSION_SECONDS):
                text = await _isolated(ctx, turn, scope, pending, watch, prompt, guidance.DISCUSSION_INSTRUCTIONS)
            return guidance.discussion_answer(text)
        return _inspect(view) if control == "inspect" else _PRIVATE_CONTROL_REPLIES.get(control)
    if view.status is None or ctx.run is None or ctx.run.tool_count != 0 or not guidance.private_prose(answer):
        return None
    question = _question(turn, scope)
    if (classification := guidance.classification_prompt(question)) is None:
        return None
    if not pending.information_approved:
        instructions = guidance.CLASSIFICATION_INSTRUCTIONS
        async with asyncio.timeout(_DISCUSSION_SECONDS):
            label = await _isolated(ctx, turn, scope, pending, watch, classification, instructions)
        if label not in (guidance.OWNER_INFORMATION, guidance.OWNER_DELIBERATION):
            return None
    prompt = guidance.adaptation_prompt(view.status, view.server_now, question, answer)
    text = await _isolated(ctx, turn, scope, pending, watch, prompt, guidance.ADAPTATION_INSTRUCTIONS)
    return guidance.rendition(text, answer)


async def _current(
    ctx: AuthoredTurnContext | AfterResponseContext,
    turn: AuthoredTurn,
    scope: _Scope,
    pending: Pending,
    watch: WireWatch,
) -> tuple[Snapshot, Callable[[], bool]] | None:
    view = await asyncio.to_thread(scope.store.delivery_current, pending.source, pending.revision, scope.available)
    if view is None or not watch.valid or (authority := await scope.prove(ctx, turn, view)) is None:
        return None
    expiry = min(pending.until, view.status.expires_at) if view.status is not None else pending.until

    def permit() -> bool:
        return now_ms() < expiry and authority() and watch.valid

    return (view, permit) if permit() else None


async def _isolated(
    ctx: AuthoredTurnContext | AfterResponseContext,
    turn: AuthoredTurn,
    scope: _Scope,
    pending: Pending,
    watch: WireWatch,
    prompt: str,
    instructions: tuple[str, ...],
) -> str:
    permit: Callable[[], bool] | None = None

    async def authorize() -> Callable[[], bool] | None:
        nonlocal permit
        current = await _current(ctx, turn, scope, pending, watch)
        permit = current[1] if current is not None and current[0].status is not None else None
        return permit

    text = await turn.complete(prompt, route=scope.route, instructions=instructions, authorize=authorize)
    # Neither a stale dispatch proof nor a fresh room read alone is enough to publish helper output.
    if text and permit is not None and permit() and await _current(ctx, turn, scope, pending, watch) is not None:
        return text if permit() else ""
    return ""
