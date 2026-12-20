"""Own expiry and reconcile offline consent when the primary adopts a catalog."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from functools import partial
from typing import TYPE_CHECKING, NamedTuple

from mindroom.plugin_api import EVENT_CONFIG_RELOADED, ConfigReloadedContext, get_logger, hook

from .access import catalog
from .presentation import Presentations
from .store import now_ms, sweep

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Collection, Coroutine
    from pathlib import Path

    from mindroom.plugin_api import Config, PluginLifecycle

    from .access import CatalogContext
    from .store import Reset

SWEEP_SECONDS = 10.0
_LOCK = "maintenance_lock"
_STOP = "maintenance_stop"
_PENDING = "pending_reset"
_RECEIPT_READS = "receipt_reads"
logger = get_logger(__name__)


class Runtime(NamedTuple):
    """One primary lifespan with its private cache and last reconciled config."""

    lifecycle: PluginLifecycle
    presentations: Presentations
    stop: asyncio.Event
    config: Config | None
    root: Path


_runtime: Runtime | None = None
_maintenance_lock: asyncio.Lock | None = None


def runtime() -> Runtime | None:
    """Only a running primary with reconciled consent issues live config and private state."""
    live = _runtime
    if live is None or live.stop.is_set() or live.config is None or not live.lifecycle.is_current():
        return None
    return live if live.lifecycle.context().config is live.config else None


async def _settled(work: Coroutine[object, object, None]) -> None:
    # A timed-out observer or retired lifespan must not leave an unowned transaction running behind it.
    task = asyncio.create_task(work)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


async def _sweep(
    root: Path,
    allowed: Callable[[str], Collection[str]] | None = None,
    *,
    pending: dict[Path, Reset] | None = None,
    fresh: bool = False,
) -> None:
    reset = pending.get(root) if pending is not None else None
    try:
        await _settled(
            asyncio.to_thread(sweep, root, allowed, check_resets=pending is not None, pending=reset, fresh=fresh),
        )
    except Exception as error:
        logger.warning("right_now_sweep_failed", error_type=type(error).__name__)
        msg = "Right now maintenance did not complete"
        raise RuntimeError(msg) from None
    if pending is not None and pending.get(root) == reset:
        pending.pop(root, None)  # A disabled teardown may have armed a stronger reset while we drained.


def _allowed(context: CatalogContext, owner: str) -> Collection[str]:
    try:
        return catalog(context, owner)
    except Exception as error:
        logger.warning("right_now_catalog_unverified", error_type=type(error).__name__)
        return ()


def _adopt(live: Runtime, config: Config | None) -> Runtime:
    global _runtime
    updated = live._replace(config=config)
    if _runtime is live:
        _runtime = updated
    return updated


@hook(EVENT_CONFIG_RELOADED, scope="service")
async def reconcile_config(ctx: object) -> None:
    """Fence account and authored work while Core's best-effort observer reconciles a reused lifespan."""
    if isinstance(ctx, ConfigReloadedContext) and ctx.is_active() and (lock := _maintenance_lock) is not None:
        await _settled(_maintain(lock))


async def _maintain(lock: asyncio.Lock, *, tick: asyncio.Event | None = None) -> None:
    async with lock:
        live = _runtime
        if (
            live is None
            or (tick is not None and live.stop is not tick)
            or live.lifecycle.process_state[_LOCK] is not lock
            or live.stop.is_set()
            or not live.lifecycle.is_current()
        ):
            return
        # A notification can be late or entirely absent. Only the serving config has authority here.
        context = live.lifecycle.context()
        config, root = context.config, live.root
        pending: dict[Path, Reset] = live.lifecycle.process_state[_PENDING]
        if live.config is config and root not in pending:
            if tick is not None:
                live.presentations.prune(now_ms())
                await _sweep(root)
            return

        paused = _adopt(live, None)
        paused.presentations.clear()
        fresh = root not in pending
        pending.setdefault(root, "consent")
        await _sweep(root, partial(_allowed, context), pending=pending, fresh=fresh)
        if (
            _runtime is paused
            and not paused.stop.is_set()
            and paused.lifecycle.is_current()
            and paused.lifecycle.context().config is config
            and root not in pending
        ):
            _adopt(paused, config)


async def _periodic(stop: asyncio.Event, lock: asyncio.Lock) -> None:
    while not stop.is_set():
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), SWEEP_SECONDS)
        with suppress(RuntimeError):  # Already logged without exception details; retry on the next tick.
            await _maintain(lock, tick=stop)


@asynccontextmanager
async def lifespan(lifecycle: PluginLifecycle) -> AsyncGenerator[None]:
    """Drain the prior expiry worker and catch up before this generation announces startup."""
    global _maintenance_lock, _runtime  # These belong to the active plugin generation.
    state = lifecycle.process_state
    lock = state.setdefault(_LOCK, asyncio.Lock())
    pending: dict[Path, Reset] = state.setdefault(_PENDING, {})
    stop = asyncio.Event()
    if (previous := state.get(_STOP)) is not None:
        previous.set()  # Core starts the replacement before stopping the old lifespan.
    state[_STOP] = stop
    try:
        async with lock:
            context = lifecycle.context()
            root = context.state_root
            await _sweep(root, partial(_allowed, context), pending=pending)
        # A replacement must not start another proof while the previous generation's reader drains.
        private = Presentations(state.setdefault(_RECEIPT_READS, {}))
        _runtime = Runtime(lifecycle, private, stop, context.config, root)
        _maintenance_lock = lock
        task = asyncio.create_task(_periodic(stop, lock), name="right-now-expiry")
        try:
            yield
        finally:
            if _runtime is not None and _runtime.lifecycle is lifecycle:
                _runtime = None
                _maintenance_lock = None
            private.clear()
            stop.set()
            disabled = lifecycle.stop_reason == "disabled"
            if disabled:
                # Core reports no successful successor even if a failed startup already replaced the stop event.
                pending[root] = "disable"  # Latch before any suspended teardown work.
            try:
                await asyncio.shield(task)
            finally:
                if disabled or lifecycle.stop_reason == "shutdown":
                    async with lock:
                        if disabled:
                            await _sweep(root, pending=pending)
                        else:
                            await _sweep(root)  # Expiry only; leave any pending reset for startup.
    finally:
        if state.get(_STOP) is stop:
            state.pop(_STOP)
