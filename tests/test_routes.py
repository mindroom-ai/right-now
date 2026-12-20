# ruff: noqa: INP001 - these pytest files must not shadow the paired Core tests package
"""Real SDK plugin loading, bearer sessions and both host HTTP surfaces."""

from __future__ import annotations

import asyncio
import io
import json
import os
import sqlite3
import stat
import sys
import tarfile
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient
from mindroom import plugin_install
from mindroom.api.client_api import create_client_api_app
from mindroom.api.client_sessions import CLIENT_SESSION_TTL_SECONDS, client_session_store
from mindroom.cli.main import app
from mindroom.config.generated_agents import GeneratedAgentInfo
from mindroom.config.runtime import load_config
from mindroom.constants import resolve_runtime_paths
from mindroom.orchestration.config_updates import ConfigUpdatePlan, plugin_change_paths
from mindroom.orchestrator import _MultiAgentOrchestrator
from mindroom.plugin_lifecycle import PluginLifespans
from mindroom.plugin_testing import load_plugin
from mindroom.tool_system.plugin_imports import module_name
from mindroom.tool_system.plugins import config_plugins, prepare_plugins, publish_plugins, staged_plugins
from right_now.models import UNDO_MS, Configure, FinalDelivery, SetStatus, Source
from right_now.store import Store, now_ms
from typer.testing import CliRunner

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator, Mapping
    from types import ModuleType

    from fastapi import FastAPI, Request
    from mindroom.plugin_api import Config
    from mindroom.plugin_testing import LoadedPlugin

_ROOT = Path(__file__).resolve().parents[1]
_STATE = "/api/plugins/right-now/state"
_CHANGE = "/api/plugins/right-now/change"
_ALICE, _BOB = "@alice:localhost", "@bob:localhost"
_SETTINGS = {
    "eligible": [
        {"agent": "guide", "user_id": "@mindroom_guide:localhost", "models": ["default"]},
        {"agent": "secret", "user_id": "@mindroom_secret:localhost", "models": ["default"]},
        {"agent": "unproven", "user_id": "@wrong:localhost", "models": ["default"]},
    ],
}
_AGENTS = {
    "guide": {
        "matrix_username": "guide",
        "model": "default",
        "display_name": "Guide",
        "access": {"users": [_ALICE, _BOB]},
    },
    "secret": {
        "matrix_username": "secret",
        "model": "default",
        "display_name": "Secret agent",
        "access": {"users": [_BOB]},
    },
    "unproven": {
        "matrix_username": "unproven",
        "model": "default",
        "display_name": "Wrong identity",
        "access": {"users": [_ALICE]},
    },
    "omitted": {
        "matrix_username": "omitted",
        "model": "default",
        "display_name": "Not listed",
        "access": {"users": [_ALICE]},
    },
}
_CONFIG = {
    "administrators": ["@tester:localhost"],
    "authorization": {"aliases": {_ALICE: ["@bridge:localhost"]}},
    "agents": _AGENTS,
}


def _loaded(filename: str) -> ModuleType:
    return sys.modules[module_name("right-now", _ROOT, _ROOT / filename)]


@pytest.fixture
def local_runtime(tmp_path: Path) -> Path:
    """Use explicitly synthetic IDs, independent of Core's default homeserver name."""
    (tmp_path / ".env").write_text("MATRIX_HOMESERVER=http://localhost:8008\n")
    return tmp_path


def test_vendor_install_loads_root_manifest_from_config(local_runtime: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The CLI installs the public layout without enabling it; the host loads it once configured."""
    reviewed_ref = "a" * 40
    archive_root = f"right-now-{reviewed_ref}"
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        archive.add(_ROOT, arcname=archive_root, recursive=False)
        for path in _ROOT.iterdir():
            if path.suffix == ".py" or path.name == "mindroom.plugin.json":
                archive.add(path, arcname=f"{archive_root}/{path.name}")
    monkeypatch.setattr(plugin_install, "_resolve_commit", lambda _repository, _ref: reviewed_ref)
    monkeypatch.setattr(plugin_install, "_download_archive", lambda _repository, _commit: buffer.getvalue())

    config_path = local_runtime / "config.yaml"
    config = {**_CONFIG, "models": {"default": {"provider": "openai", "id": "unused"}}}
    config_path.write_text(json.dumps(config))
    spec = f"mindroom-ai/right-now@{reviewed_ref}"
    result = CliRunner().invoke(app, ["plugins", "install", spec, "--path", str(config_path)])
    assert result.exit_code == 0, result.output
    plugin_path = "plugins/right-now"
    assert f"- path: {plugin_path}\n" in result.output
    vendored = local_runtime / plugin_path
    assert (vendored / "mindroom.plugin.json").is_file()
    lock = json.loads((vendored / ".mindroom-plugin.lock.json").read_text())
    assert lock["repository"] == "mindroom-ai/right-now"
    assert lock["requested_ref"] == reviewed_ref
    assert lock["commit"] == reviewed_ref
    assert json.loads(config_path.read_text()) == config

    config_path.write_text(json.dumps({**config, "plugins": [{"path": plugin_path, "settings": _SETTINGS}]}))
    paths = resolve_runtime_paths(config_path=config_path, process_env={})
    with staged_plugins(load_config(paths), paths) as generation:
        assert not generation.skipped
        loaded = generation.plugins[vendored.resolve()]
        assert loaded.name == "right-now"
        assert loaded.routes_app is not None
        assert loaded.lifespan is not None
        assert loaded.discovered_hooks


@contextmanager
def _active_plugin(local_runtime: Path, config: Mapping[str, Any] = _CONFIG) -> Generator[LoadedPlugin]:
    with load_plugin(_ROOT, local_runtime, config=config, settings=_SETTINGS) as loaded:
        lifespans = PluginLifespans(loaded.runtime_paths, lambda: loaded.config)
        loaded._portal.call(lifespans.apply_published)
        try:
            yield loaded
        finally:
            loaded._portal.call(lifespans.stop)


@pytest.fixture
def plugin(local_runtime: Path) -> Iterator[LoadedPlugin]:
    """A disposable runtime with no external services."""
    with _active_plugin(local_runtime) as loaded:
        yield loaded


def _pause_startup(monkeypatch: pytest.MonkeyPatch, *, fails: bool = False) -> tuple[Event, Event]:
    entered, release = Event(), Event()
    maintenance = _loaded("lifecycle.py")
    sweep = maintenance._sweep

    async def startup(*args: object, **kwargs: object) -> None:
        entered.set()
        assert await asyncio.to_thread(release.wait, 8)
        if fails:
            msg = "synthetic startup failure"
            raise RuntimeError(msg)
        await sweep(*args, **kwargs)

    monkeypatch.setattr(maintenance, "_sweep", startup)
    return entered, release


@pytest.mark.parametrize("fails", [False, True])
def test_routes_require_completed_startup(local_runtime: Path, monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    """Published HTTP handlers cannot read or write before the startup sweep or after failed startup."""
    with load_plugin(_ROOT, local_runtime, config=_CONFIG, settings=_SETTINGS) as loaded:
        start, release = _pause_startup(monkeypatch, fails=fails)
        lifespans = PluginLifespans(loaded.runtime_paths, lambda: loaded.config)
        alice = loaded.client(_ALICE)
        mutation = {"action": "set", "revision": 0, "text": "must not persist"}
        pending = loaded._portal.start_task_soon(lifespans.apply_published)
        try:
            assert start.wait(5)
            assert loaded.client().get(_STATE).status_code == 401
            assert loaded.client("@bridge:localhost").get(_STATE).status_code == 403
            assert alice.get(_STATE).status_code == 503
            assert alice.post(_CHANGE, json=mutation).status_code == 503
            release.set()
            pending.result(5)
            response = alice.get(_STATE)
            if fails:
                assert response.status_code == 503
                assert alice.post(_CHANGE, json=mutation).status_code == 503
            else:
                assert response.status_code == 200
                assert response.json()["revision"] == 0
                assert response.json()["status"] is None
        finally:
            release.set()
            loaded._portal.call(lifespans.stop)


@pytest.mark.parametrize("phase", ["commit", "response"])
def test_routes_pin_lifecycle_during_reload(local_runtime: Path, monkeypatch: pytest.MonkeyPatch, phase: str) -> None:
    """Re-publishing identical config cannot carry a staged writer or returning read into the next lifespan."""
    with load_plugin(_ROOT, local_runtime, config=_CONFIG, settings=_SETTINGS) as loaded:
        running = PluginLifespans(loaded.runtime_paths, lambda: loaded.config)
        portal = loaded._portal
        portal.call(running.apply_published)
        alice = loaded.client(_ALICE)
        old_store = _loaded("store.py")
        old_routes = _loaded("routes.py")
        paused, release = Event(), Event()
        save, authenticate = old_store._save, old_routes._owner

        def staged(*args: object) -> None:
            save(*args)
            paused.set()
            assert release.wait(5)

        async def returning(request: Request) -> str:
            paused.set()
            assert await asyncio.to_thread(release.wait, 5)
            return await authenticate(request)

        if phase == "commit":
            monkeypatch.setattr(old_store, "_save", staged)
        else:
            monkeypatch.setattr(old_routes, "_owner", returning)

        async def perform() -> httpx.Response:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=alice.app),
                base_url="http://testserver",
                headers=alice.headers,
            ) as client:
                if phase == "commit":
                    return await client.post(_CHANGE, json={"action": "set", "revision": 0, "text": "retired"})
                return await client.get(_STATE)

        request = portal.start_task_soon(perform)
        try:
            assert paused.wait(5)
            publish_plugins(prepare_plugins(loaded.config, loaded.runtime_paths))
            release.set()
            retired = request.result(5)
            sweeping, swept = _pause_startup(monkeypatch)
            reload = portal.start_task_soon(running.apply_published)
            try:
                assert sweeping.wait(5)
                assert alice.get(_STATE).status_code == 503
            finally:
                swept.set()
            reload.result(5)
            assert retired.status_code == 503
            assert alice.get(_STATE).json()["status"] is None
        finally:
            release.set()
            portal.call(running.stop)


def _stored_rows(path: Path) -> dict[str, tuple[dict[str, Any], int | None]]:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return {
            owner: (json.loads(record), due)
            for owner, record, due in db.execute("SELECT owner, record, due FROM state")
        }


def _seed_disable_rows(root: Path, selected: str) -> Path:
    allowed = {selected}
    clock = now_ms() - 1
    opt_in = Configure.model_validate(
        {
            "action": "configure",
            "revision": 0,
            "audience": [selected],
            "automatic": True,
            "timeZone": "America/Los_Angeles",
        },
    )
    alice = Store(root, _ALICE, clock=lambda: clock)
    alice.mutate(opt_in, allowed)
    alice.mutate(SetStatus(action="set", revision=1, text="invented-prior-note"), allowed)
    bob = Store(root, _BOB, clock=lambda: clock)
    bob.mutate(SetStatus(action="set", revision=0, text="invented-no-audience-note"), ())
    tester = Store(root, "@tester:localhost", clock=lambda: clock)
    tester.mutate(opt_in, allowed)
    clock += 1
    source = Source("turn", "$source", (0, "original"), clock, "!private:localhost", "$thread", selected)
    admitted = alice.admit(source, allowed)
    assert admitted is not None
    ticket, view = admitted
    written = alice.mutate(
        SetStatus(action="set", revision=view.revision, text="invented-active-note"),
        allowed,
        ticket=ticket,
    )
    proof = FinalDelivery("turn", source.room_id, "$thread", selected, "$reply", "$terminal")
    assert alice.anchor(ticket, written.revision, proof, allowed)
    auto_admitted = tester.admit(source, allowed)
    assert auto_admitted is not None
    auto_ticket, auto_view = auto_admitted
    tester.mutate(
        SetStatus(action="set", revision=auto_view.revision, text="invented-automatic-note"),
        allowed,
        ticket=auto_ticket,
        automatic=True,
    )
    return alice.path


def _assert_disabled_rows(
    path: Path,
    before: dict[str, tuple[dict[str, Any], int | None]],
    disable_after: int,
) -> None:
    after = _stored_rows(path)
    assert after.keys() == before.keys()
    for owner, (record, due) in after.items():
        previous = before[owner][0]
        assert record == {
            **previous,
            "revision": previous["revision"] + 1,
            "boundary": record["boundary"],
            "auto_base": None,
            "preferences": {**previous["preferences"], "audience": [], "automatic": False},
            "status": None,
            "undo": None,
            "anchor": None,
        }
        assert record["boundary"] >= max(previous["boundary"], disable_after)
        assert due is None
    assert b"invented-" not in path.read_bytes()


@pytest.mark.parametrize("transition", ["disable", "failed_start", "reload", "shutdown_restart"])
def test_retiring_lifespan_scrubs_all_notes_only_without_a_successor(
    local_runtime: Path,
    monkeypatch: pytest.MonkeyPatch,
    transition: str,
) -> None:
    """Read the SQLite file directly, before any owner read can expire or reconcile the rows."""
    # Each SDK fixture creates its own HTTP loop, unlike publications within one real primary.
    process_state: dict[str, Any] = {}
    monkeypatch.setattr("mindroom.plugin_lifecycle.plugin_process_state", lambda _name: process_state)
    with load_plugin(_ROOT, local_runtime, config=_CONFIG, settings=_SETTINGS) as loaded:
        current = loaded.config
        paths, portal = loaded.runtime_paths, loaded._portal
        running = PluginLifespans(paths, lambda: current)
        portal.call(running.apply_published)
        try:
            root = running._running["right-now"].lifecycle.context().state_root
            selected = loaded.client(_ALICE).get(_STATE).json()["available"][0]["id"]
            path = _seed_disable_rows(root, selected)
            before = _stored_rows(path)
            assert before[_ALICE][0]["undo"]["prior"]["text"] == "invented-prior-note"
            assert before[_ALICE][0]["anchor"]["event_id"] == "$reply"
            assert before["@tester:localhost"][0]["auto_base"] == 1
            disable_after = now_ms()

            if transition == "shutdown_restart":
                portal.call(running.stop)
                assert _stored_rows(path) == before
                running = PluginLifespans(paths, lambda: current)
                portal.call(running.apply_published)
            else:
                if transition == "disable":
                    current = current.model_copy(update={"plugins": []})
                publish_plugins(prepare_plugins(current, paths))
                if transition == "failed_start":
                    entered, release = _pause_startup(monkeypatch, fails=True)
                    release.set()
                portal.call(running.apply_published)
                if transition == "failed_start":
                    assert entered.is_set()

            if transition in {"shutdown_restart", "reload"}:
                assert _stored_rows(path) == before
                assert loaded.client(_ALICE).get(_STATE).json()["status"]["text"] == "invented-active-note"
            else:
                _assert_disabled_rows(path, before, disable_after)
        finally:
            portal.call(running.stop)


def test_shutdown_erases_due_note_and_undo_before_restart(local_runtime: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only shutdown observes expiry, and the on-disk data is checked without starting again."""
    with load_plugin(_ROOT, local_runtime, config=_CONFIG, settings=_SETTINGS) as loaded:
        monkeypatch.setattr(_loaded("lifecycle.py"), "SWEEP_SECONDS", 3_600)
        running = PluginLifespans(loaded.runtime_paths, lambda: loaded.config)
        loaded._portal.call(running.apply_published)
        try:
            root = running._running["right-now"].lifecycle.context().state_root
            selected = loaded.client(_ALICE).get(_STATE).json()["available"][0]["id"]
            path = _seed_disable_rows(root, selected)
            cutoff = now_ms() + UNDO_MS
            Store(root, _BOB).mutate(
                SetStatus.model_validate(
                    {"action": "set", "revision": 1, "text": "invented-due-note", "expiresAt": cutoff},
                ),
                (),
            )
            before = _stored_rows(path)
            assert before[_BOB][0]["status"]["text"] == "invented-due-note"
            assert before[_ALICE][0]["undo"]["prior"]["text"] == "invented-prior-note"
            monkeypatch.setattr(_loaded("store.py"), "now_ms", lambda: cutoff + 1)
        finally:
            loaded._portal.call(running.stop)

    after = _stored_rows(path)
    assert (after[_BOB][0]["status"], after[_ALICE][0]["undo"]) == (None, None)
    assert after[_ALICE][0]["status"] == before[_ALICE][0]["status"]
    live, _ = before["@tester:localhost"]
    assert after["@tester:localhost"] == ({**live, "anchor": None}, live["status"]["expires_at"])
    stored = path.read_bytes()
    assert b"invented-due-note" not in stored
    assert b"invented-prior-note" not in stored


def _deny_marker_creation(monkeypatch: pytest.MonkeyPatch) -> None:
    opened = os.open

    def deny_marker(path: str | Path, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        if path == ".disable-pending" and flags & os.O_CREAT:
            msg = "synthetic marker creation failure"
            raise PermissionError(msg)
        return opened(path, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", deny_marker)


@pytest.mark.parametrize("fresh_process", [False, True], ids=["latch", "marker"])
def test_failed_disable_is_retried_before_status_can_reappear(
    local_runtime: Path,
    monkeypatch: pytest.MonkeyPatch,
    fresh_process: bool,
) -> None:
    """A real shared storage fault defeats both replacement startup and the disabled lifespan's sweep."""
    process_state: dict[str, Any] = {}
    monkeypatch.setattr("mindroom.plugin_lifecycle.plugin_process_state", lambda _name: process_state)
    with load_plugin(_ROOT, local_runtime, config=_CONFIG, settings=_SETTINGS) as loaded:
        portal, config, paths = loaded._portal, loaded.config, loaded.runtime_paths
        running = PluginLifespans(paths, lambda: config)

        def republish() -> None:
            publish_plugins(prepare_plugins(config, paths))
            portal.call(running.apply_published)

        portal.call(running.apply_published)
        try:
            root = running._running["right-now"].lifecycle.context().state_root
            alice = loaded.client(_ALICE)
            selected = alice.get(_STATE).json()["available"][0]["id"]
            path = _seed_disable_rows(root, selected)
            marker = root / ".disable-pending"
            before = _stored_rows(path)
            disable_after = now_ms()

            path.chmod(0o644)
            if not fresh_process:
                _deny_marker_creation(monkeypatch)
            republish()
            assert alice.get(_STATE).status_code == 503
            assert _stored_rows(path) == before
            marker_info = marker.lstat() if marker.exists() else None

            if fresh_process:
                process_state = {}
                running = PluginLifespans(paths, lambda: config)
            republish()
            assert alice.get(_STATE).status_code == 503
            assert _stored_rows(path) == before

            path.chmod(0o600)
            republish()
            _assert_disabled_rows(path, before, disable_after)
            assert not marker.exists()
            if fresh_process:
                assert marker_info is not None
                assert stat.S_ISREG(marker_info.st_mode)
                assert stat.S_IMODE(marker_info.st_mode) == 0o600
                assert marker_info.st_size == 0
            else:
                assert marker_info is None
            assert alice.get(_STATE).status_code == 200
        finally:
            portal.call(running.stop)


def test_ambiguous_disable_marker_cannot_publish_runtime(local_runtime: Path) -> None:
    """A symlink to an empty owner-only file is neither a valid marker nor a path to clean up."""
    with _active_plugin(local_runtime) as running:
        store = _loaded("routes.py")
        lifecycle = running._portal.call(store.runtime).lifecycle
        root = lifecycle.context().state_root
    target = local_runtime / "unrelated"
    target.touch(mode=0o600)
    marker = root / ".disable-pending"
    marker.symlink_to(target)
    with _active_plugin(local_runtime) as running:
        assert running.client(_ALICE).get(_STATE).status_code == 503
    assert marker.is_symlink()
    assert target.read_bytes() == b""


def test_selector_only_publication_leaves_routes_live(plugin: LoadedPlugin) -> None:
    """A new publication wrapper for the same plugin code does not retire its lifespan."""
    published = config_plugins(plugin.config, plugin.runtime_paths).generation
    publish_plugins(replace(published))
    assert plugin.client(_ALICE).get(_STATE).status_code == 200


def test_direct_only_canonical_owner_and_isolation(plugin: LoadedPlugin) -> None:
    """Do not reveal account state to aliases, nonlocal sessions, bots, or through the Matrix HTTP view."""
    assert plugin.client().get(_STATE).status_code == 401
    for user in ("@bridge:localhost", "@alice:elsewhere.test", "@mindroom_guide:localhost"):
        assert plugin.client(user).get(_STATE).status_code == 403
    alice, bob = plugin.client(_ALICE), plugin.client(_BOB)
    current = alice.get(_STATE).json()
    assert current["automatic"] is False
    assert current["audience"] == []
    assert current["status"] is None
    assert [item["agentName"] for item in current["available"]] == ["Guide"]
    assert "Secret agent" not in alice.get(_STATE).text
    assert alice.post(_CHANGE, json={"action": "set", "revision": 0, "text": "first owner only"}).status_code == 200
    assert bob.get(_STATE).json()["status"] is None
    tester = plugin.client("@tester:localhost").get(_STATE).json()
    assert {item["agentName"] for item in tester["available"]} == {"Guide", "Secret agent"}
    with TestClient(create_client_api_app(cast("FastAPI", alice.app)), headers=dict(alice.headers)) as matrix:
        assert matrix.get(_STATE).status_code == 404
        assert matrix.post(_CHANGE, json={"action": "clear", "revision": 1}).status_code == 404
    plugin.sign_out(_ALICE)
    assert alice.get(_STATE).status_code == 401


def _pause_session_change(patch: pytest.MonkeyPatch, store: ModuleType, phase: str) -> tuple[Event, Event]:
    entered, release = Event(), Event()
    save = store._save

    def trace(statement: str) -> None:
        if (phase == "writer" and statement.startswith("BEGIN")) or (
            phase == "reader" and statement in {"BEGIN EXCLUSIVE", "COMMIT"}
        ):
            entered.set()

    def traced(database: Path, *, isolation_level: None, timeout: float) -> sqlite3.Connection:
        db = sqlite3.connect(database, isolation_level=isolation_level, timeout=timeout)
        db.set_trace_callback(trace)
        return db

    def staged(*args: object) -> None:
        save(*args)
        entered.set()
        assert release.wait(5)

    if phase == "staged":
        patch.setattr(store, "_save", staged)
    else:
        patch.setattr(store, "sqlite3", SimpleNamespace(connect=traced, OperationalError=sqlite3.OperationalError))
    return entered, release


@pytest.mark.parametrize("end", ["signed_out", "expired"])
@pytest.mark.parametrize("phase", ["writer", "reader", "staged"])
def test_session_veto_prevents_queued_or_staged_account_mutation(
    plugin: LoadedPlugin,
    monkeypatch: pytest.MonkeyPatch,
    end: str,
    phase: str,
) -> None:
    """The denied response must not hide a committed mutation from another session for the same owner."""
    clock = 0.0
    sessions = client_session_store(plugin._app)
    monkeypatch.setattr(sessions, "clock", lambda: clock)
    alice = plugin.client(_ALICE)
    before = alice.post(_CHANGE, json={"action": "set", "revision": 0, "text": "unchanged"}).json()
    routes = _loaded("routes.py")
    store = _loaded("store.py")
    lifecycle = plugin._portal.call(routes.runtime).lifecycle
    path = Store(lifecycle.context().state_root, _ALICE).path

    async def perform() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=alice.app),
            base_url="http://testserver",
            headers=alice.headers,
        ) as client:
            return await client.post(_CHANGE, json={"action": "clear", "revision": before["revision"]})

    with closing(sqlite3.connect(path, isolation_level=None)) as locker:
        if phase == "writer":
            locker.execute("BEGIN IMMEDIATE")
        elif phase == "reader":
            locker.execute("BEGIN")
            assert locker.execute("SELECT count(*) FROM state").fetchone() == (1,)
        with monkeypatch.context() as patch:
            entered, release = _pause_session_change(patch, store, phase)
            request = plugin._portal.start_task_soon(perform)
            try:
                assert entered.wait(5)
                assert not request.done()
                if end == "signed_out":
                    plugin.sign_out(_ALICE)
                else:
                    clock = CLIENT_SESSION_TTL_SECONDS
            finally:
                release.set()
                locker.rollback()
            response = request.result(5)
    assert response.status_code == 401
    assert response.json() == {"detail": "Sign in to use Right now."}
    observer = plugin.client(_ALICE).get(_STATE).json()
    assert observer["revision"] == before["revision"]
    assert observer["status"] == before["status"]


def test_invalid_and_conflict_wires_are_private(plugin: LoadedPlugin, capsys: pytest.CaptureFixture[str]) -> None:
    """Reject unknown fields, invalid note input and foreign catalog IDs without reflecting them."""
    alice, bob = plugin.client(_ALICE), plugin.client(_BOB)
    sentinel = "invented-invalid-payload-sentinel"
    secret_id = next(item["id"] for item in bob.get(_STATE).json()["available"] if item["agentName"] == "Secret agent")
    for payload in (
        {"action": "set", "revision": 0, "text": {"unexpected": sentinel}},
        {"action": "set", "revision": 0, "text": sentinel, "owner": _BOB},
        {"action": "clear", "revision": 0, "text": sentinel},
        {"action": "set", "revision": 0, "text": "   "},
        {"action": "configure", "revision": 0, "automatic": True, "audience": [secret_id]},
        {"action": "configure", "revision": 0, "automatic": True, "audience": [], "endpoint": sentinel},
        {"action": "configure", "revision": 0, "automatic": False, "audience": [], "timeZone": sentinel},
    ):
        response = alice.post(_CHANGE, json=payload)
        assert response.status_code == 422
        assert sentinel not in response.text
        assert secret_id not in response.text
        assert response.headers["cache-control"] == "no-store"
    response = alice.post(_CHANGE, content=f'{{"text":"{sentinel}"', headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert sentinel not in response.text
    response = alice.post(
        _CHANGE,
        content=r'{"action":"set","revision":0,"text":"\ud800"}',
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422
    saved = alice.post(_CHANGE, json={"action": "set", "revision": 0, "text": "  exactly this  "}).json()
    assert saved["status"]["text"] == "  exactly this  "
    assert saved["canUndo"] is False
    conflict = alice.post(_CHANGE, json={"action": "clear", "revision": 0})
    assert conflict.status_code == 409
    assert conflict.json()["status"] == saved["status"]
    assert conflict.json()["revision"] == saved["revision"]
    assert conflict.json()["canUndo"] is False
    assert conflict.headers["cache-control"] == "no-store"
    logs = capsys.readouterr()
    assert sentinel not in logs.out + logs.err


def test_endpoint_change_requires_new_consent_and_revalidation(local_runtime: Path) -> None:
    """Exact endpoint identity, including its port, is part of consent but is not returned as a URL."""

    def config(port: int) -> dict[str, Any]:
        return {
            **_CONFIG,
            "models": {
                "default": {
                    "provider": "openai",
                    "id": "unused",
                    "extra_kwargs": {"base_url": f"http://127.0.0.1:{port}/v1"},
                },
            },
        }

    with _active_plugin(local_runtime, config(8100)) as first:
        alice = first.client(_ALICE)
        read = alice.get(_STATE)
        tag = read.headers["etag"]
        old = read.json()["available"][0]
        assert old["endpointHost"] == "127.0.0.1:8100"
        assert "http://127" not in read.text
        assert alice.get(_STATE, headers={"If-None-Match": tag}).status_code == 304
        assert first.client().get(_STATE, headers={"If-None-Match": tag}).status_code == 401
        assert first.client(_BOB).get(_STATE, headers={"If-None-Match": tag}).status_code == 200
        saved = alice.post(
            _CHANGE,
            json={
                "action": "configure",
                "revision": 0,
                "automatic": True,
                "audience": [old["id"]],
                "timeZone": "America/Los_Angeles",
            },
        )
        assert saved.status_code == 200
        assert saved.json()["audience"] == [old["id"]]
    with _active_plugin(local_runtime, config(8200)) as second:
        response = second.client(_ALICE).get(_STATE, headers={"If-None-Match": tag})
        assert response.status_code == 200
        current = response.json()
        assert current["automatic"] is False
        assert current["audience"] == []
        assert current["timeZone"] == "America/Los_Angeles"
        assert current["available"][0]["recipientId"] == old["recipientId"]
        assert current["available"][0]["id"] != old["id"]


def test_current_private_owner_required_even_for_admin(plugin: LoadedPlugin) -> None:
    """Core user access alone cannot reveal a generated agent belonging to another owner."""
    plugin.config.record_generated_agents(
        {"guide": GeneratedAgentInfo(created=False, allowed_tools=(), owners=(_ALICE,))},
        added_agents_section=False,
    )
    assert [item["agentName"] for item in plugin.client(_ALICE).get(_STATE).json()["available"]] == ["Guide"]
    for user in (_BOB, "@tester:localhost"):
        assert [item["agentName"] for item in plugin.client(user).get(_STATE).json()["available"]] == ["Secret agent"]


@pytest.mark.parametrize(
    "model",
    [
        {"provider": "openrouter", "id": "openai/some-model"},
        {"provider": "openai", "id": "generic", "extra_kwargs": {"base_url": "https://models.example.test/v1"}},
        {"provider": "openai", "id": "generic", "extra_kwargs": {"base_url": "http://127.0.0.1:8100/unverified"}},
    ],
)
def test_unaudited_route_never_appears(local_runtime: Path, model: dict[str, Any]) -> None:
    """Core model configuration can be valid without being safe to offer for Right now consent."""
    with _active_plugin(local_runtime, {**_CONFIG, "models": {"default": model}}) as active:
        response = active.client(_ALICE).get(_STATE)
        assert response.status_code == 200
        assert response.json()["available"] == []


def test_ai_tag_policy_limits_catalog(local_runtime: Path) -> None:
    """An account grant is not a model grant when agent and instance policy do not intersect."""
    config = {
        **_CONFIG,
        "agents": {**_AGENTS, "guide": {**_AGENTS["guide"], "allow_ai_tags": ["remote"]}},
        "ai_policy": {"default": "any", "purposes": {"chat": ["private"]}},
        "models": {"default": {"provider": "openai", "id": "unused", "tags": ["private", "remote"]}},
    }
    with _active_plugin(local_runtime, config) as active:
        assert active.client(_ALICE).get(_STATE).json()["available"] == []
        assert [item["agentName"] for item in active.client(_BOB).get(_STATE).json()["available"]] == ["Secret agent"]


@pytest.mark.asyncio
@pytest.mark.parametrize("change_kind", ["model", "settings", "unrelated", "disabled"])
async def test_host_reconciles_offline_owner_before_route_reappears(local_runtime: Path, change_kind: str) -> None:
    """Exercise real host config publication for A → B → A without any owner HTTP calls after A."""
    with _active_plugin(local_runtime) as loaded:
        client = loaded.client(_ALICE)
        selected = client.get(_STATE).json()["available"][0]["id"]
        saved = client.post(
            _CHANGE,
            json={"action": "configure", "revision": 0, "audience": [selected], "automatic": True},
        )
        assert saved.status_code == 200
        first, paths = loaded.config, loaded.runtime_paths

    other = first.model_copy(deep=True)
    if change_kind == "model":
        other.models["default"].extra_kwargs = {"base_url": "http://127.0.0.1:8261/v1"}
    elif change_kind == "settings":
        other.plugins[0].settings = {"eligible": []}
    elif change_kind == "disabled":
        other.plugins = []
    else:
        other.agents["omitted"].display_name = "still not listed"

    runtime = _MultiAgentOrchestrator(paths, config=first)
    runtime.running = True

    async def publish(previous: Config, upcoming: Config) -> None:
        plan = ConfigUpdatePlan(new_config=upcoming, plugin_changes=plugin_change_paths(previous, upcoming))
        with (
            patch.object(runtime, "_sync_mcp_manager", new=AsyncMock(return_value=set())),
            patch.object(runtime, "_sync_runtime_support_services", new=AsyncMock()),
        ):
            await runtime._apply_config_update_plan(previous, plan)

    try:
        await runtime.reload_plugins_now(source="right-now-test")
        await publish(first, other)
        await publish(other, first)
        # Inspect only after the round-trip, when A itself no longer gives the store a reason to prune.
        root = runtime._plugin_lifespans._running["right-now"].lifecycle.context().state_root
        current = Store(root, _ALICE).snapshot({selected})
    finally:
        await runtime.stop()
    if change_kind == "unrelated":
        assert current.revision == 1
        assert current.preferences.audience == (selected,)
        assert current.preferences.automatic
    else:
        assert current.revision == 2
        assert current.preferences.audience == ()
        assert not current.preferences.automatic


def test_same_host_different_openai_operation_does_not_keep_consent(local_runtime: Path) -> None:
    """Switching from Chat Completions to Responses needs a fresh opt-in even at the same host and model."""
    model = {"provider": "openai", "id": "gpt-5.4", "api": "chat_completions"}
    with _active_plugin(local_runtime, {**_CONFIG, "models": {"default": model}}) as first:
        client = first.client(_ALICE)
        old = client.get(_STATE).json()["available"][0]
        saved = client.post(
            _CHANGE,
            json={"revision": 0, "action": "configure", "automatic": True, "audience": [old["id"]]},
        )
        assert saved.status_code == 200
    model["api"] = "responses"
    with _active_plugin(local_runtime, {**_CONFIG, "models": {"default": model}}) as second:
        view = second.client(_ALICE).get(_STATE).json()
        [current] = view["available"]
        assert current["endpointHost"] == old["endpointHost"]
        assert current["id"] != old["id"]
        assert view["audience"] == []
        assert not view["automatic"]
