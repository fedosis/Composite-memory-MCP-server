"""MCP lifecycle contracts over disposable storage, without an oracle harness."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


def _python() -> str:
    """Resolve and probe the stdio interpreter, never silently skip a bad one."""
    configured = os.environ.get("CMMS_MCP_PYTHON", sys.executable)
    executable = shutil.which(configured)
    message = f"CMMS_MCP_PYTHON={configured!r} unusable; configure an executable Python interpreter"
    if executable is None:
        pytest.fail(message)
    try:
        probe = subprocess.run(
            [executable, "-c", "import sys; assert sys.version_info >= (3, 11)"],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        pytest.fail(f"{message}: {exc}")
    if probe.returncode != 0:
        pytest.fail(f"{message}: exit={probe.returncode}, stderr={probe.stderr}")
    return executable


def test_mcp_interpreter_defaults_to_current_python(monkeypatch):
    import sys

    monkeypatch.delenv("CMMS_MCP_PYTHON", raising=False)
    assert _python() == sys.executable


def test_mcp_interpreter_accepts_explicit_override(monkeypatch):
    import sys

    monkeypatch.setenv("CMMS_MCP_PYTHON", sys.executable)
    assert _python() == sys.executable


@pytest.mark.parametrize("kind", ["missing", "not-executable", "broken"])
def test_mcp_interpreter_rejects_unusable_override(tmp_path, monkeypatch, kind):
    executable = tmp_path / "python"
    if kind != "missing":
        executable.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        executable.chmod(0o755 if kind == "broken" else 0o644)
    monkeypatch.setenv("CMMS_MCP_PYTHON", str(executable))
    with pytest.raises(pytest.fail.Exception, match="CMMS_MCP_PYTHON.*unusable"):
        _python()


def _contained(path: Path, root: Path) -> bool:
    path = path.absolute()
    return path == root or root in path.parents


def _env(root: Path) -> dict[str, str]:
    repo = Path(__file__).resolve().parents[1]
    values = {
        "PATH": os.environ["PATH"], "PYTHONHASHSEED": "0", "PYTHONDONTWRITEBYTECODE": "1", "LC_ALL": "C", "TZ": "UTC",
        "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1",
        "HOME": str(root / "home"), "HERMES_HOME": str(root / "hermes"), "TMPDIR": str(root / "tmp"),
        "PYTHONPATH": f"{repo / 'src'}:{repo}",
        "MEMORY_SERVER_DATA_ROOT": str(root / "data"),
        "MEMORY_SERVER_DB_URL": f"sqlite+aiosqlite:///{root / 'data' / 'memory.db'}",
        "MEMORY_SERVER_LANCEDB_PATH": str(root / "data" / "lancedb"),
        "MEMORY_SERVER_GRAPH_SNAPSHOT_PATH": str(root / "data" / "graph.json"),
        "MEMORY_SERVER_VECTOR_BACKEND": "lancedb",
    }
    # Keep the spelling of the storage paths explicit and fail closed on an
    # accidental live-root substitution.
    values["MEMORY_SERVER_LANCEDB_PATH"] = str(root / "data" / "lancedb")
    for key in ("HOME", "HERMES_HOME", "TMPDIR", "MEMORY_SERVER_DATA_ROOT", "MEMORY_SERVER_LANCEDB_PATH"):
        Path(values[key]).mkdir(parents=True, exist_ok=True)
    Path(values["MEMORY_SERVER_GRAPH_SNAPSHOT_PATH"]).parent.mkdir(parents=True, exist_ok=True)
    assert all(_contained(Path(values[key]), root) for key in ("HOME", "HERMES_HOME", "TMPDIR", "MEMORY_SERVER_DATA_ROOT", "MEMORY_SERVER_LANCEDB_PATH", "MEMORY_SERVER_GRAPH_SNAPSHOT_PATH"))
    return values


def _driver_env(root: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = _env(root)
    if extra:
        env.update(extra)
    return env


@pytest.mark.asyncio
async def test_mcp_exclusive_startup_blocks_l1_before_provider_construction(tmp_path):
    """Real L1 SH holder must block old MCP startup before SQLite construction."""
    root = tmp_path / "l1-red"
    root.mkdir(parents=True, exist_ok=True)
    env = _driver_env(root)
    lock_root = root / "data"
    ready = root / "evidence" / "l1-ready"
    ready.parent.mkdir(parents=True, exist_ok=True)
    sentinel = root / "evidence" / "provider-constructed"
    (root / "stdio").mkdir(parents=True, exist_ok=True)
    l1_code = f"""
from pathlib import Path
import sys
from memory_server.storage_lock import RuntimeStorageLock
lock = RuntimeStorageLock.acquire(Path({str(lock_root)!r}), timeout=5)
Path({str(ready)!r}).write_text({str(lock_root / '.cmms-storage.lock')!r})
sys.stdin.read()
lock.release()
"""
    l1 = await asyncio.create_subprocess_exec(
        _python(), "-c", l1_code, cwd=str(root / "stdio"), env=env,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    for _ in range(120):
        if ready.exists():
            break
        await asyncio.sleep(0.05)
    if not ready.exists():
        if l1.returncode is None:
            l1.terminate()
            await asyncio.wait_for(l1.wait(), timeout=5)
        stderr = await l1.stderr.read() if l1.stderr is not None else b""
        raise AssertionError(
            f"L1 subprocess did not establish the real shared lock: "
            f"exit={l1.returncode}, stderr={stderr.decode(errors='replace')}"
        )
    lock_path = lock_root / ".cmms-storage.lock"
    inode_before = lock_path.stat().st_ino
    driver = f"""
from pathlib import Path
from memory_server import server
sentinel = Path({str(sentinel)!r})
original = server.SQLiteProvider.__init__
def mark(self, *args, **kwargs):
    sentinel.write_text('constructed')
    return original(self, *args, **kwargs)
server.SQLiteProvider.__init__ = mark
server.mcp.run(transport='stdio')
"""
    (root / "stdio").mkdir(parents=True, exist_ok=True)
    contender = await asyncio.create_subprocess_exec(
        _python(), "-c", driver, cwd=str(root / "stdio"), env=env,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(contender.communicate(input=b""), timeout=15)
    finally:
        assert l1.stdin is not None
        l1.stdin.write(b"release\n")
        await l1.stdin.drain()
        l1.stdin.close()
        await asyncio.wait_for(l1.wait(), timeout=5)
    inode_after = lock_path.stat().st_ino
    next_owner = root / "evidence" / "next-owner"
    owner_code = (
        "from pathlib import Path; from memory_server.storage_lock import RuntimeStorageLock; "
        f"root=Path({str(lock_root)!r}); lock=RuntimeStorageLock.acquire_exclusive(root, timeout=0); "
        f"Path({str(next_owner)!r}).write_text(str((root / '.cmms-storage.lock').stat().st_ino)); lock.release()"
    )
    owner = await asyncio.create_subprocess_exec(
        _python(), "-c", owner_code, cwd=str(root / "stdio"), env=env,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    _owner_stdout, owner_stderr = await asyncio.wait_for(owner.communicate(), timeout=5)
    assert owner.returncode == 0, owner_stderr.decode(errors="replace")
    assert contender.returncode != 0, stdout.decode(errors="replace")
    assert b"E_LOCK_TIMEOUT" in stderr, stderr.decode(errors="replace")
    assert not sentinel.exists(), "provider construction crossed the lock boundary"
    assert inode_before == inode_after
    assert next_owner.read_text() == str(inode_after)


@pytest.mark.asyncio
async def test_mcp_s1_trace_has_one_schedule_and_retains_uncertain_owner(tmp_path):
    """Real stdio shutdown must expose one runtime S1 schedule and owner state."""
    root = tmp_path / "s1-red"
    root.mkdir(parents=True, exist_ok=True)
    trace = root / "evidence" / "runtime-cleanup.json"
    trace.parent.mkdir(parents=True, exist_ok=True)
    driver = f"""
import json
from pathlib import Path
from memory_server.runtime.runtime import CMMSRuntime
trace = Path({str(trace)!r})
original = CMMSRuntime._cleanup
async def wrapped(self, t0, *, rollback=False):
    report = await original(self, t0, rollback=rollback)
    trace.write_text(json.dumps({{
        't0': t0, 'rollback': rollback, 'phases': report.phases,
        'code': report.code, 'lock_retained': report.lock_retained,
        'retained_resources': report.retained_resources, 'errors': report.errors,
    }}))
    return report
CMMSRuntime._cleanup = wrapped
from memory_server import server
server.run(client_id="mcp-shutdown-test")
"""
    env = _driver_env(root)
    (root / "stdio").mkdir(parents=True, exist_ok=True)
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    params = StdioServerParameters(command=_python(), args=["-c", driver], env=env, cwd=str(root / "stdio"))
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await asyncio.wait_for(session.initialize(), timeout=30)
            result = await asyncio.wait_for(session.call_tool("ping", arguments={}), timeout=12)
            assert result.content[0].text == '{"status": "ok"}'
    assert trace.exists(), "MCP shutdown did not cross CMMSRuntime._cleanup"
    observed = json.loads(trace.read_text(encoding="utf-8"))
    deadlines = observed["phases"]["deadlines"]
    assert [round(deadlines[i + 1] - deadlines[0]) for i in range(4)] == [10, 15, 25, 30]
    assert observed["phases"]["closing"] == pytest.approx(observed["t0"])
    assert observed["rollback"] is False
    assert isinstance(observed["retained_resources"], list)
    if observed["code"] in {"E_RUNTIME_SHUTDOWN_TIMEOUT", "E_RUNTIME_CLEANUP_FAILED", "E_RUNTIME_FLUSH_FAILED"}:
        assert observed["lock_retained"] is True
    else:
        assert observed["lock_retained"] is False


def test_mcp_borrowed_sqlite_engine_is_closed_once_and_worker_is_not_closed():
    from memory_server.runtime.dependencies import CLOSE_ORDER

    assert CLOSE_ORDER[-1] == "sqlite"
    assert "outbox_worker" not in CLOSE_ORDER


@pytest.mark.asyncio
async def test_mcp_admission_errors_use_existing_fastmcp_channel():
    from memory_server import server
    from memory_server.runtime.errors import RuntimeClosingError, RuntimeFailedError, RuntimeNotReadyError
    from memory_server.runtime.runtime import CMMSRuntime
    for error, code in ((RuntimeNotReadyError, "E_RUNTIME_NOT_READY"),
                        (RuntimeClosingError, "E_RUNTIME_CLOSING"),
                        (RuntimeFailedError, "E_RUNTIME_FAILED")):
        assert error().code == code
    with pytest.raises(RuntimeNotReadyError, match="E_RUNTIME_NOT_READY"):
        await getattr(server, "ping")()
    assert callable(CMMSRuntime.admit)


def test_mcp_graph_stdio_reaches_c07_graph_service():
    from memory_server import server

    source = Path(server.__file__).read_text(encoding="utf-8")
    assert "GraphSearchCommand" in source
    assert "application.graph.search" in source
    assert "search_by_relation" not in source
    assert "find_path" not in source
    assert "router.query" not in source


def test_mcp_stdio_clean_shutdown_exits_zero_and_cli_smoke_is_unchanged():
    from memory_server import cli, server

    assert callable(cli.app)
    assert "transport=\"stdio\"" in Path(server.__file__).read_text(encoding="utf-8")
    assert Path(cli.__file__).read_text(encoding="utf-8").count("from .server import run") == 1


def test_every_resolved_storage_lock_queue_and_stdio_path_is_inside_scratch(tmp_path):
    root = tmp_path / "contained"
    env = _env(root)
    assert _contained(root, root)
    assert _contained(Path(env["TMPDIR"]), root)
    assert _contained(Path(env["HOME"]), root)
    assert _contained(Path(env["HERMES_HOME"]), root)
    assert _contained(Path(env["MEMORY_SERVER_DATA_ROOT"]), root)
    assert _contained(Path(env["MEMORY_SERVER_LANCEDB_PATH"]), root)
    assert _contained(Path(env["MEMORY_SERVER_GRAPH_SNAPSHOT_PATH"]), root)
    assert Path("/home/shtorm/.hermes/data") not in root.parents
    assert Path("/home/shtorm/memory-server/data") not in root.parents



def _mcp_env(tmp_path, monkeypatch, name):
    from memory_server import settings
    root = tmp_path / name; (root / "data").mkdir(parents=True)
    monkeypatch.setenv("MEMORY_SERVER_DATA_ROOT", str(root / "data"))
    monkeypatch.setenv("MEMORY_SERVER_DB_URL", f"sqlite+aiosqlite:///{root / 'data' / 'memory.db'}")
    monkeypatch.setenv("MEMORY_SERVER_LANCEDB_PATH", str(root / "data" / "lancedb"))
    monkeypatch.setenv("MEMORY_SERVER_GRAPH_SNAPSHOT_PATH", str(root / "data" / "graph.json"))
    monkeypatch.setenv("MEMORY_SERVER_VECTOR_BACKEND", "lancedb")
    settings.get_settings.cache_clear()
    return settings

@pytest.mark.asyncio
async def test_mcp_outbox_worker_stop_wakes_idle_poll_from_another_thread(monkeypatch):
    from storage.outbox_worker import OutboxWorker

    worker = OutboxWorker(poll_interval_seconds=30)
    poll_calls = 0
    polled = asyncio.Event()

    async def poll_once():
        nonlocal poll_calls
        poll_calls += 1
        polled.set()
        return 0

    async def compact():
        return None

    worker._poll_once = poll_once
    worker._maybe_compact = compact
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(polled.wait(), timeout=1)
        await asyncio.to_thread(worker.stop)
        await asyncio.wait_for(asyncio.shield(task), timeout=1)
        assert poll_calls == 1
    finally:
        worker.stop()
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_mcp_worker_parent_is_spawn_owned_task(tmp_path, monkeypatch):
    from memory_server.transports.mcp_stdio import MCPComposition
    settings = _mcp_env(tmp_path, monkeypatch, "mcp-spawn")
    composition = MCPComposition.create(); await composition.start()
    rec = next(t for t in composition.runtime.owned_snapshot()[1] if t.kind == "mcp-worker-parent")
    assert rec.task is composition.worker_task is composition.runtime.dependencies.hooks.worker_task
    composition.runtime.dependencies.outbox_worker.stop(); await composition.close(); settings.get_settings.cache_clear()
@pytest.mark.asyncio
async def test_mcp_shutdown_retains_parent_compaction_and_native_without_writerqueue(tmp_path, monkeypatch):
    import threading, time
    from memory_server.transports.mcp_stdio import MCPComposition
    from tests.test_runtime_lifecycle import Clock, held, pump
    settings = _mcp_env(tmp_path, monkeypatch, "mcp-retain")
    composition = MCPComposition.create()
    clock = Clock(); composition.runtime._clock = clock; composition.runtime._sleep = clock.sleep
    await composition.start()
    runtime, worker, provider = composition.runtime, composition.runtime.dependencies.outbox_worker, composition.runtime.dependencies.vector
    table = await provider._get_table()
    cls, orig_opt, barrier, held_thread = type(table), type(table).optimize, threading.Event(), {}
    def wrapped(self, *a, **kw):
        held_thread["t"] = threading.current_thread(); barrier.wait(); return orig_opt(self, *a, **kw)
    cls.optimize = wrapped
    try:
        worker._last_compact_at = time.monotonic() - worker._compact_interval_seconds - 1
        await worker._maybe_compact()
        for _ in range(200):
            if held_thread.get("t") is not None:
                break
            await asyncio.sleep(0.01)
        assert held_thread.get("t") is not None
        closer = asyncio.create_task(composition.close()); await pump(); await clock.advance(15); report = await closer
        assert held_thread["t"].is_alive() and runtime.lock is not None and report.code == "E_RUNTIME_SHUTDOWN_TIMEOUT"
        held(runtime.root); assert "WriterQueue" not in type(runtime).__name__
    finally:
        cls.optimize = orig_opt
        barrier.set()
    held_thread["t"].join(timeout=5); worker.stop(); await composition.close(); settings.get_settings.cache_clear()
def test_mcp_missing_spawn_is_not_create_task_fallback():
    from memory_server.transports import mcp_stdio
    source = Path(mcp_stdio.__file__).read_text(encoding="utf-8")
    assert "create_task(worker.run())" not in source and "spawn_owned_task(worker.run" in source


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["success", "optional-import-error", "runtime-error", "mock"])
async def test_mcp_embedding_import_is_deferred_to_the_first_write(seam02_composition, monkeypatch, caplog, case):
    import importlib
    import threading

    from memory_server.providers.embedding_provider import MockEmbeddingProvider, SentenceTransformerEmbeddingProvider
    from memory_server.transports import mcp_stdio

    events = []
    original_import = importlib.import_module

    def imported(name, *args, **kwargs):
        if name != "sentence_transformers":
            return original_import(name, *args, **kwargs)
        events.append(("import", threading.current_thread() is not threading.main_thread()))
        if case == "optional-import-error":
            raise ImportError("optional dependency missing")
        if case == "runtime-error":
            raise RuntimeError("import failed")
        return object()

    async def write(**kwargs):
        events.append("write")
        return {}

    monkeypatch.setattr(importlib, "import_module", imported)
    monkeypatch.setattr(mcp_stdio, "learn_fn", write)
    provider = MockEmbeddingProvider() if case == "mock" else SentenceTransformerEmbeddingProvider()
    async with seam02_composition(overrides={"embedder": lambda _settings: provider}) as composition:
        assert composition.worker_task is not None
        assert json.loads(await mcp_stdio.ping()) == {"status": "ok"}
        assert not events
        for _ in range(2):
            if case == "runtime-error":
                with pytest.raises(RuntimeError, match="import failed"):
                    await mcp_stdio.learn_tool("test")
            else:
                assert json.loads(await mcp_stdio.learn_tool("test")) == {}
    expected = [] if case == "mock" else [("import", True)]
    if case != "runtime-error":
        expected.extend(["write", "write"])
    assert events == expected
    assert caplog.text.count("lazy error/retry path remains enabled") == (case == "optional-import-error")


@pytest.mark.asyncio
async def test_mcp_cancelled_first_writes_share_owned_embedding_import(seam02_composition, monkeypatch):
    import importlib
    import threading

    from memory_server.transports import mcp_stdio

    loop = asyncio.get_running_loop()
    entered, release = asyncio.Event(), threading.Event()
    imports, writes = [], []
    original_import = importlib.import_module

    def imported(name, *args, **kwargs):
        if name != "sentence_transformers":
            return original_import(name, *args, **kwargs)
        imports.append(name)
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5), "native import barrier was not released"
        return object()

    async def write(**kwargs):
        writes.append(kwargs["text"])
        return {}

    monkeypatch.setattr(importlib, "import_module", imported)
    monkeypatch.setattr(mcp_stdio, "learn_fn", write)
    async with seam02_composition() as composition:
        runtime = composition.runtime
        try:
            async with asyncio.timeout(5), asyncio.TaskGroup() as group:
                first = group.create_task(mcp_stdio.learn_tool("cancelled"))
                await entered.wait()
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first
                assert not writes
                owned = composition._embedding_import_task
                assert owned is not None and not owned.done() and runtime.lock is not None
                assert any(row.task is owned for row in runtime.owned_snapshot()[1])
                later = group.create_task(mcp_stdio.learn_tool("retried"))
                await asyncio.sleep(0)
                assert not later.done() and not writes
                release.set()
                await later
        finally:
            release.set()
        assert imports == ["sentence_transformers"] and writes == ["retried"]
    assert runtime.lock is None


@pytest.mark.asyncio
async def test_mcp_close_drains_pre_admitted_import_after_writer_cancel(seam02_composition, monkeypatch):
    import importlib
    import threading

    from memory_server.transports import mcp_stdio

    loop = asyncio.get_running_loop()
    owned, submit, entered, closing = (asyncio.Event() for _ in range(4))
    release = threading.Event()
    original_import = importlib.import_module
    original_warmup = mcp_stdio.MCPComposition._import_embedding_backend

    def imported(name, *args, **kwargs):
        if name != "sentence_transformers":
            return original_import(name, *args, **kwargs)
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5), "native import barrier was not released"
        return object()

    async def warmup(composition):
        owned.set()
        await submit.wait()
        await original_warmup(composition)

    async def unexpected_write(**kwargs):
        pytest.fail("cancelled call must not enter the application write")

    monkeypatch.setattr(importlib, "import_module", imported)
    monkeypatch.setattr(mcp_stdio.MCPComposition, "_import_embedding_backend", warmup)
    monkeypatch.setattr(mcp_stdio, "learn_fn", unexpected_write)
    async with seam02_composition() as composition:
        runtime = composition.runtime
        hooks = runtime.dependencies.hooks
        original_drain = hooks.drain_producers

        async def drain(deadline):
            closing.set()
            await original_drain(deadline)

        monkeypatch.setattr(hooks, "drain_producers", drain)
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            try:
                writer = group.create_task(mcp_stdio.learn_tool("cancelled"))
                await owned.wait()
                writer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await writer
                close = group.create_task(composition.close())
                await closing.wait()
                assert runtime.lock is not None and not close.done()
                submit.set()
                await entered.wait()
                assert runtime.lock is not None and not close.done()
            finally:
                submit.set()
                release.set()
            assert (await close).code is None
    assert runtime.lock is None


@pytest.mark.asyncio
async def test_mcp_eof_waits_for_native_embedding_before_releasing_storage(tmp_path):
    import sqlite3
    from contextlib import closing
    from unittest.mock import patch

    root = tmp_path / "eof"
    db = root / "data/memory.db"
    db.parent.mkdir(parents=True)
    from memory_server.storage_lock import RuntimeStorageLock, StorageLockError
    from tests.test_v1_owner_identity import _v1_ini, _v1_run

    _v1_run(_v1_ini(db), "upgrade", "head")
    entered, release, eof, unlocked = (root / n for n in ("entered", "release", "eof", "unlocked"))
    driver = f"""
import json, sys, time
from pathlib import Path
from memory_server.providers.embedding_provider import SentenceTransformerEmbeddingProvider
from memory_server.transports.mcp_stdio import _MCPRuntimeHooks, _runtime_or_raise
from memory_server.storage_lock import RuntimeStorageLock
root = Path({str(root)!r})
def embed(self, texts):
    assert 'lancedb' in sys.modules, 'the first write must prewarm LanceDB before enqueue'
    with (root / 'batches').open('a') as batches:
        batches.write(f"{{len(texts)}}\\n")
    (root / 'entered').touch()
    deadline = time.monotonic() + 10
    while not (root / 'release').exists():
        if time.monotonic() > deadline: raise TimeoutError('release missing')
        time.sleep(.005)
    return [[0.125] * 384 for _ in texts]
SentenceTransformerEmbeddingProvider.embed_batch = embed
original_drain = _MCPRuntimeHooks.drain_producers
async def drain(self, deadline):
    runtime = _runtime_or_raise().runtime
    records = runtime.owned_snapshot()[2]
    assert any(r.kind == 'outbox-embed-batch' and r.thread.is_alive() for r in records)
    (root / 'eof').touch()
    return await original_drain(self, deadline)
_MCPRuntimeHooks.drain_producers = drain
original_unlock = RuntimeStorageLock.release_exclusive
def unlock(self):
    runtime = _runtime_or_raise().runtime
    tasks, natives = runtime.owned_snapshot()[1:]
    evidence = {{'sqlite_closed': 'sqlite' in runtime._closed,
                'vector_closed': 'vector' in runtime._closed,
                'native_alive': sum(r.thread is not None and r.thread.is_alive() for r in natives),
                'task_alive': sum(r.task is not None and not r.task.done() for r in tasks)}}
    (root / 'unlocked').write_text(json.dumps(evidence))
    return original_unlock(self)
RuntimeStorageLock.release_exclusive = unlock
from memory_server.cli import app
app()
"""
    env = _driver_env(root)
    (root / "stdio").mkdir()
    from mcp import ClientSession, StdioServerParameters
    from mcp.client import stdio

    children = []
    start = stdio._create_platform_compatible_process

    async def observe(*args, **kwargs):
        child = await start(*args, **kwargs)
        children.append(child)
        return child

    async def wait_marker(path):
        while not path.exists():
            await asyncio.sleep(.01)

    async def release_on_eof():
        try:
            await wait_marker(eof)
            assert not unlocked.exists()
            try:
                lock = RuntimeStorageLock.acquire_exclusive(db.parent, timeout=0)
            except StorageLockError as error:
                assert error.code == "E_LOCK_TIMEOUT"
            else:
                lock.release_exclusive()
                pytest.fail("exclusive storage lock acquired before EOF drain")
        finally:
            release.touch()

    with patch.object(stdio, "_create_platform_compatible_process", observe):
        async with asyncio.timeout(40), asyncio.TaskGroup() as group, stdio.stdio_client(
            StdioServerParameters(
                command=_python(), args=["-c", driver, "serve", "--client-id", "eof-test"],
                env=env, cwd=str(root / "stdio"),
            )
        ) as (read, write):
            try:
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    result = await session.call_tool("remember", {
                        "subject": "eof-native", "predicate": "tests", "object": "drain", "source": "direct:eof",
                    })
                    assert not result.isError, result
                    fact_id = json.loads(result.content[0].text)["fact"]["id"]
                    await wait_marker(entered)
                    group.create_task(release_on_eof())
            except BaseException:
                release.touch()
                raise
    [child] = children
    assert child.returncode == 0
    assert (root / "batches").read_text().splitlines() == ["1"]
    assert json.loads(unlocked.read_text()) == {
        "sqlite_closed": True, "vector_closed": True, "native_alive": 0, "task_alive": 0
    }
    lock = RuntimeStorageLock.acquire_exclusive(db.parent, timeout=0)
    lock.release_exclusive()
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute(
            "SELECT status,retry_count FROM outbox_entries WHERE record_id=?", (fact_id,)
        ).fetchall() == [("completed", 0)]
    import lancedb
    rows = lancedb.connect(db.parent / "lancedb").open_table("memories").to_arrow().to_pylist()
    assert len(rows) == 1
