"""Isolated real-process native owner and standalone plugin contract (T7)."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import pytest

from memory_server.native.backend import NativeBackendAdapter
from memory_server.native.config import load_service_config
from memory_server.native.protocol import HEADER, MAX_FRAME_BYTES
from tests._native_helpers import (
    CutAfterWriteProxy,
    _read_frame,
    hello,
    make_plugin_home,
    send_op,
    start_service_subprocess,
    wait_ready,
)

PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugin-dist"
# The standalone artifact implements Hermes' MemoryProvider interface.
for plugin_path in (str(PLUGIN_DIR), os.environ.get("CMMS_TEST_HERMES_ROOT", "/home/shtorm/.hermes/hermes-agent")):
    if plugin_path not in sys.path:
        sys.path.insert(0, plugin_path)
from memory_server_proxy.provider import MemoryServerProxyProvider  # noqa: E402

_STOP_BUDGET_S = 30.0  # service unit uses TimeoutStopSec=45; keep below that


def _stop(proc: subprocess.Popen) -> int:
    if proc.poll() is None:
        proc.terminate()
    try:
        return proc.wait(timeout=_STOP_BUDGET_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
        raise AssertionError(f"native service did not stop within {_STOP_BUDGET_S} seconds")


@pytest.fixture(autouse=True)
def e2e_deadline():
    """Hard per-case deadline, including fixture teardown and blocking plugin calls."""

    def expired(_signum, _frame):
        raise TimeoutError("native E2E exceeded 60 seconds")

    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, 59)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@pytest.fixture
def sandbox(tmp_path):
    socket_dir = Path(tempfile.mkdtemp(prefix="cmms-e2e-", dir="/tmp"))
    processes: list[subprocess.Popen] = []
    root = tmp_path / "store"
    context = tmp_path / "context"
    context.mkdir()
    home = tmp_path / "hermes"
    home.mkdir()
    sock = socket_dir / "native.sock"
    store_id = str(uuid.uuid4())
    other_home = make_plugin_home(tmp_path / "client-b", sock, store_id)
    document = {
        "version": 1,
        "store_id": store_id,
        "data_root": str(root),
        "storage_context_home": str(context),
        "socket_path": str(sock),
        "allow_homes": [str(home), str(other_home)],
        "backend": {
            "storage_mode": "shared",
            "db_url": f"sqlite+aiosqlite:///{root / 'memory.db'}",
            "vector_backend": "lancedb",
            "lancedb_path": str(root / "lancedb"),
            "graph_snapshot_path": str(root / "graph.json"),
            "extraction_mode": "none",
            "llm_model": None,
            "max_facts": 5,
            "writer": {"flush_interval": 0.2, "max_batch": 10},
        },
        "limits": {"connect_timeout_s": 2, "pre_drain_s": 3},
    }
    cfg = tmp_path / "service.json"
    cfg.write_text(json.dumps(document), encoding="utf-8")
    cfg.chmod(0o600)
    make_plugin_home(tmp_path, sock, store_id)

    def spawn(*, bootstrap=None):
        proc = start_service_subprocess(cfg, bootstrap=bootstrap)
        processes.append(proc)
        return proc

    try:
        yield root, home, sock, store_id, cfg, spawn, processes
    finally:
        for proc in reversed(processes):
            _stop(proc)
        shutil.rmtree(socket_dir)


def _provider(home: Path, sid: str = "session") -> MemoryServerProxyProvider:
    provider = MemoryServerProxyProvider()
    provider.initialize(sid, hermes_home=str(home))
    assert provider.is_available()
    return provider


def _remember(provider: MemoryServerProxyProvider, marker: str) -> None:
    result = json.loads(
        provider.handle_tool_call(
            "remember",
            {
                "subject": marker,
                "predicate": "is",
                "object": "durable",
            },
        )
    )
    assert result["fact"]["subject"] == marker, result


def _search(provider: MemoryServerProxyProvider, marker: str) -> list:
    result = json.loads(provider.handle_tool_call("search", {"query": marker}))
    assert "results" in result, result
    matches = [item for item in result["results"] if marker in json.dumps(item)]
    assert matches, result
    return matches


def test_start_status_stop(sandbox):
    root, home, sock, store_id, cfg, spawn, _ = sandbox
    proc = spawn()
    ready = wait_ready(sock)
    assert ready["store_id"] == store_id and ready["epoch"]
    status = send_op(sock, "status", {})
    assert status["ok"] and status["state"] == "READY" and status["epoch"] == ready["epoch"]
    command = subprocess.run(
        [sys.executable, "-m", "memory_server.native.cli", "status", "--config", str(cfg)],
        capture_output=True,
        timeout=5,
    )
    assert command.returncode == 0, command.stderr.decode()
    assert json.loads(command.stdout)["epoch"] == ready["epoch"]
    assert proc.poll() is None
    assert _stop(proc) == 0
    assert not sock.exists()
    with (root / ".cmms-storage.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(lock, fcntl.LOCK_UN)


def test_two_clients_share_store(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    a, b = _provider(home, "A"), _provider(home.parent / "client-b" / "hermes", "B")
    marker = f"shared-{uuid.uuid4().hex}"
    _remember(a, marker)
    assert send_op(sock, "flush_observations", {})["ok"]
    assert len(_search(b, marker)) == 1


def test_client_close_does_not_stop_owner(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    proc = spawn()
    wait_ready(sock)
    a, b = _provider(home, "A"), _provider(home.parent / "client-b" / "hermes", "B")
    a.shutdown()
    assert send_op(sock, "status", {})["state"] == "READY"
    assert json.loads(b.handle_tool_call("ping", {}))["status"] == "ok"
    assert proc.poll() is None


def test_second_owner_conflict(sandbox):
    _, home, sock, _, cfg, spawn, _ = sandbox
    first = spawn()
    wait_ready(sock)
    second = spawn()
    assert second.wait(timeout=15) == 5
    assert first.poll() is None
    assert json.loads(_provider(home).handle_tool_call("ping", {}))["status"] == "ok"


def test_committed_survives_clean_restart(sandbox):
    root, home, sock, _, cfg, spawn, _ = sandbox
    bootstrap = _offline_bootstrap()
    first = spawn(bootstrap=bootstrap)
    epoch1 = wait_ready(sock)["epoch"]
    client = _provider(home)
    marker = f"restart-{uuid.uuid4().hex}"
    active = _remember_record(client, marker)
    retired = _remember_record(client, f"restart-retired-{uuid.uuid4().hex}")
    _retire(root, client, retired, "discarded")
    before = _read_record_witness(root, active)
    retired_before = _read_record_witness(root, retired, expected_state="discarded")
    assert before["outbox"][4] == retired_before["outbox"][4] == "completed"
    assert len(_search(client, marker)) == 1
    assert _vector_point_exists(cfg, before["vector_id"])
    assert _graph_triple_exists(cfg, before["triple"])
    assert _stop(first) == 0
    second = spawn(bootstrap=bootstrap)
    epoch2 = wait_ready(sock)["epoch"]
    assert epoch2 != epoch1
    after = _read_record_witness(root, active)
    assert after == before
    assert _read_record_witness(root, retired, expected_state="discarded") == retired_before
    assert len(_search(_provider(home), marker)) == 1
    assert not _context_has(_provider(home), retired["fact"]["subject"])
    assert _vector_point_exists(cfg, after["vector_id"])
    assert _graph_triple_exists(cfg, after["triple"])
    assert second.poll() is None


def _offline_bootstrap(*, owner_events: Path | None = None, owner_marker: str = "") -> str:
    event_setup = ""
    if owner_events is not None:
        event_setup = f"""
from pathlib import Path
events_path = Path({str(owner_events)!r})
owner_marker = {owner_marker!r}
from memory_server.plugins.hermes.provider import HermesProvider
original_execute = HermesProvider.execute_tool_async
async def observed_execute(self, tool_name, args):
    if tool_name == "remember" and args.get("subject") == owner_marker:
        with events_path.open("a", encoding="utf-8") as stream:
            stream.write(owner_marker + "\\n")
    return await original_execute(self, tool_name, args)
HermesProvider.execute_tool_async = observed_execute
"""
    return (
        """
from memory_server.providers.embedding_provider import MockEmbeddingProvider
from memory_server.runtime import runtime_factory
original_embedder = runtime_factory._DEFAULT_RECIPES["embedder"]
def offline_embedder(runtime):
    return MockEmbeddingProvider(runtime.config.vector_size)
runtime_factory._DEFAULT_RECIPES["embedder"] = offline_embedder
"""
        + event_setup
    )


def _remember_record(provider, marker: str) -> dict:
    result = json.loads(
        provider.handle_tool_call(
            "remember",
            {
                "subject": marker,
                "predicate": "is",
                "object": "durable",
                "confidence": 0.91,
            },
        )
    )
    fact = result["fact"]
    receipt = result["receipt"]
    assert fact["subject"] == marker and fact["confidence"] == 0.91
    assert fact["lifecycle_state"] == "active" and fact["verification_status"] == "candidate"
    assert receipt["id"]
    return {"fact": fact, "receipt": receipt}


def _retire(root: Path, provider, record: dict, to_state: str, successor: dict | None = None) -> None:
    current = _canonical_record(root, record["fact"]["id"])
    args = {
        "memory_id": record["fact"]["id"],
        "memory_type": "fact",
        "reason": "native quality lifecycle",
        "to_state": to_state,
        "expected_version": current["version"],
    }
    if successor is not None:
        args["superseded_by"] = successor["fact"]["id"]
    result = json.loads(provider.handle_tool_call("invalidate", args))
    memory = result.get("memory", {})
    assert result.get("error") is None and memory.get("id") == record["fact"]["id"]
    assert memory.get("lifecycle_state") == to_state, result


def _canonical_record(root: Path, fact_id: str) -> dict:
    conn = _ro_connection(root)
    try:
        row = conn.execute(
            "SELECT id, confidence, lifecycle_state, verification_status, version FROM facts WHERE id=?",
            (fact_id,),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    return dict(zip(("id", "confidence", "lifecycle_state", "verification_status", "version"), row))


def _ro_connection(root: Path) -> sqlite3.Connection:
    db = root / "memory.db"
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2)
    conn.execute("PRAGMA query_only=ON")
    return conn


def _read_record_witness(root: Path, record: dict, *, expected_state: str = "active") -> dict:
    fact_id = record["fact"]["id"]
    deadline = time.monotonic() + 8.0
    while True:
        conn = _ro_connection(root)
        try:
            fact = conn.execute(
                "SELECT id, confidence, lifecycle_state, verification_status FROM facts WHERE id=?", (fact_id,)
            ).fetchone()
            receipt = conn.execute(
                "SELECT id, memory_type, lifecycle_state FROM receipts WHERE id=?",
                (fact_id,),
            ).fetchone()
            outbox = conn.execute(
                "SELECT id, record_id, record_type, operation, status FROM outbox_entries "
                "WHERE record_id=? AND record_type='fact' AND operation='index_fact'",
                (fact_id,),
            ).fetchall()
            subject_phrase = '"' + record["fact"]["subject"].replace('"', '""') + '"'
            fts = conn.execute(
                "SELECT facts.id FROM facts_fts JOIN facts ON facts.rowid=facts_fts.rowid WHERE facts_fts MATCH ?",
                (subject_phrase,),
            ).fetchall()
        finally:
            conn.close()
        if len(outbox) == 1 and outbox[0][4] == "completed":
            break
        assert time.monotonic() < deadline, f"index_fact outbox did not complete for {fact_id}"
        time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
    confidence = record["fact"]["confidence"]
    assert fact == (fact_id, confidence, expected_state, "candidate")
    assert receipt[0] == fact_id == record["receipt"]["id"]
    assert receipt == (record["receipt"]["id"], "fact", record["receipt"]["lifecycle_state"])
    assert len(outbox) == 1 and outbox[0][1:] == (fact_id, "fact", "index_fact", "completed")
    assert (fact_id,) in fts
    triple = (record["fact"]["subject"], record["fact"]["predicate"], record["fact"]["object"])
    return {"fact": fact, "receipt": receipt, "outbox": outbox[0], "vector_id": _vector_id(fact_id), "triple": triple}


def _vector_id(fact_id: str) -> str:
    from memory_server.projection_rebuild import deterministic_vector_id

    return deterministic_vector_id("fact", fact_id)


def _vector_point_exists(cfg: Path, point_id: str) -> bool:
    config = load_service_config(cfg)
    from memory_server.providers.lancedb_provider import LanceDBProvider

    async def probe():
        provider = LanceDBProvider(
            db_path=str(config.backend.lancedb_path),
            table=config.backend.vector_collection,
        )
        try:
            rows = await provider.scroll(collection=config.backend.vector_collection, limit=100)
            return any(row["id"] == point_id and row.get("payload") for row in rows)
        finally:
            await provider.close()

    return asyncio.run(probe())


def _graph_triple_exists(cfg: Path, triple: tuple[str, str, str]) -> bool:
    from memory_server.providers.graph_provider import SimpleGraph

    config = load_service_config(cfg)
    graph = SimpleGraph(snapshot_path=config.backend.graph_snapshot_path)
    graph.load_snapshot()
    nodes = graph.get_all_nodes()
    source = next((node for node in nodes if node.name == triple[0]), None)
    target = next((node for node in nodes if node.name == triple[2]), None)
    return bool(source and target and graph.get_edge(source.id, target.id, relation=triple[1]))


def _context_has(provider, query: str) -> bool:
    result = json.loads(provider.handle_tool_call("get_context", {"task": query, "max_results": 10}))
    return query in json.dumps(result, ensure_ascii=False)


def _native_recall_context(sock: Path, query: str) -> str:
    frame = send_op(sock, "recall_context", {"query": query, "max_results": 5})
    assert frame.get("ok") is True, frame
    result = frame.get("result")
    assert isinstance(result, str), frame
    return result


def test_quality_owner_indexes_and_lifecycle(sandbox):
    root, home, sock, _, cfg, spawn, _ = sandbox
    spawn(bootstrap=_offline_bootstrap())
    wait_ready(sock)
    provider = _provider(home)
    relay = _remember_record(provider, f"QualityNativeRelay-{uuid.uuid4().hex}")
    old = _remember_record(provider, f"QualityNativeOld-{uuid.uuid4().hex}")
    successor = _remember_record(provider, f"QualityNativeSuccessor-{uuid.uuid4().hex}")
    records = (relay, old, successor)
    witnesses = {item["fact"]["id"]: _read_record_witness(root, item) for item in records}
    for item in records:
        fact = item["fact"]
        witness = witnesses[fact["id"]]
        canonical = _canonical_record(root, fact["id"])
        assert canonical == {
            "id": fact["id"],
            "confidence": 0.91,
            "lifecycle_state": "active",
            "verification_status": "candidate",
            "version": str(fact["version"]),
        }
        assert _vector_point_exists(cfg, witness["vector_id"])
        assert _graph_triple_exists(cfg, witness["triple"])

    old_name, next_name = old["fact"]["subject"], successor["fact"]["subject"]
    old_id, relay_id, successor_id = old["fact"]["id"], relay["fact"]["id"], successor["fact"]["id"]
    assert _context_has(provider, old_name)
    initial = json.loads(provider.handle_tool_call("search", {"query": old_name}))
    assert old_id in json.dumps(initial)
    semantic_before = json.loads(provider.handle_tool_call("semantic_search", {"query": old_name, "top_k": 5}))
    old_semantic_row = next(row for row in semantic_before["semantic_results"] if row["id"] == _vector_id(old_id))
    assert old_semantic_row["payload"]["subject"] == old["fact"]["subject"]
    assert old_semantic_row["payload"]["predicate"] == old["fact"]["predicate"]
    assert old_semantic_row["payload"]["object"] == old["fact"]["object"]
    initial_recall = _native_recall_context(sock, f"{old_name} {next_name}")
    assert old_name in initial_recall and next_name in initial_recall
    assert f"{old_name} is durable (confidence: 0.91)" in initial_recall
    assert f"{next_name} is durable (confidence: 0.91)" in initial_recall

    _retire(root, provider, relay, "discarded")
    _retire(root, provider, old, "superseded", successor)
    relay_after = _read_record_witness(root, relay, expected_state="discarded")
    old_after = _read_record_witness(root, old, expected_state="superseded")
    assert relay_after["vector_id"] == witnesses[relay_id]["vector_id"]
    assert old_after["vector_id"] == witnesses[old_id]["vector_id"]
    assert _vector_point_exists(cfg, relay_after["vector_id"]) and _graph_triple_exists(cfg, relay_after["triple"])
    assert _vector_point_exists(cfg, old_after["vector_id"]) and _graph_triple_exists(cfg, old_after["triple"])
    assert _canonical_record(root, old_id)["confidence"] == 0.91
    assert _canonical_record(root, old_id)["verification_status"] == "candidate"

    after_context = json.loads(
        provider.handle_tool_call("get_context", {"task": f"{old_name} {next_name}", "max_results": 5})
    )
    after_fact_ids = {fact["id"] for fact in after_context["facts"]}
    after_subjects = {fact["subject"] for fact in after_context["facts"]}
    assert old_id not in after_fact_ids and old_name not in after_subjects
    assert relay_id not in after_fact_ids and relay["fact"]["subject"] not in after_subjects
    assert successor_id in after_fact_ids and next_name in after_subjects
    after_recall = _native_recall_context(sock, f"{old_name} {next_name}")
    assert old_id not in after_recall and old_name not in after_recall
    assert relay_id not in after_recall and relay["fact"]["subject"] not in after_recall
    assert f"{old_name} is durable" not in after_recall
    assert f"{relay['fact']['subject']} is durable" not in after_recall
    assert f"{next_name} is durable (confidence: 0.91)" in after_recall

    strict_old = json.loads(provider.handle_tool_call("search", {"query": old_name}))
    assert old_id not in json.dumps(strict_old) and successor_id not in json.dumps(strict_old)
    semantic_after = json.loads(provider.handle_tool_call("semantic_search", {"query": old_name, "top_k": 5}))
    assert all(row["id"] != _vector_id(old_id) for row in semantic_after["semantic_results"])
    inactive_old = json.loads(provider.handle_tool_call("search", {"query": old_name, "include_inactive": True}))
    assert old_id in json.dumps(inactive_old)
    strict_successor = json.loads(provider.handle_tool_call("search", {"query": next_name}))
    assert successor_id in json.dumps(strict_successor)

    task = f"{next_name} unrelated words ensure task exceeds literal claim"
    strict_long = json.loads(provider.handle_tool_call("search", {"query": task}))
    assert successor_id not in json.dumps(strict_long) and next_name not in json.dumps(strict_long)
    fallback = json.loads(provider.handle_tool_call("get_context", {"task": task, "max_results": 5}))
    fallback_facts = fallback["facts"]
    fallback_decisions = fallback["decisions"]
    fallback_fact_ids = {fact["id"] for fact in fallback_facts}
    assert successor_id in fallback_fact_ids
    assert next_name in {fact["subject"] for fact in fallback_facts}
    assert len(fallback_facts) <= 5 and len(fallback_decisions) <= 5
    assert fallback["total"] == len(fallback_facts) + len(fallback_decisions) <= 10


def test_quality_lost_mutation_reply_not_replayed(sandbox):
    root, home, sock, store_id, cfg, spawn, _ = sandbox
    marker = f"QualityNativeLost-{uuid.uuid4().hex}"
    events = home.parent / "owner-attempts.jsonl"
    spawn(bootstrap=_offline_bootstrap(owner_events=events, owner_marker=marker))
    wait_ready(sock)
    interposer = sock.parent / "cut.sock"
    with CutAfterWriteProxy(interposer, sock) as proxy:
        make_plugin_home(home.parent, interposer, store_id)
        provider = _provider(home)
        original = provider._mutation_request
        proxy_calls = []

        def observed(*args, **kwargs):
            proxy_calls.append((args, kwargs))
            return original(*args, **kwargs)

        provider._mutation_request = observed
        before_uncertain = provider._stats["uncertain"]
        response = json.loads(
            provider.handle_tool_call(
                "remember",
                {
                    "subject": marker,
                    "predicate": "is",
                    "object": "durable",
                    "confidence": 0.91,
                },
            )
        )
        assert proxy.forwarded.wait(3) and proxy.settled.wait(5)
        assert proxy.response["ok"] is True
        assert response["code"] == "E_UNCERTAIN"
        assert provider._stats["uncertain"] - before_uncertain == 1
        assert len(proxy_calls) == 1
    make_plugin_home(home.parent, sock, store_id)
    record_json = json.loads(proxy.response["result"])
    record = {"fact": record_json["fact"], "receipt": record_json["receipt"]}
    witness = _read_record_witness(root, record)
    assert witness["fact"][1] == 0.91
    assert witness["fact"][2] == "active"
    assert witness["outbox"][4] == "completed"
    owner_attempts = events.read_text(encoding="utf-8").splitlines()
    assert owner_attempts == [marker]
    assert _vector_point_exists(cfg, witness["vector_id"])
    assert _graph_triple_exists(cfg, witness["triple"])
    assert _context_has(_provider(home), marker)
    assert events.read_text(encoding="utf-8").splitlines() == [marker]
    assert provider._stats["uncertain"] - before_uncertain == 1


def test_tool_surface_offline(sandbox):
    _, home, _, _, _, _, _ = sandbox
    # A configured sidecar with no running owner still exposes all 15 tools.
    provider = _provider(home)
    assert len(provider.get_tool_schemas()) == 15
    assert json.loads(provider.handle_tool_call("ping", {}))["code"] == "E_UNAVAILABLE"


def test_wrong_store_id_rejected(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    wrong_home = home.parent / "wrong"
    make_plugin_home(wrong_home, sock, str(uuid.uuid4()))
    result = json.loads(_provider(wrong_home / "hermes").handle_tool_call("ping", {}))
    assert result["code"] == "E_UNAVAILABLE"
    # Raw handshake proves the service, not just the plugin, rejected the ID.
    assert hello(sock, str(uuid.uuid4()), home)["code"] == "E_STORE_ID"


def test_home_not_allowed(sandbox):
    _, _, sock, store_id, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    assert hello(sock, store_id, sock.parent)["code"] == "E_PROFILE_DENIED"


def test_oversized_frame(sandbox):
    _, _, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(3)
        client.connect(str(sock))
        client.sendall(HEADER.pack(MAX_FRAME_BYTES + 1))
        # Over-cap request: the server must close without any response frame
        # (amplification guard, §5.2 p.1) — never synthesize a server code.
        with pytest.raises((EOFError, ConnectionResetError)):
            _read_frame(client)
    # The framing rejection is counted and observable via status.rejected.
    status = send_op(sock, "status", {})
    assert status["rejected"] >= 1


def test_connection_flood_limit(sandbox):
    _, _, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    held = []
    try:
        for _ in range(16):
            client = socket.socket(socket.AF_UNIX)
            client.settimeout(3)
            client.connect(str(sock))
            held.append(client)
        # Wait for the listener to admit all 16 (without sending hello).
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status = send_op(sock, "status", {})
            if status.get("code") == "E_CONNECTION_LIMIT":
                break
            time.sleep(0.02)
        else:
            pytest.fail("16 idle clients did not exhaust the connection limit")
        with socket.socket(socket.AF_UNIX) as extra:
            extra.settimeout(3)
            extra.connect(str(sock))
            try:
                assert _read_frame(extra)["code"] == "E_CONNECTION_LIMIT"
            except EOFError:
                pass
    finally:
        for client in held:
            client.close()


def test_flush_after_enqueue_visible_to_search(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    marker = f"turn{uuid.uuid4().hex}"
    provider = _provider(home)
    provider.sync_turn(
        user_content=f"{marker} is a durable fact",
        assistant_content="Acknowledged",
        messages=[{"role": "user", "content": f"{marker} is a durable fact"}],
    )
    assert provider._stats["sent"] == 1
    flush = send_op(sock, "flush_observations", {})
    assert (
        flush.get("ok") and flush.get("flushed", 0) >= 1 and flush.get("failed") == 0 and flush.get("unsettled") == 0
    ), flush
    assert _search(_provider(home, "reader"), marker)


def test_uncertain_no_duplicate_replay(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    spawn()
    wait_ready(sock)
    marker = f"uncertain{uuid.uuid4().hex}"
    interposer = sock.parent / "cut.sock"
    with CutAfterWriteProxy(interposer, sock) as proxy:
        store_id = json.loads((home / "memory_server_proxy.json").read_text())["expected_store_id"]
        make_plugin_home(home.parent, interposer, store_id)
        provider = _provider(home)
        provider.sync_turn(
            f"{marker} is a durable fact",
            "Acknowledged",
            messages=[{"role": "user", "content": f"{marker} is a durable fact"}],
        )
        assert proxy.forwarded.wait(3)
        assert proxy.settled.wait(5)
        assert proxy.response["ok"] is True
        assert provider._stats["uncertain"] >= 1
    # Restore direct transport; never replay the ambiguous mutation.
    store_id = json.loads((home / "memory_server_proxy.json").read_text())["expected_store_id"]
    make_plugin_home(home.parent, sock, store_id)
    assert send_op(sock, "flush_observations", {})["ok"]
    assert len(_search(_provider(home, "reader"), marker)) == 1


def test_stale_socket_blocks_start(sandbox):
    _, _, sock, _, _, spawn, _ = sandbox
    sock.write_text("occupied", encoding="utf-8")
    proc = spawn()
    assert proc.wait(timeout=15) == 4
    assert sock.read_text(encoding="utf-8") == "occupied"


def test_prefetch_cache_invalidated_on_restart(sandbox):
    _, home, sock, _, _, spawn, _ = sandbox
    proc = spawn()
    wait_ready(sock)
    provider = _provider(home, "sess-1")
    epoch = provider._epoch
    assert epoch
    provider._generation = 1
    provider._cache["prefetch"] = ("q", "sess-1", "STALE-CONTEXT", 1, epoch)
    # Restart the owner: a fresh epoch must invalidate the stale prefetch cache
    # before it is ever served (§8.5).
    assert _stop(proc) == 0
    spawn()
    wait_ready(sock)
    assert provider.prefetch("q", session_id="sess-1") == ""
    assert provider._cache == {}


def test_status_does_not_start_backend(sandbox):
    root, _, _, _, cfg, _, _ = sandbox
    before = sorted(str(p.relative_to(cfg.parent)) for p in cfg.parent.rglob("*") if p.is_file())
    env = os.environ.copy()
    env.pop("HERMES_HOME", None)
    env.pop("MEMORY_SERVER_PATH", None)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    result = subprocess.run(
        [sys.executable, "-m", "memory_server.native.cli", "status", "--config", str(cfg)],
        env=env,
        capture_output=True,
        timeout=10,
    )
    after = sorted(str(p.relative_to(cfg.parent)) for p in cfg.parent.rglob("*") if p.is_file())
    assert result.returncode == 2, result.stderr.decode()
    assert not root.exists() and before == after


async def test_timeout_does_not_cancel_backend(sandbox):
    _, _, _, _, cfg, _, _ = sandbox
    adapter = NativeBackendAdapter(load_service_config(cfg))
    finished = threading.Event()
    observed = {}
    original_wrap = asyncio.wrap_future

    def capture(future):
        wrapped = original_wrap(future)
        observed["wrapped"] = wrapped
        return wrapped

    async def backend():
        await asyncio.sleep(0.2)
        finished.set()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(asyncio, "wrap_future", capture)
        with pytest.raises(TimeoutError):
            await adapter._on_backend_loop(backend(), timeout=0.01)
    assert await asyncio.to_thread(finished.wait, 3)
    assert observed["wrapped"].done() and not observed["wrapped"].cancelled()
    assert observed["wrapped"].exception() is None

    # Test-only bootstrap delays the real backend coroutine, not the socket
    # response; the owner still runs its normal CLI and real store lifecycle.
    _, home, sock, _, cfg, spawn, _ = sandbox
    document = json.loads(cfg.read_text())
    document["limits"]["enqueue_timeout_s"] = 0.05
    cfg.write_text(json.dumps(document), encoding="utf-8")
    bootstrap = """
import asyncio
from memory_server.native.backend import NativeBackendAdapter
original = NativeBackendAdapter._on_backend_loop
async def delayed(self, coro, *, timeout):
    if timeout == self._config.limits.enqueue_timeout_s:
        original_coro = coro
        async def finish_late():
            await asyncio.sleep(0.25)
            return await original_coro
        coro = finish_late()
    return await original(self, coro, timeout=timeout)
NativeBackendAdapter._on_backend_loop = delayed
"""
    spawn(bootstrap=bootstrap)
    wait_ready(sock)
    marker = f"late{uuid.uuid4().hex}"
    request = send_op(
        sock,
        "enqueue_turn",
        {
            "messages": [
                {"role": "user", "content": f"{marker} is durable"},
            ]
        },
        sid="delayed",
    )
    assert request["code"] == "E_UNCERTAIN", request
    deadline = time.monotonic() + 8
    status = {}
    while time.monotonic() < deadline:
        status = send_op(sock, "status", {})
        assert status["ok"], status
        result = send_op(sock, "tool_call", {"name": "search", "args": {"query": marker}})
        assert result["ok"], result
        found = json.loads(result["result"])["results"]
        if status["pending"]["live_pending"] == 0 and found:
            break
        time.sleep(0.05)
    else:
        pytest.fail(f"late mutation did not persist: {status!r}")
    assert len(_search(_provider(home), marker)) == 1
