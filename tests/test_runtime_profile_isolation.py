"""Slice C: real manager-owned storage and profile isolation."""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from sqlalchemy import select
from storage.models.fact import FactORM
from storage.models.receipt import MemoryReceiptORM
from storage.outbox import OutboxEntryORM

from memory_server.application.application import MemoryApplication
from memory_server.application.contracts import RememberCommand
from memory_server.evaluation.auditor import collect_persisted_audit_state
from memory_server.paths import StorageLayoutError, StorageResolutionInputs, resolve_storage_layout
from memory_server.providers.embedding_provider import MockEmbeddingProvider
from memory_server.providers.graph_provider import SimpleGraph
from memory_server.runtime.config import RuntimeConfig
from memory_server.runtime.runtime_factory import RuntimeFactory
from memory_server.runtime.runtime_manager import RuntimeDescriptor, RuntimeManager
from memory_server.storage_lock import inspect_existing_lock_readonly


def _spec(root: Path, label: str):
    root.mkdir(parents=True, exist_ok=True)
    (root / "data").mkdir(parents=True, exist_ok=True)
    layout = resolve_storage_layout(
        StorageResolutionInputs(
            mode="standalone",
            data_root=root,
            sqlite_url="sqlite+aiosqlite:///data/memory.db",
            vector_backend="lancedb",
            lancedb_path="data/lancedb",
            graph_snapshot_path="data/graph.json",
        )
    )
    config = RuntimeConfig.capture(layout)
    return RuntimeDescriptor.from_layout(label, layout=layout, config=config), layout, config


def _build(layout, **kwargs):
    return RuntimeFactory.create(
        layout,
        overrides={
            "embedder": lambda runtime: MockEmbeddingProvider(vector_size=runtime.config.vector_size, seed=11),
        },
        **kwargs,
    )


@asynccontextmanager
async def _profiles(root: Path, labels=("a", "b")):
    manager = RuntimeManager(factory_builder=_build)
    live = {}
    try:
        for label in labels:
            descriptor, layout, config = _spec(root / label, label)
            live[label] = (await manager.get(descriptor, layout=layout, config=config), layout)
        yield manager, live
    finally:
        await manager.close_all()


async def _remember(runtime, source, subject="collision subject", predicate="owns", object="collision object"):
    app = MemoryApplication(runtime.dependencies.sqlite._session_factory)
    result = await app.memory.remember(RememberCommand(subject, predicate, object, source=source))
    return result["fact"].id


async def _drain(runtime):
    return await runtime.dependencies.outbox_worker.process_all_pending()


async def _read(runtime, fact_id):
    async with runtime.dependencies.sqlite._session_factory() as session:
        fact = await session.get(FactORM, fact_id)
        receipt = await session.get(MemoryReceiptORM, fact_id)
        outbox = (await session.execute(select(OutboxEntryORM).where(OutboxEntryORM.record_id == fact_id))).scalar_one()
    audit = await collect_persisted_audit_state(
        sqlite=runtime.dependencies.sqlite,
        vector_provider=runtime.dependencies.vector,
    )
    return fact, receipt, outbox, audit


async def test_two_live_profiles_are_disjoint_across_sqlite_lancedb_and_graph(tmp_path):
    async with _profiles(tmp_path) as (_, live):
        ids = {}
        for label, (runtime, _) in live.items():
            ids[label] = await _remember(runtime, label)
            await _drain(runtime)
            await runtime.dependencies.vector.upsert(
                point_id="collision",
                vector=[0.1] * 384,
                payload={
                    "profile": label,
                    "memory_type": "fact",
                    "subject": "collision",
                    "predicate": "p",
                    "object": label,
                },
            )
            runtime.dependencies.graph.add_node(id="collision", type="profile", name=label)
        for label, (runtime, _) in live.items():
            fact, receipt, outbox, audit = await _read(runtime, ids[label])
            assert fact.source == label and receipt.id == fact.id and outbox.status == "completed"
            payloads = [row["payload"] for row in await runtime.dependencies.vector.scroll()]
            assert label in {payload["profile"] for payload in payloads if "profile" in payload}
            assert runtime.dependencies.graph.get_node("collision").name == label
            other = "b" if label == "a" else "a"
            assert other not in {payload["profile"] for payload in payloads if "profile" in payload}


async def test_file_backed_sqlite_and_exclusive_lock_are_real_and_isolated(tmp_path):
    async with _profiles(tmp_path) as (_, live):
        paths = []
        for label, (runtime, layout) in live.items():
            path = Path(layout.sqlite.local_path)
            paths.append(path)
            assert path.is_file() and path.parent == layout.data_root / "data"
            assert inspect_existing_lock_readonly(layout.data_root).availability == "held"
            with __import__("sqlite3").connect(path) as connection:
                tables = {row[0] for row in connection.execute("select name from sqlite_master where type='table'")}
            assert tables >= {"facts", "receipts", "outbox_entries"}
        assert paths[0] != paths[1] and paths[0].stat().st_ino != paths[1].stat().st_ino


async def test_application_ingestion_receipt_outbox_and_audit_provenance_are_real(tmp_path):
    async with _profiles(tmp_path, ("a",)) as (_, live):
        runtime = live["a"][0]
        fact_id = await _remember(runtime, "audit-a")
        await _drain(runtime)
        fact, receipt, outbox, audit = await _read(runtime, fact_id)
        assert fact.id == receipt.id == outbox.record_id == fact_id
        assert outbox.status == "completed" and fact_id in audit["receipt_ids"]
        assert audit["sqlite_counts"]["facts"] == audit["sqlite_counts"]["receipts"] == 1


async def test_graph_snapshot_is_explicitly_loaded_after_restart(tmp_path):
    async with _profiles(tmp_path, ("a",)) as (manager, live):
        runtime, layout = live["a"]
        await _remember(runtime, "a")
        await _drain(runtime)
        await manager.stop_profile("a")
        reopened = SimpleGraph(snapshot_path=layout.graph_snapshot_path)
        assert reopened.get_all_nodes() == []
        reopened.load_snapshot()
        assert reopened.get_node("collision-subject") is not None


async def test_restart_preserves_each_profile_persistent_state(tmp_path):
    async with _profiles(tmp_path) as (manager, live):
        ids = {label: await _remember(runtime, label) for label, (runtime, _) in live.items()}
        for runtime, _ in live.values():
            await _drain(runtime)
        await manager.close_all()
    async with _profiles(tmp_path) as (_, live):
        for label, (runtime, _) in live.items():
            fact, receipt, outbox, _ = await _read(runtime, ids[label])
            assert fact.id == receipt.id == outbox.record_id == ids[label]
            assert outbox.status == "completed"
            assert any(row["payload"]["source"] == label for row in await runtime.dependencies.vector.scroll())


async def test_stop_profile_a_leaves_profile_b_ready_and_writable(tmp_path):
    async with _profiles(tmp_path) as (manager, live):
        await _remember(live["a"][0], "a")
        await manager.stop_profile("a")
        runtime = live["b"][0]
        fact_id = await _remember(runtime, "b-after-stop", "new subject", "writes", "new object")
        await _drain(runtime)
        assert runtime.state == "READY" and (await _read(runtime, fact_id))[0].source == "b-after-stop"


async def test_ambient_mutation_cannot_redirect_existing_profiles(tmp_path, monkeypatch):
    root = tmp_path / "profiles"
    manager = RuntimeManager(factory_builder=_build)
    specs = [_spec(root / label, label) for label in ("a", "b")]
    monkeypatch.setenv("MEMORY_SERVER_DATA_ROOT", str(tmp_path / "ambient-trap"))
    live = [await manager.get(d, layout=layout, config=c) for d, layout, c in specs]
    try:
        for label, runtime in zip(("a", "b"), live):
            await _remember(runtime, label)
            assert Path(runtime.layout.data_root) == root / label
        assert not (tmp_path / "ambient-trap").exists()
    finally:
        await manager.close_all()


async def test_remote_and_degraded_eligibility_is_preserved(tmp_path):
    home = tmp_path / "remote-home"
    home.mkdir()
    with pytest.raises(StorageLayoutError) as caught:
        resolve_storage_layout(
            StorageResolutionInputs(
                mode="profile", profile_home=home, vector_backend="qdrant", qdrant_location="remote.invalid:6333"
            )
        )
    assert getattr(caught.value, "code", None) == "E_QDRANT_PROFILE_NAMESPACE_UNDEFINED"
    ephemeral = resolve_storage_layout(
        StorageResolutionInputs(
            mode="standalone",
            data_root=tmp_path / "ephemeral",
            sqlite_url="sqlite+aiosqlite:///data/memory.db",
            vector_backend="qdrant",
            qdrant_location=":memory:",
        )
    )
    assert ephemeral.vector.kind == "memory"


async def test_existing_profile_migration_and_reindex_selectors_are_unchanged_inputs():
    for name in ("test_profile_data_isolation.py", "test_profile_migration.py", "test_reindex_graph.py"):
        assert (Path(__file__).parent / name).is_file()


@pytest.mark.parametrize("writer", ["application", "hermes"])
async def test_quality_named_isolation_all_writes(tmp_path, monkeypatch, writer):
    """Exercise application ingestion and the real Hermes turn writer in owned roots."""
    import json
    import tempfile

    from tests.synthetic_storage_env import activate_synthetic_storage_env, assert_not_live

    root = tmp_path.resolve()
    labels = ("quality-test", "quality-control")
    homes = {label: root / label for label in labels}
    for home in homes.values():
        home.mkdir()
        resolved = home.resolve(strict=True)
        assert resolved.is_relative_to(root)
        assert_not_live(resolved, label="quality profile home")
    assert root.is_relative_to(Path(tempfile.gettempdir()).resolve())

    preflight_layouts = {}
    for label, home in homes.items():
        _, layout, _ = _spec(home, label)
        preflight_layouts[label] = layout
        paths = (
            Path(layout.data_root),
            Path(layout.root_lock_path),
            Path(layout.graph_snapshot_path),
            Path(layout.graph_lock_path),
            Path(layout.sqlite.local_path),
            Path(layout.vector.local_path),
        )
        for path in paths:
            resolved = path.resolve(strict=False)
            assert resolved.is_relative_to(home.resolve())
            assert_not_live(resolved, label="pre-open profile store")
        assert layout.sqlite.effective_url.startswith("sqlite+aiosqlite:///")
        assert layout.vector.backend == "lancedb" and layout.vector.local_path is not None

    markers = {
        "quality-test": "QUALITY_I1_TEST_MARKER",
        "quality-control": "QUALITY_I1_CONTROL_MARKER",
    }
    if writer == "application":
        async with _profiles(root, labels) as (_, live):
            layouts = {label: item[1] for label, item in live.items()}
            for label, layout in layouts.items():
                assert layout.data_root == preflight_layouts[label].data_root
                paths = (
                    Path(layout.data_root),
                    Path(layout.root_lock_path),
                    Path(layout.graph_snapshot_path),
                    Path(layout.graph_lock_path),
                    Path(layout.sqlite.local_path),
                    Path(layout.vector.local_path),
                )
                for path in paths:
                    resolved = path.resolve(strict=False)
                    assert resolved.is_relative_to(homes[label].resolve())
                    assert_not_live(resolved, label="application profile store")
                assert layout.sqlite.effective_url.startswith("sqlite+aiosqlite:///")
            assert layouts["quality-test"].sqlite.local_path != layouts["quality-control"].sqlite.local_path

            control = live["quality-control"][0]
            before_control = await _inventory(control)
            fact_id = await _remember(live["quality-test"][0], "quality-test", markers["quality-test"])
            await _drain(live["quality-test"][0])
            fact, receipt, outbox, _ = await _read(live["quality-test"][0], fact_id)
            assert fact.id == receipt.id == outbox.record_id == fact_id
            assert markers["quality-test"] in (fact.subject, fact.object)
            assert outbox.status == "completed"
            assert await _inventory(control) == before_control
    else:
        # Prime module imports while HOME is an owned synthetic path. The
        # storage harness then removes HOME before its remaining settings and
        # provider setup, as it does for every provider construction.
        synthetic_home = root / "synthetic-home"
        synthetic_home.mkdir()
        monkeypatch.setenv("HOME", str(synthetic_home))
        from memory_server.plugins.hermes.provider import HermesProvider, _run_async

        env = activate_synthetic_storage_env(root, monkeypatch)

        config = {
            "storage_mode": "profile",
            "data_root": ".",
            "db_url": "sqlite+aiosqlite:///data/memory.db",
            "vector_backend": "lancedb",
            "lancedb_path": "data/lancedb",
            "graph_snapshot_path": "data/graph.json",
            "extraction_mode": "regex",
        }
        from memory_server.plugins.hermes.config import HermesPluginConfig
        from memory_server.settings import get_settings

        for label, home in homes.items():
            candidate_layout = HermesPluginConfig.from_dict(config).resolve_storage_layout(
                hermes_home=str(home), settings=get_settings()
            )
            candidate_paths = (
                Path(candidate_layout.data_root),
                Path(candidate_layout.root_lock_path),
                Path(candidate_layout.graph_snapshot_path),
                Path(candidate_layout.graph_lock_path),
                Path(candidate_layout.sqlite.local_path),
                Path(candidate_layout.vector.local_path),
            )
            for path in candidate_paths:
                resolved = path.resolve(strict=False)
                assert resolved.is_relative_to(home.resolve())
                assert_not_live(resolved, label="pre-open Hermes store")
            assert candidate_layout.sqlite.effective_url.startswith("sqlite+aiosqlite:///")
            assert candidate_layout.vector.backend == "lancedb"

        providers = {}
        try:
            for label, home in homes.items():
                provider = HermesProvider()
                provider.initialize(label, hermes_home=str(home), config=config)
                env.assert_injection()
                paths = env.assert_provider_synthetic(provider, profile_home=home)
                assert paths
                assert all(path.resolve(strict=False).is_relative_to(home.resolve()) for _, path in paths)
                providers[label] = provider

            control = providers["quality-control"]
            control_before = await asyncio.to_thread(_run_async, _inventory(control._bridge.runtime), timeout=30.0)
            test_provider = providers["quality-test"]
            result = json.loads(
                test_provider.handle_tool_call(
                    "remember",
                    {
                        "subject": markers["quality-test"],
                        "predicate": "records",
                        "object": "synthetic Hermes write",
                        "source": "quality-test",
                    },
                )
            )
            fact_id = result["fact"]["id"]
            test_provider.sync_turn(
                "",
                "",
                session_id="quality-test-session",
                messages=[
                    {"role": "user", "content": "QUALITY_I1_TURN_MARKER is synthetic turn witness"},
                    {"role": "assistant", "content": ""},
                ],
            )
            test_provider.on_session_end([])
            flush = await asyncio.to_thread(
                _run_async,
                test_provider.enqueue_observation_async(
                    [
                        {"role": "user", "content": "QUALITY_I1_NATIVE_ENQUEUE_MARKER is synthetic native witness"},
                        {"role": "assistant", "content": ""},
                    ],
                    session_id="quality-test-native-session",
                    live_limit=100,
                    terminal_limit=100,
                ),
                timeout=30.0,
            )
            assert flush is None
            settled = await asyncio.to_thread(_run_async, test_provider.flush_observations_async(), timeout=30.0)
            assert settled["flushed"] >= 1
            assert settled["unsettled"] == 0 and settled["failed"] == 0
            await _wait_outbox_completed(test_provider._bridge.runtime, fact_id)
            fact, receipt, outbox, _ = await asyncio.to_thread(
                _run_async, _read(test_provider._bridge.runtime, fact_id), timeout=30.0
            )
            assert fact.id == receipt.id == outbox.record_id == fact_id
            assert markers["quality-test"] in (fact.subject, fact.object)
            assert outbox.status == "completed"
            for subject, witness in (
                ("QUALITY_I1_TURN_MARKER", "synthetic turn witness"),
                ("QUALITY_I1_NATIVE_ENQUEUE_MARKER", "synthetic native witness"),
            ):
                import sqlite3

                database = Path(test_provider._bridge.runtime.layout.sqlite.local_path)
                with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
                    rows = connection.execute(
                        "SELECT id,predicate,object FROM facts WHERE subject=?", (subject,)
                    ).fetchall()
                assert len(rows) == 1
                actual_id, predicate, object_text = rows[0]
                assert predicate == "is" and object_text == witness
                await _wait_outbox_completed(test_provider._bridge.runtime, actual_id)
                fact, receipt, outbox, _ = await asyncio.to_thread(
                    _run_async, _read(test_provider._bridge.runtime, actual_id), timeout=30.0
                )
                assert fact.id == receipt.id == outbox.record_id == actual_id
                assert fact.subject == subject and fact.predicate == "is" and fact.object == witness
                assert outbox.status == "completed"
            assert (
                await asyncio.to_thread(_run_async, _inventory(control._bridge.runtime), timeout=30.0) == control_before
            )
        finally:
            shutdown_failures = []
            for provider in reversed(tuple(providers.values())):
                try:
                    provider.shutdown()
                except Exception as exc:
                    runtime = provider._bridge.runtime
                    report = runtime._report
                    shutdown_failures.append(
                        (
                            type(exc).__name__,
                            report.code,
                            report.retained_resources,
                            report.lock_retained,
                            report.unsettled,
                        )
                    )
            assert not shutdown_failures, shutdown_failures


async def _inventory(runtime):
    """Read-only canonical and projection inventory for a disposable profile."""
    import sqlite3

    sqlite_path = Path(runtime.layout.sqlite.local_path)
    assert sqlite_path.is_file()
    with sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True) as connection:
        facts = tuple(connection.execute("SELECT id,subject,predicate,object FROM facts ORDER BY id"))
        receipts = tuple(connection.execute("SELECT id FROM receipts ORDER BY id"))
        outbox = tuple(connection.execute("SELECT id,record_id,status FROM outbox_entries ORDER BY id"))
    vectors = tuple(
        sorted(
            (row["id"], row["payload"].get("subject"), row["payload"].get("object"))
            for row in await runtime.dependencies.vector.scroll()
        )
    )
    graph = runtime.dependencies.graph
    topology = (
        tuple(sorted((node.id, node.type, node.name) for node in graph.get_all_nodes())),
        tuple(
            sorted(
                (edge.source_id, edge.target_id, edge.relation)
                for bucket in graph._edges.values()
                for edge in bucket.values()
            )
        ),
    )
    return facts, receipts, outbox, vectors, topology


async def _wait_outbox_completed(runtime, record_id):
    """Wait boundedly for the real background outbox worker to settle one row."""
    import sqlite3

    sqlite_path = Path(runtime.layout.sqlite.local_path)
    async with asyncio.timeout(10):
        while True:
            with sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True) as connection:
                row = connection.execute(
                    "SELECT status FROM outbox_entries WHERE record_id=? ORDER BY id LIMIT 1",
                    (record_id,),
                ).fetchone()
            if row is not None and row[0] == "completed":
                return
            await asyncio.sleep(0.05)


@pytest.mark.parametrize(
    ("guard", "expected_code"),
    [("external-root", "E_PROFILE_ROOT_EXTERNAL"), ("vector-symlink", "E_PATH_FINAL_SYMLINK_UNSAFE")],
)
def test_quality_reject_synthetic_escape_before_open(tmp_path, guard, expected_code):
    home = tmp_path / "profile-home"
    outside = tmp_path / "synthetic-outside"
    home.mkdir()
    outside.mkdir()
    sentinel = outside / "sentinel.txt"
    sentinel.write_text("unchanged")

    def inventory():
        return tuple(
            sorted(
                (
                    p.relative_to(outside).as_posix(),
                    p.is_symlink(),
                    p.is_file(),
                    p.read_bytes() if p.is_file() else None,
                )
                for p in outside.rglob("*")
                if not p.is_dir()
            )
        )

    before = inventory()
    data_root = outside if guard == "external-root" else Path(".")
    if guard == "vector-symlink":
        (home / "data").mkdir()
        (home / "data" / "lancedb").symlink_to(outside, target_is_directory=True)
    with pytest.raises(StorageLayoutError) as caught:
        resolve_storage_layout(
            StorageResolutionInputs(
                mode="profile",
                profile_home=home,
                data_root=data_root,
                sqlite_url="sqlite+aiosqlite:///data/memory.db",
                vector_backend="lancedb",
                lancedb_path="data/lancedb",
                graph_snapshot_path="data/graph.json",
                legacy_split_compat=False,
            )
        )
    assert caught.value.code == expected_code
    assert inventory() == before
    assert sentinel.read_text() == "unchanged"
    assert not any(p.name in {"memory.db", "graph.json"} for p in outside.rglob("*"))
    assert not any(p.is_dir() and p.name == "lancedb" for p in outside.iterdir())
