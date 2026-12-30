"""V4B1: vector projection ownership and owner-scoped semantic_search."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_DNS, uuid4, uuid5

import pytest


def _fact_payload(**overrides):
    payload = {
        "subject": "S", "predicate": "P", "object": "O", "source": "s",
        "memory_type": "fact",
    }
    payload.update(overrides)
    return payload

def test_v4b_projection_owner_mapping_table():
    from storage.outbox import projection_owner_value

    from memory_server.projection_rebuild import (
        CanonicalProjectionRecord,
        MappedProjection,
        map_projection_record,
    )

    cases = [
        (None, "legacy_label", "all"),
        ("direct:desk-a", "known_identity", "direct:desk-a"),
        (None, "unclassified", "~unclassified"),
        (None, "known_identity", "~unclassified"),
        ("all", "known_identity", "~unclassified"),
        ("", "known_identity", "~unclassified"),
        ("direct:~bad", "known_identity", "~unclassified"),
    ]
    for owner, creator_kind, expected in cases:
        assert projection_owner_value(owner, creator_kind) == expected

    fact = CanonicalProjectionRecord("fact", "f1", "index_fact", {
        "subject": "Widget", "predicate": "uses", "object": "Caddy", "source": "src",
        "lifecycle_state": "active", "owner": "direct:desk-a", "creator_kind": "known_identity",
    })
    mapped = map_projection_record(fact)
    assert mapped.vector_text == "Widget uses Caddy"
    assert mapped.point_id == str(uuid5(NAMESPACE_DNS, "fact:f1"))
    assert mapped.payload == {
        "subject": "Widget", "predicate": "uses", "object": "Caddy", "source": "src",
        "memory_type": "fact", "owner": "direct:desk-a",
    }

    belief = CanonicalProjectionRecord("belief", "b1", "index_belief", {
        "proposition": "Sky is blue", "confidence": 0.8, "tags": ["color", "sky"],
        "source": "observation", "lifecycle_state": "active",
        "owner": None, "creator_kind": "legacy_label",
    })
    bmapped = map_projection_record(belief)
    assert bmapped.payload == {
        "proposition": "Sky is blue", "confidence": 0.8, "tags": ["color", "sky"],
        "source": "observation", "memory_type": "belief", "owner": "all",
    }
    for record_type, operation in (("decision", "index_decision"), ("skill", "index_skill")):
        record = CanonicalProjectionRecord(record_type, "x1", operation, {"lifecycle_state": "active"})
        assert map_projection_record(record) == MappedProjection()


@pytest.mark.asyncio
async def test_v4b_lancedb_v2_schema_filter_pre_cutoff_and_legacy_error(tmp_path):
    import lancedb
    import pyarrow as pa

    from memory_server.providers.exceptions import ProviderWriteError
    from memory_server.providers.lancedb_provider import LanceDBProvider

    provider = LanceDBProvider(db_path=str(tmp_path / "v2"), table="memories", vector_size=2)
    try:
        await provider._get_db()
        table = await provider._get_table()
        assert table.schema.names == ["id", "vector", "_metadata", "owner"]
        assert await provider.supports_owner_filter() is True
        points = [
            {"id": "distractor-b-1", "vector": [1.0, 0.0], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "distractor-b-2", "vector": [0.99, 0.01], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "caller-a", "vector": [0.8, 0.6], "payload": _fact_payload(owner="direct:desk-a")},
            {"id": "common", "vector": [0.7, 0.7], "payload": _fact_payload(owner="all")},
        ]
        assert await provider.upsert_batch(points)
        filt = {"should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": "direct:desk-a"}},
        ]}
        top1 = await provider.search(vector=[1.0, 0.0], limit=1, filter_=filt)
        assert [r["id"] for r in top1] == ["caller-a"]
        assert "owner" not in top1[0]["payload"]
        scoped = await provider.search(vector=[1.0, 0.0], limit=10, filter_=filt)
        assert {r["id"] for r in scoped} == {"caller-a", "common"}
        assert all("owner" not in r["payload"] for r in scoped)
        unscoped = await provider.search(vector=[1.0, 0.0], limit=10)
        assert {r["id"] for r in unscoped} == {
            "distractor-b-1", "distractor-b-2", "caller-a", "common",
        }
        assert all("owner" not in r["payload"] for r in unscoped)
        assert await provider.upsert(
            point_id="extra", vector=[0.5, 0.5], payload=_fact_payload(),
        )
        scrolled = await provider.scroll(limit=10)
        assert all("owner" not in row["payload"] for row in scrolled)
    finally:
        await provider.close()

    legacy_dir = tmp_path / "legacy"
    db = lancedb.connect(str(legacy_dir))
    db.create_table("memories", schema=pa.schema([
        pa.field("id", pa.utf8()),
        pa.field("vector", pa.list_(pa.float32(), 2)),
        pa.field("_metadata", pa.utf8()),
    ]))
    legacy = LanceDBProvider(db_path=str(legacy_dir), table="memories", vector_size=2)
    try:
        assert await legacy.supports_owner_filter() is False
        with pytest.raises(ProviderWriteError, match="owner schema"):
            await legacy.upsert(
                point_id="x", vector=[1.0, 0.0], payload=_fact_payload(owner="all"),
            )
        with pytest.raises(ProviderWriteError, match="owner schema"):
            await legacy.upsert_batch([
                {"id": "x", "vector": [1.0, 0.0], "payload": _fact_payload(owner="all")},
            ])
    finally:
        await legacy.close()

@pytest.mark.asyncio
async def test_v4b_semantic_search_identified_precutoff_and_legacy_projection(tmp_path, monkeypatch):
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.lancedb_provider import LanceDBProvider
    from memory_server.router.embedding_router import (
        OWNER_SCOPED_PROJECTION_ERROR,
        EmbeddingRouter,
    )
    from memory_server.router.rules import RoutingRule, RoutingRuleSet
    from memory_server.transports import mcp_stdio

    class Embedder:
        def __init__(self):
            self.queries = []

        def embed(self, query):
            self.queries.append(query)
            return [1.0, 0.0]

    class Handle:
        def __init__(self, value):
            self._value = value

        async def result(self):
            return self._value

    async def native(function, *args, kind):
        return Handle(function(*args))

    provider = LanceDBProvider(db_path=str(tmp_path / "lanes"), table="memories", vector_size=2)
    try:
        await provider.upsert_batch([
            {"id": "distractor-b", "vector": [1.0, 0.0], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "caller-a", "vector": [0.8, 0.6], "payload": _fact_payload(owner="direct:desk-a")},
            {"id": "common", "vector": [0.7, 0.7], "payload": _fact_payload(owner="all")},
            {"id": "unclassified", "vector": [0.75, 0.66], "payload": _fact_payload(owner="~unclassified")},
        ])
        rules = RoutingRuleSet()
        rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
        embedder = Embedder()
        router = EmbeddingRouter(
            vector_provider=provider, embedder=embedder, rules=rules, collection="memories",
        )

        scoped_rule = await router.route("which port", top_k=1, owner_scope="direct:desk-a")
        assert scoped_rule == {
            "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        }
        assert embedder.queries == []
        scoped_semantic = await router.search("v4b", top_k=1, owner_scope="direct:desk-a")
        assert [r["id"] for r in scoped_semantic] == ["caller-a"]
        assert "owner" not in scoped_semantic[0]["payload"]
        assert embedder.queries == ["v4b"]
        scoped_route = await router.route("v4b", top_k=10, owner_scope="direct:desk-a")
        assert {r["id"] for r in scoped_route["semantic_results"]} == {"caller-a", "common"}
        assert scoped_route["total"] == 2
        outcome = await router.search_outcome(
            "v4b", top_k=10, score_threshold=0.0, native=native, owner_scope="direct:desk-a",
        )
        assert outcome.state == "ok"
        assert {row["id"] for row in outcome.results} == {"caller-a", "common"}
        assert all("owner" not in row["payload"] for row in outcome.results)
        unscoped = await router.search("v4b", top_k=10, owner_scope=None)
        assert {r["id"] for r in unscoped} == {
            "distractor-b", "caller-a", "common", "unclassified",
        }

        calls = []

        class Uncapable:
            async def search(self, **kwargs):
                calls.append("search")
                raise AssertionError("backend called")

        class ExplodingRules:
            def evaluate(self, query):
                calls.append("rules")
                raise AssertionError("rules called")

        class ExplodingEmbedder:
            def embed(self, query):
                calls.append("embed")
                raise AssertionError("embed called")

        bad = EmbeddingRouter(
            vector_provider=Uncapable(), embedder=ExplodingEmbedder(), rules=ExplodingRules(),
        )
        for call in (
            lambda: bad.route("v4b", owner_scope="direct:desk-a"),
            lambda: bad.search("v4b", owner_scope="direct:desk-a"),
            lambda: bad.search_outcome(
                "v4b", top_k=3, score_threshold=0.0, native=native, owner_scope="direct:desk-a",
            ),
        ):
            with pytest.raises(RuntimeError) as caught:
                await call()
            assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
        assert calls == []

        class Runtime:
            def admit(self):
                return "token"

            def release_admitted(self, token):
                assert token == "token"

        composition = SimpleNamespace(runtime=Runtime(), app=SimpleNamespace())

        async def get_provider():
            return object()

        async def load_retired(_provider):
            return set()

        async def get_router():
            return router

        async def bad_router():
            return bad

        monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
        monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
        monkeypatch.setattr(mcp_stdio, "load_retired", load_retired)
        monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
        identity = DirectCallerIdentity("direct:desk-a")
        token = mcp_stdio._request_identity.set(identity)
        try:
            tool_payload = json.loads(await mcp_stdio.semantic_search_tool(query="v4b", top_k=10))
        finally:
            mcp_stdio._request_identity.reset(token)
        assert {row["id"] for row in tool_payload["semantic_results"]} == {"caller-a", "common"}
        assert tool_payload["total"] == 2
        assert all("owner" not in row["payload"] for row in tool_payload["semantic_results"])

        monkeypatch.setattr(mcp_stdio, "_get_router", bad_router)
        token = mcp_stdio._request_identity.set(identity)
        try:
            tool_error = json.loads(await mcp_stdio.semantic_search_tool(query="v4b"))
        finally:
            mcp_stdio._request_identity.reset(token)
        assert tool_error == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": OWNER_SCOPED_PROJECTION_ERROR,
            "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
        }
    finally:
        await provider.close()

@pytest.mark.asyncio
async def test_v4b_outbox_worker_stamps_current_owner(tmp_path):
    import storage.models  # noqa: F401  register canonical tables with Base.metadata
    from sqlalchemy import text
    from storage.outbox import OutboxRepository
    from storage.outbox_worker import OutboxWorker

    from memory_server.providers.embedding_provider import MockEmbeddingProvider

    class CaptureQdrant:
        def __init__(self):
            self.upserts = []
            self.batches = []

        async def upsert(self, **kwargs):
            self.upserts.append((kwargs["point_id"], dict(kwargs["payload"])))
            return True

        async def upsert_batch(self, points):
            self.batches.append([(p["id"], dict(p["payload"])) for p in points])
            return True

    qdrant = CaptureQdrant()
    worker = OutboxWorker(
        db_url=f"sqlite+aiosqlite:///{tmp_path / 'outbox-v4b.db'}",
        qdrant=qdrant,
        embedder=MockEmbeddingProvider(vector_size=4),
        graph_router=None,
        max_retries=1,
        fact_batch_chunk_size=32,
    )
    await worker.initialize()
    try:
        fact_sql = (
            "INSERT INTO facts (id, subject, predicate, object, dedup_key, confidence, source, "
            "creator, created_at, updated_at, verification_status, lifecycle_state, version, "
            "owner, creator_kind) VALUES (:id, 'S', 'P', 'O', :id, 1.0, 'test', 'system', "
            "'2026-01-01 00:00:00.000000', '2026-01-01 00:00:00.000000', 'verified', 'active', "
            "'0.1.0', :owner, :kind)"
        )
        belief_sql = (
            "INSERT INTO beliefs (id, proposition, confidence, source, creator, source_ids, tags, "
            "created_at, updated_at, last_reinforced_at, version, verification_status, "
            "lifecycle_state, owner, creator_kind) VALUES (:id, 'B', 0.8, 'test', 'system', "
            "'[]', '[]', '2026-01-01 00:00:00.000000', '2026-01-01 00:00:00.000000', "
            "'2026-01-01 00:00:00.000000', 1, 'verified', 'active', :owner, :kind)"
        )
        async with worker._session_factory() as session:
            for rid, owner, kind in (
                ("f-common", None, "legacy_label"),
                ("f-a", "direct:desk-a", "known_identity"),
                ("f-unclassified", None, "unclassified"),
            ):
                await session.execute(text(fact_sql), {"id": rid, "owner": owner, "kind": kind})
            for rid, owner, kind in (
                ("b-common", None, "legacy_label"),
                ("b-a", "direct:desk-a", "known_identity"),
            ):
                await session.execute(text(belief_sql), {"id": rid, "owner": owner, "kind": kind})
            await session.commit()

        async with worker._session_factory() as session:
            repo = OutboxRepository(session)
            for rid, subj in (
                ("f-common", "S1"), ("f-a", "S2"), ("f-unclassified", "S3"), ("f-missing", "S4"),
            ):
                await repo.add_entry(
                    "fact", rid, "index_fact",
                    {"subject": subj, "predicate": "P", "object": "O", "source": "src"},
                )
            for rid, prop in (
                ("b-common", "B1"), ("b-a", "B2"), ("b-missing", "B3"),
            ):
                await repo.add_entry(
                    "belief", rid, "index_belief",
                    {"proposition": prop, "confidence": 0.5, "tags": []},
                )
            await session.commit()

        assert await worker.process_all_pending() == {"processed": 7, "failed": 0}
        by_subject = {
            payload["subject"]: payload for _, payload in qdrant.upserts
            if "subject" in payload
        }
        by_prop = {
            payload["proposition"]: payload for _, payload in qdrant.upserts
            if "proposition" in payload
        }
        assert by_subject["S1"]["owner"] == "all"
        assert by_subject["S2"]["owner"] == "direct:desk-a"
        assert by_subject["S3"]["owner"] == "~unclassified"
        assert "owner" not in by_subject["S4"]
        assert by_prop["B1"]["owner"] == "all"
        assert by_prop["B2"]["owner"] == "direct:desk-a"
        assert "owner" not in by_prop["B3"]
        assert set(by_subject["S1"]) == set(_fact_payload()) | {"owner"}
        assert set(by_subject["S4"]) == set(_fact_payload())

        async with worker._session_factory() as session:
            originals = (await session.execute(text("SELECT payload_json FROM outbox_entries"))).scalars().all()
        assert all("owner" not in json.loads(raw) for raw in originals)

        qdrant.upserts.clear()
        qdrant.batches.clear()
        async with worker._session_factory() as session:
            repo = OutboxRepository(session)
            for rid, subj in (
                ("f-a", "Batch-A"), ("f-common", "Batch-C"), ("f-missing", "Batch-M"),
            ):
                await repo.add_entry(
                    "fact", rid, "index_fact",
                    {"subject": subj, "predicate": "P", "object": "O", "source": "src"},
                )
            await session.commit()
        assert await worker._poll_once() == 3
        assert len(qdrant.batches) == 1
        batch_by_subject = {payload["subject"]: payload for _, payload in qdrant.batches[0]}
        assert batch_by_subject["Batch-A"]["owner"] == "direct:desk-a"
        assert batch_by_subject["Batch-C"]["owner"] == "all"
        assert "owner" not in batch_by_subject["Batch-M"]
    finally:
        await worker.close()

def _write_v4b_snapshot(path: Path) -> None:
    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE alembic_version (version_num TEXT);
        CREATE TABLE facts (id TEXT PRIMARY KEY, subject TEXT, predicate TEXT, object TEXT,
            source TEXT, lifecycle_state TEXT, owner TEXT, creator_kind TEXT);
        CREATE TABLE beliefs (id TEXT PRIMARY KEY, proposition TEXT, confidence REAL,
            source TEXT, tags TEXT, lifecycle_state TEXT, owner TEXT, creator_kind TEXT);
        CREATE TABLE decisions (id TEXT PRIMARY KEY, choice TEXT, reason TEXT, context TEXT,
            lifecycle_state TEXT);
        CREATE TABLE skills (id TEXT PRIMARY KEY, purpose TEXT, steps TEXT, lifecycle_state TEXT);
        CREATE TABLE outbox_entries (id TEXT PRIMARY KEY, status TEXT, created_at TEXT);
        INSERT INTO alembic_version VALUES ('0012');
        INSERT INTO facts VALUES ('f1', 'Widget', 'uses', 'Caddy', 's', 'active', 'direct:desk-a', 'known_identity');
        INSERT INTO facts VALUES ('f2', 'Common', 'uses', 'Thing', 's', 'active', NULL, 'legacy_label');
        INSERT INTO beliefs VALUES ('b1', 'Sky is blue', 0.8, 's', '["tag"]', 'active', NULL, 'legacy_label');
        INSERT INTO outbox_entries VALUES ('o1', 'pending', '2026-01-01T00:00:00Z');
    """)
    connection.commit()
    connection.close()


@pytest.mark.asyncio
async def test_v4b_rebuild_stage_writes_owner_schema_and_payload(tmp_path):
    import lancedb
    import pyarrow as pa

    from memory_server import projection_rebuild
    from memory_server.projection_rebuild import map_projection_record
    from memory_server.providers.lancedb_provider import LanceDBProvider

    db_path = tmp_path / "snapshot.db"
    _write_v4b_snapshot(db_path)
    url = f"sqlite+aiosqlite:///{db_path}"
    records = [
        record async for record in projection_rebuild.iter_canonical_projection_records(url, batch_size=2)
    ]

    class Embedder:
        def embed_batch(self, texts):
            return [[1.0, 0.0] for _ in texts]

    staged = tmp_path / "staged"
    staged.mkdir()
    vector_path = staged / "lancedb"
    graph_path = staged / "graph.json"
    await projection_rebuild.rebuild_projections(
        url,
        staging_vector_path=vector_path,
        staging_graph_path=graph_path,
        embedder=Embedder(),
        vector_size=2,
        batch_size=2,
        embedding_plan_digest=projection_rebuild.embedding_plan_digest(records),
    )
    table = lancedb.connect(str(vector_path)).open_table("memories")
    assert table.schema.names == ["id", "vector", "_metadata", "owner"]
    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    for record in records:
        if record.record_type not in {"fact", "belief"}:
            continue
        mapped = map_projection_record(record)
        assert json.loads(rows[mapped.point_id]["_metadata"]) == dict(mapped.payload)
        assert rows[mapped.point_id]["owner"] == mapped.payload["owner"]
    assert rows[str(uuid5(NAMESPACE_DNS, "fact:f1"))]["owner"] == "direct:desk-a"
    assert rows[str(uuid5(NAMESPACE_DNS, "fact:f2"))]["owner"] == "all"

    owned_root = tmp_path / "owned"
    owned_root.mkdir()
    projection_rebuild._owned_stage(
        owned_root, records, frozenset({"vector"}), Embedder(), 2, time.monotonic() + 30,
    )
    owned_table = lancedb.connect(str(owned_root / "vector")).open_table("memories")
    assert owned_table.schema.names == ["id", "vector", "_metadata", "owner"]
    owned_rows = {row["id"]: row for row in owned_table.to_arrow().to_pylist()}
    assert all(
        row["owner"] == json.loads(row["_metadata"])["owner"] for row in owned_rows.values()
    )
    assert projection_rebuild._owned_vector_read(
        owned_root / "vector", records, 2, time.monotonic() + 30,
    ) > 0

    legacy_dir = tmp_path / "legacy"
    (legacy_dir / "vector").mkdir(parents=True)
    lancedb.connect(str(legacy_dir / "vector")).create_table("memories", schema=pa.schema([
        ("id", pa.string()), ("vector", pa.list_(pa.float32(), 2)), ("_metadata", pa.string()),
    ]))
    with pytest.raises(projection_rebuild.MaintenanceError) as caught:
        projection_rebuild._owned_vector_read(
            legacy_dir / "vector", records, 2, time.monotonic() + 30,
        )
    assert caught.value.code == "E_VECTOR_BACKEND"
    legacy_provider = LanceDBProvider(db_path=str(legacy_dir / "vector"), table="memories", vector_size=2)
    try:
        assert await legacy_provider.supports_owner_filter() is False
    finally:
        await legacy_provider.close()


@pytest.mark.asyncio
async def test_v4b_qdrant_owner_capability_and_filter_or_fail_closed():
    pytest.importorskip("qdrant_client")
    from qdrant_client.http import models as qmodels

    from memory_server.providers.qdrant_provider import QdrantProvider
    from memory_server.router.embedding_router import (
        OWNER_SCOPED_PROJECTION_ERROR,
        EmbeddingRouter,
    )

    provider = QdrantProvider(location=":memory:", prefer_grpc=False, vector_size=4)
    try:
        assert await provider.supports_owner_filter("memories") is True
        assert await provider.create_collection("v4b_owner") is True
        assert await provider.supports_owner_filter("v4b_owner") is True
        assert await provider.supports_owner_filter("missing_collection") is False
        points = [
            {
                "id": str(uuid4()), "vector": [1.0, 0.0, 0.0, 0.0],
                "payload": _fact_payload(subject="other", owner="direct:desk-b"),
            },
            {
                "id": str(uuid4()), "vector": [0.8, 0.6, 0.0, 0.0],
                "payload": _fact_payload(subject="caller", owner="direct:desk-a"),
            },
            {
                "id": str(uuid4()), "vector": [0.7, 0.7, 0.0, 0.0],
                "payload": _fact_payload(subject="common", owner="all"),
            },
            {
                "id": str(uuid4()), "vector": [0.9, 0.1, 0.0, 0.0],
                "payload": _fact_payload(subject="unclassified", owner="~unclassified"),
            },
        ]
        assert await provider.upsert_batch(points, collection="v4b_owner")
        filt = {"should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": "direct:desk-a"}},
        ]}
        results = await provider.search(
            collection="v4b_owner", vector=[1.0, 0.0, 0.0, 0.0], limit=10, filter_=filt,
        )
        assert {row["payload"]["subject"] for row in results} == {"caller", "common"}
        assert all("owner" not in row["payload"] for row in results)
        scrolled = await provider.scroll(collection="v4b_owner", limit=10)
        assert all("owner" not in row["payload"] for row in scrolled)

        provider._client.create_collection(
            "v4b_legacy",
            vectors_config=qmodels.VectorParams(size=4, distance=qmodels.Distance.COSINE),
        )
        assert await provider.supports_owner_filter("v4b_legacy") is False

        class Embedder:
            def embed(self, query):
                return [1.0, 0.0, 0.0, 0.0]

        router = EmbeddingRouter(
            vector_provider=provider, embedder=Embedder(), collection="v4b_legacy",
        )
        with pytest.raises(RuntimeError) as caught:
            await router.search("v4b", owner_scope="direct:desk-a")
        assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    finally:
        await provider.close()

def _sha256(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.asyncio
async def test_v4b_deferred_surfaces_and_head_0012_unchanged(monkeypatch):
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.native import schema_v1
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.transports import mcp_stdio

    root = Path(__file__).resolve().parents[1]
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})
    assert ScriptDirectory.from_config(Config(str(root / "alembic.ini"))).get_heads() == ["0012"]
    assert sorted(path.name for path in (root / "alembic/versions").glob("*.py"))[-1] == (
        "0012_pending_conflicts.py"
    )
    assert not any((root / "alembic/versions").glob("0013*.py"))
    assert _sha256(root / "tests/fixtures/runtime_contracts.json") == (
        "2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b"
    )
    for name, expected in (
        ("route.schema.json", "7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508"),
        ("semantic_search.schema.json", "c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc"),
        ("graph_search.schema.json", "afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86"),
    ):
        assert _sha256(root / "contracts" / name) == expected
    assert schema_v1.schema_hash() == (
        "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    )
    artifact = root / "plugin-dist" / "memory_server_proxy"
    assert _sha256(artifact / "schema_v1.json") == (
        "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d"
    )
    assert _sha256(artifact / "system_prompt.txt") == (
        "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539"
    )

    class Rules:
        def evaluate(self, query):
            raise AssertionError("rules called")

    class Embedder:
        def embed(self, query):
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            raise AssertionError("vector called")

    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(), graph=SimpleGraph(),
    )
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("v4b", top_k=3, owner_scope="direct:desk-a")
    assert str(caught.value) == "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"

    class Runtime:
        def admit(self):
            return "token"

        def release_admitted(self, token):
            pass

    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise",
        lambda: SimpleNamespace(runtime=Runtime(), app=None),
    )
    token = mcp_stdio._request_identity.set(DirectCallerIdentity("direct:desk-a"))
    try:
        payload = json.loads(await mcp_stdio.graph_search_tool(query="v4b"))
    finally:
        mcp_stdio._request_identity.reset(token)
    assert payload == {
        "error": "E_PROJECTION_UNAVAILABLE",
        "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
        "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
    }
