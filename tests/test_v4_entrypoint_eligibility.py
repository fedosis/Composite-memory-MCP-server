"""V4A: fail-closed owner eligibility for direct route/semantic_search/graph_search."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest


def _fake_composition(app=None):
    class Runtime:
        def __init__(self):
            self.admitted = 0
            self.released = 0

        def admit(self):
            self.admitted += 1
            return "token"

        def release_admitted(self, token):
            assert token == "token"
            self.released += 1

    return SimpleNamespace(runtime=Runtime(), app=app)


@pytest.mark.asyncio
async def test_v4_route_semantic_graph_identified_default_fails_closed(monkeypatch):
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.transports import mcp_stdio

    calls = []

    class Rules:
        def evaluate(self, query):
            calls.append(("rules", query))
            raise AssertionError("rules evaluated")

    class Embedder:
        def embed(self, query):
            calls.append(("embed", query))
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            calls.append(("vector", kwargs))
            raise AssertionError("vector called")

    class FTS:
        async def search_facts(self, **kwargs):
            calls.append(("fts", kwargs))
            raise AssertionError("fts called")

    embedding = EmbeddingRouter(vector_provider=Vector(), embedder=Embedder(), rules=Rules())
    graph_router = GraphRouter(graph=SimpleGraph())

    def explode_graph(*args, **kwargs):
        calls.append(("graph", args, kwargs))
        raise AssertionError("graph called")

    graph_router.query_bounded = explode_graph
    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
        graph=SimpleGraph(), fts_provider=FTS(),
    )
    hybrid._graph_router = graph_router

    async def fail_provider():
        calls.append(("provider",))
        raise AssertionError("provider queried")

    async def get_router():
        return embedding

    async def get_hybrid():
        return hybrid

    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: _fake_composition(app=None))
    monkeypatch.setattr(mcp_stdio, "_get_provider", fail_provider)
    monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
    monkeypatch.setattr(mcp_stdio, "_get_hybrid_router", get_hybrid)

    from memory_server.runtime.errors import RuntimeNotReadyError

    identity = DirectCallerIdentity("direct:desk-a")
    token = mcp_stdio._request_identity.set(identity)
    try:
        semantic = json.loads(await mcp_stdio.semantic_search_tool(query="v4 alpha"))
        route = json.loads(await mcp_stdio.route_tool(query="v4 alpha", top_k=3))
        with pytest.raises(RuntimeNotReadyError):
            await mcp_stdio.graph_search_tool(query="v4 alpha")
    finally:
        mcp_stdio._request_identity.reset(token)

    assert calls == []
    for payload, message in (
        (semantic, "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"),
        (route, "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"),
    ):
        assert payload == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": message,
            "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
        }
        assert "direct:desk-a" not in payload["message"]
        assert not {"semantic_results", "nodes", "edges", "paths"} & set(payload)

    from memory_server.application.graph_service import GraphService
    from memory_server.router.graph_router import GraphRouter

    legacy_graph = SimpleGraph()
    legacy_graph.add_node(id="alpha", type="fact", name="alpha")

    async def legacy_graph_router():
        return GraphRouter(graph=legacy_graph)

    incapable_app = SimpleNamespace(graph=GraphService(legacy_graph_router))
    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise", lambda: _fake_composition(app=incapable_app)
    )
    token = mcp_stdio._request_identity.set(identity)
    try:
        graph_payload = json.loads(await mcp_stdio.graph_search_tool(query="v4 alpha"))
    finally:
        mcp_stdio._request_identity.reset(token)
    assert calls == []
    assert graph_payload == {
        "error": "E_PROJECTION_UNAVAILABLE",
        "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
        "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
    }
    assert "direct:desk-a" not in graph_payload["message"]
    assert not {"semantic_results", "nodes", "edges", "paths"} & set(graph_payload)


@pytest.mark.asyncio
async def test_v4_route_semantic_graph_all_owners_and_no_identity_unchanged(monkeypatch):
    import inspect

    from memory_server.application.contracts import DirectCallerIdentity, GraphPolicy
    from memory_server.application.graph_service import GraphService
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.router.rules import RoutingRule, RoutingRuleSet
    from memory_server.transports import mcp_stdio

    class Embedder:
        def embed(self, query):
            return [0.0]

    class SemanticVector:
        async def search(self, **kwargs):
            return [{
                "id": "vec-v4",
                "score": 0.9,
                "payload": {"subject": "V4", "predicate": "is", "object": "legacy"},
            }]

    class EmptyVector:
        async def search(self, **kwargs):
            return []

    class EmptyFTS:
        async def search_facts(self, **kwargs):
            return []

    embedding = EmbeddingRouter(
        vector_provider=SemanticVector(), embedder=Embedder(), rules=RoutingRuleSet(),
    )
    route_rules = RoutingRuleSet()
    route_rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
    hybrid = HybridRouter(
        vector_provider=EmptyVector(), embedder=Embedder(), rules=route_rules,
        graph=SimpleGraph(), fts_provider=EmptyFTS(),
    )
    graph = SimpleGraph()
    graph.add_node(id="alpha", type="fact", name="PostgreSQL stores user data")
    graph.add_node(id="beta", type="fact", name="Caddy serves static files")
    graph.add_edge(source_id="alpha", target_id="beta", relation="supports")
    graph_router = GraphRouter(graph=graph)

    async def graph_accessor():
        return graph_router

    service = GraphService(graph_accessor, policy=GraphPolicy(4))
    composition = _fake_composition(app=SimpleNamespace(graph=service))

    async def get_provider():
        return object()

    async def fake_load_retired(provider):
        return set()

    async def get_router():
        return embedding

    async def get_hybrid():
        return hybrid

    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    monkeypatch.setattr(mcp_stdio, "load_retired", fake_load_retired)
    monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
    monkeypatch.setattr(mcp_stdio, "_get_hybrid_router", get_hybrid)

    expected_semantic = {
        "semantic_results": [{
            "id": "vec-v4",
            "score": 0.9,
            "payload": {"subject": "V4", "predicate": "is", "object": "legacy"},
        }],
        "total": 1,
    }
    expected_route = {
        "stage": 1,
        "route": "rules",
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        "all_results": [],
        "ranked_results": [],
        "total": 0,
    }
    expected_graph = {
        "nodes": [
            {"id": "alpha", "name": "PostgreSQL stores user data", "type": "fact", "attributes": {}},
            {"id": "beta", "name": "Caddy serves static files", "type": "fact", "attributes": {}},
        ],
        "edges": [{
            "source_id": "alpha",
            "source_name": "PostgreSQL stores user data",
            "target_id": "beta",
            "target_name": "Caddy serves static files",
            "relation": "supports",
            "attributes": {},
        }],
        "paths": [],
    }

    legacy = (
        json.loads(await mcp_stdio.semantic_search_tool(query="v4 semantic", top_k=3)),
        json.loads(await mcp_stdio.route_tool(query="port", top_k=3)),
        json.loads(await mcp_stdio.graph_search_tool(relation_type="supports")),
    )
    assert legacy == (expected_semantic, expected_route, expected_graph)

    identity = DirectCallerIdentity("direct:desk-a")
    token = mcp_stdio._request_identity.set(identity)
    try:
        wide = (
            json.loads(await mcp_stdio.semantic_search_tool(
                query="v4 semantic", top_k=3, all_owners=True,
            )),
            json.loads(await mcp_stdio.route_tool(query="port", top_k=3, all_owners=True)),
            json.loads(await mcp_stdio.graph_search_tool(
                relation_type="supports", all_owners=True,
            )),
        )
    finally:
        mcp_stdio._request_identity.reset(token)
    assert wide == legacy
    for payload in legacy:
        text = json.dumps(payload)
        assert '"owner"' not in text and '"creator_kind"' not in text
        assert "direct:desk-a" not in text

    for name in ("semantic_search_tool", "route_tool", "graph_search_tool"):
        signature = inspect.signature(getattr(mcp_stdio, name))
        parameters = list(signature.parameters.values())
        assert parameters[-1].name == "all_owners"
        assert parameters[-1].default is False
        assert "owner" not in signature.parameters
        assert "caller_identity" not in signature.parameters


@pytest.mark.asyncio
async def test_v4_routers_reject_owner_scope_before_backends():
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.router.rules import RoutingRule, RoutingRuleSet

    calls = []

    class Rules:
        def evaluate(self, query):
            calls.append("rules")
            raise AssertionError("rules evaluated")

    class Embedder:
        def embed(self, query):
            calls.append("embed")
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            calls.append("vector")
            raise AssertionError("vector called")

    class FTS:
        async def search_facts(self, **kwargs):
            calls.append("fts")
            raise AssertionError("fts called")

    def explode_native(*args, **kwargs):
        calls.append("native")
        raise AssertionError("native called")

    semantic_message = "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"
    embedding = EmbeddingRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
    )
    for call in (
        lambda: embedding.route("v4", owner_scope="direct:desk-a"),
        lambda: embedding.search("v4", owner_scope="direct:desk-a"),
        lambda: embedding.search_outcome(
            "v4", top_k=3, score_threshold=0.0, native=explode_native,
            owner_scope="direct:desk-a",
        ),
    ):
        with pytest.raises(RuntimeError) as caught:
            await call()
        assert str(caught.value) == semantic_message
    assert calls == []

    graph_router = GraphRouter(graph=SimpleGraph())

    def explode_graph(*args, **kwargs):
        calls.append("graph")
        raise AssertionError("graph called")

    graph_router.query_bounded = explode_graph
    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
        graph=SimpleGraph(), fts_provider=FTS(),
    )
    hybrid._graph_router = graph_router
    hybrid_message = "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("v4", top_k=3, owner_scope="direct:desk-a")
    assert str(caught.value) == hybrid_message
    with pytest.raises(RuntimeError) as caught:
        await hybrid._search_all("v4", 3, 0.0, owner_scope="direct:desk-a")
    assert str(caught.value) == hybrid_message
    assert calls == []

    class GoodEmbedder:
        def embed(self, query):
            return [0.0]

    class EmptyVector:
        async def search(self, **kwargs):
            return []

    class EmptyFTS:
        async def search_facts(self, **kwargs):
            return []

    rules = RoutingRuleSet()
    rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
    expected_rule = {
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
    }
    benign_embedding = EmbeddingRouter(
        vector_provider=EmptyVector(), embedder=GoodEmbedder(), rules=rules,
    )
    assert await benign_embedding.route("port") == expected_rule
    assert await benign_embedding.route("port", owner_scope=None) == expected_rule
    assert await benign_embedding.search("v4", owner_scope=None) == []

    benign_hybrid = HybridRouter(
        vector_provider=EmptyVector(), embedder=GoodEmbedder(), rules=rules,
        graph=SimpleGraph(), fts_provider=EmptyFTS(),
    )
    expected_route = {
        "stage": 1,
        "route": "rules",
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        "all_results": [],
        "ranked_results": [],
        "total": 0,
    }
    assert await benign_hybrid.route("port", top_k=3) == expected_route
    assert await benign_hybrid.route("port", top_k=3, owner_scope=None) == expected_route
    assert await benign_hybrid._search_all("v4", 3, 0.0, owner_scope=None) == ([], False)


@pytest.mark.asyncio
async def test_v4_tool_schemas_all_owners_and_native_proxy_unchanged():
    import hashlib

    from memory_server.native import gen_schema, schema_v1
    from memory_server.transports import mcp_stdio

    root = Path(__file__).resolve().parents[1]
    names = ("route", "semantic_search", "graph_search")
    owners = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
    forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
    expected_contract_prop = {
        "type": "boolean",
        "description": "Return rows from every owner partition (explicit all-owners read); default false",
        "default": False,
    }
    for name in names:
        data = json.loads((root / "contracts" / f"{name}.schema.json").read_text(encoding="utf-8"))
        props = data["input"]["properties"]
        assert props["all_owners"] == expected_contract_prop
        assert data["input"]["additionalProperties"] is False
        assert forbidden.isdisjoint(props)

    contracts = {}
    for path in sorted((root / "contracts").glob("*.schema.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        tool = (data.get("tool") or {}).get("name")
        if tool:
            contracts[tool] = set(data.get("input", {}).get("properties", {}))
    assert {name for name, props in contracts.items() if "all_owners" in props} == owners

    live = {tool.name: tool.inputSchema for tool in await mcp_stdio.mcp.list_tools()}
    assert {name for name, schema in live.items() if "all_owners" in schema.get("properties", {})} == owners
    live_prop = {"default": False, "title": "All Owners", "type": "boolean"}
    for name in names:
        assert live[name]["properties"]["all_owners"] == live_prop
    for name, schema in live.items():
        assert forbidden.isdisjoint(schema.get("properties", {})), name

    assert len(schema_v1.TOOL_NAMES) == 15
    assert schema_v1.schema_hash() == "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    artifact = root / "plugin-dist" / "memory_server_proxy"
    schema_bytes = (artifact / "schema_v1.json").read_bytes()
    prompt_bytes = (artifact / "system_prompt.txt").read_bytes()
    assert hashlib.sha256(schema_bytes).hexdigest() == (
        "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d"
    )
    assert hashlib.sha256(prompt_bytes).hexdigest() == (
        "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539"
    )
    assert schema_bytes.decode("utf-8") == gen_schema.render_schema_json()
    assert prompt_bytes.decode("utf-8") == gen_schema.render_system_prompt()
    native = {schema["name"]: schema for schema in schema_v1.tool_schemas()}
    for name in names:
        props = native[name]["parameters"]["properties"]
        assert "all_owners" not in props
        assert forbidden.isdisjoint(props)


@pytest.mark.asyncio
async def test_v4_deferred_surfaces_not_widened_and_explicit_errors_preserved(monkeypatch):
    import inspect

    from memory_server.application.gateway_retrieval import mask_context_package
    from memory_server.application.remote_beliefs import validate_read_command
    from memory_server.application.retrieval_candidates import resolve_graph, resolve_semantic
    from memory_server.gateway_contracts import dto as d
    from memory_server.models import Belief
    from memory_server.plugins.hermes.provider import HermesProvider
    from memory_server.transports import mcp_stdio
    from memory_server.transports.http.errors import HttpError

    def list_command(tags):
        payload = d.BeliefListQuery(
            cursor=None, proposition=None, source=None, creator=None, source_id=None, tags=tags,
        )
        return d.COMMAND_TYPES["beliefs.list"](
            operation="beliefs.list", profile_id="alpha", path_ids={}, payload=payload,
        )

    good = list_command([])
    assert validate_read_command(good) == good
    with pytest.raises(HttpError) as caught:
        validate_read_command(list_command(["prod"]))
    assert caught.value.code == "E_PERMISSION_DENIED"

    with pytest.raises(ValueError):
        mask_context_package({"facts": [], "decisions": [], "total": 0, "owner": "direct:desk-a"})
    assert mask_context_package({"facts": [], "decisions": [], "total": 0}) == {
        "facts": [], "decisions": [], "total": 0,
    }

    class Retrieval:
        async def get_context(self, command):
            return {"facts": [], "decisions": [], "total": 0}

    class Provider:
        async def search_beliefs(self, **kwargs):
            return []

    async def get_provider():
        return Provider()

    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise",
        lambda: _fake_composition(app=SimpleNamespace(retrieval=Retrieval())),
    )
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    context = json.loads(await mcp_stdio.get_context_tool(task="v4 shape"))
    beliefs = json.loads(await mcp_stdio.get_belief_tool(proposition="v4 shape"))
    assert set(context) == {"facts", "decisions", "total"}
    assert set(beliefs) == {"total", "beliefs", "query"}
    assert set(beliefs["query"]) == {
        "proposition", "lifecycle_state", "min_confidence", "tags",
        "source", "creator", "source_id", "limit",
    }

    for function in (resolve_semantic, resolve_graph):
        signature = inspect.signature(function)
        assert "owner_scope" in signature.parameters
        parameter = signature.parameters["owner_scope"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
        assert parameter.default is None
    assert await resolve_semantic(
        None, None, None, {}, limit=3, include_inactive=False, eligible=lambda state, conf: True,
    ) == []
    assert await resolve_graph(
        None, None, None, {}, limit=3, include_inactive=False, eligible=lambda state, conf: True,
    ) == []

    calls = []

    class NativeProvider:
        async def search_beliefs(self, **kwargs):
            calls.append(kwargs)
            return [Belief(proposition="v4 native", tags=["canonical-prod"], confidence=0.8)]

    provider = HermesProvider()
    provider._provider = NativeProvider()
    raw = json.loads(await provider._handle_get_belief(tags='["raw-prod"]'))
    assert calls[0]["tags"] == ["raw-prod"]
    assert "owner_scope" not in calls[0] and "all_owners" not in calls[0]
    assert raw["beliefs"][0]["tags"] == ["canonical-prod"]


def test_v4_head_0012_migration_delta():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration

    root = Path(__file__).resolve().parents[1]
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0014"})
    graph = ScriptDirectory.from_config(Config(str(root / "alembic.ini")))
    assert graph.get_heads() == ["0014"]
    assert sorted(path.name for path in (root / "alembic/versions").glob("*.py")) == [
        "0001_initial.py",
        "0002_add_fts5.py",
        "0003_add_beliefs.py",
        "0004_add_claim_relations.py",
        "0005_pr3_single_head.py",
        "0006_slice01a_read_indexes.py",
        "0007_s09_relation_read_indexes.py",
        "0008_owner_identity.py",
        "0009_owner_fact_dedup.py",
        "0010_owner_decision_dedup.py",
        "0011_canonical_tags.py",
        "0012_pending_conflicts.py",
        "0013_fact_decision_tags.py",
        "0014_admin_audit.py",
    ]
    assert sorted(path.name for path in (root / "migrations/versions").glob("*.py")) == [
        "5d4e3c2b1a0f_add_outbox_entries_table.py",
        "6a7b8c9d0e1f_add_decision_unique_constraint.py",
        "70e6afc8d15d_initial_schema.py",
        "7a1b2c3d4e5f_canonical_decision_context.py",
        "b2f3a4c5d6e7_add_fact_dedup_key.py",
    ]
    allowed = {"alembic/versions/0014_admin_audit.py"}
    for args in (
        ["git", "diff", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "diff", "--cached", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "ls-files", "--others", "--exclude-standard", "--", "alembic/versions", "migrations/versions"],
    ):
        changed = set(subprocess.check_output(args, cwd=root, text=True).strip().splitlines())
        assert changed <= allowed
