"""V4B2a: graph ownership, identified route/graph_search, get_context secondary lanes."""

from __future__ import annotations

import hashlib
import json
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest


def _rec(kind, rid, op, **payload):
    from memory_server.projection_rebuild import CanonicalProjectionRecord

    base = {"lifecycle_state": "active"}
    base.update(payload)
    return CanonicalProjectionRecord(kind, rid, op, base)


def _owned_graph():
    from memory_server.providers.graph_provider import SimpleGraph

    g = SimpleGraph()
    g.add_node("caller1", "entity", "CallerOne", {"owners": ["direct:desk-a"]})
    g.add_node("caller2", "entity", "CallerTwo", {"owners": ["direct:desk-a"]})
    g.add_node("common", "entity", "Common", {"owners": ["all"]})
    g.add_node("secret", "entity", "Secret", {"owners": ["direct:desk-b"]})
    g.add_edge("caller1", "common", "links", {"owners": ["direct:desk-a"]})
    g.add_edge("common", "caller2", "links", {"owners": ["all"]})
    g.add_edge("caller1", "secret", "links", {"owners": ["direct:desk-b"]})
    g.add_edge("common", "caller2", "claim", {"owners": ["~unclassified"]})
    return g


def _mapping_records():
    return [
        _rec(
            "fact", "f-all", "index_fact",
            subject="Widget", predicate="uses", object="Caddy",
            owner=None, creator_kind="legacy_label",
        ),
        _rec(
            "fact", "f-a", "index_fact",
            subject="Widget", predicate="uses", object="Caddy",
            owner="direct:desk-a", creator_kind="known_identity",
        ),
        _rec(
            "fact", "f-b", "index_fact",
            subject="API", predicate="runs_on", object="Docker",
            owner="direct:desk-b", creator_kind="known_identity",
        ),
        _rec(
            "fact", "f-b2", "index_fact",
            subject="API", predicate="runs_on", object="Docker",
            owner="direct:desk-a", creator_kind="known_identity",
        ),
        _rec(
            "fact", "f-un", "index_fact",
            subject="Unk", predicate="uses", object="Widget",
            owner=None, creator_kind="unclassified",
        ),
        _rec(
            "decision", "d-a", "index_decision",
            choice="Pick Caddy", reason="safe", context="API",
            owner="direct:desk-a", creator_kind="known_identity",
        ),
        _rec(
            "skill", "s1", "index_skill",
            purpose="Deploy Docker", steps=["pull"],
        ),
    ]


def _no_owner_fields(obj):
    if isinstance(obj, dict):
        if {"owner", "owners"} & set(obj):
            return False
        return all(_no_owner_fields(value) for value in obj.values())
    if isinstance(obj, (list, tuple)):
        return all(_no_owner_fields(value) for value in obj)
    return True


def test_v4b2_graph_owner_mapping_dedup_and_digests():
    from memory_server.projection_rebuild import (
        build_shared_projection_graph,
        expected_graph_digests,
        expected_projection,
        graph_id_digests,
    )

    records = _mapping_records()
    graph = build_shared_projection_graph(records)

    assert graph.supports_owner_filter() is True
    assert set(graph.to_dict()) == {"nodes", "edges"}
    expected_nodes = {
        "widget": ["all", "direct:desk-a", "~unclassified"],
        "caddy": ["all", "direct:desk-a"],
        "api": ["direct:desk-a", "direct:desk-b"],
        "docker": ["direct:desk-a", "direct:desk-b"],
        "unk": ["~unclassified"],
        "skill-deploy-docker": ["~unclassified"],
        "decision-pick-caddy": ["direct:desk-a"],
    }
    for node_id, owners in expected_nodes.items():
        assert graph.get_node(node_id).attributes["owners"] == owners

    edges = {
        f"{edge.source_id}|{edge.target_id}|{edge.relation}": edge.attributes["owners"]
        for targets in graph._edges.values()
        for group in targets.values()
        for edge in group
    }
    assert edges == {
        "widget|caddy|uses": ["all", "direct:desk-a"],
        "api|docker|runs_on": ["direct:desk-a", "direct:desk-b"],
        "unk|widget|uses": ["~unclassified"],
        "decision-pick-caddy|api|decides": ["direct:desk-a"],
    }
    assert graph_id_digests(graph) == expected_graph_digests(expected_projection(records))


@pytest.mark.asyncio
async def test_v4b2_legacy_mixed_capability_and_claim_edges_fail_closed():
    from memory_server.application.contracts import GraphSearchCommand
    from memory_server.application.graph_service import (
        OWNER_SCOPED_GRAPH_PROJECTION_ERROR,
        GraphService,
    )
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import (
        OWNER_SCOPED_PROJECTION_ERROR,
    )
    from memory_server.router.hybrid_router import (
        HybridRouter as Hybrid,
    )

    assert SimpleGraph().supports_owner_filter() is True

    legacy = SimpleGraph()
    legacy.add_node("l1", "entity", "L1")
    legacy.add_node("l2", "entity", "L2")
    legacy.add_edge("l1", "l2", "links")
    assert legacy.supports_owner_filter() is False

    owned = _owned_graph()
    assert owned.supports_owner_filter() is True

    def _drop_node_owner(g):
        g.get_node("caller1").attributes.pop("owners")

    def _empty_node_owner(g):
        g.get_node("caller1").attributes["owners"] = []

    def _string_node_owner(g):
        g.get_node("caller1").attributes["owners"] = "all"

    def _nonstr_node_owner(g):
        g.get_node("caller1").attributes["owners"] = ["all", 1]

    def _missing_edge_owner(g):
        g.get_edge("caller1", "common", relation="links").attributes.pop("owners")

    def _empty_edge_owner(g):
        g.get_edge("caller1", "common", relation="links").attributes["owners"] = []

    def _string_edge_owner(g):
        g.get_edge("caller1", "common", relation="links").attributes["owners"] = "all"

    for mutate in (
        _drop_node_owner,
        _empty_node_owner,
        _string_node_owner,
        _nonstr_node_owner,
        _missing_edge_owner,
        _empty_edge_owner,
        _string_edge_owner,
    ):
        graph = _owned_graph()
        mutate(graph)
        assert graph.supports_owner_filter() is False

    owned = _owned_graph()
    SimpleGraph._apply_claim_relation(
        owned, ("reconcile_claim_relation", "c", "d", "claims", True, "entity", "entity")
    )
    assert owned.get_node("c").attributes["owners"] == ["~unclassified"]
    assert owned.get_node("d").attributes["owners"] == ["~unclassified"]
    claim_edge = owned.get_edge("c", "d", relation="claims")
    assert claim_edge.attributes["owners"] == ["~unclassified"]
    assert owned.supports_owner_filter() is True
    assert owned.search_by_relation("claims", owner_scope="direct:desk-a") == []
    assert len(owned.search_by_relation("claims")) == 1
    assert owned.search_by_relation("claims", owner_scope="direct:desk-b") == []

    async def legacy_router():
        return GraphRouter(graph=legacy)

    service = GraphService(legacy_router)
    with pytest.raises(RuntimeError) as caught:
        await service.search(GraphSearchCommand(query="A"), owner_scope="direct:desk-a")
    assert str(caught.value) == OWNER_SCOPED_GRAPH_PROJECTION_ERROR

    async def owned_router():
        return GraphRouter(graph=_owned_graph())

    result = await GraphService(owned_router).search(
        GraphSearchCommand(query="CallerOne"), owner_scope="direct:desk-a"
    )
    payload = json.dumps(result)
    assert "CallerOne" in payload and "Common" in payload
    assert "secret" not in payload.lower()
    assert "owners" not in payload

    calls = []

    class Vector:
        async def supports_owner_filter(self, collection):
            return True

        async def search(self, **kwargs):
            calls.append("vector")
            raise AssertionError("vector reached")

    class FTS:
        async def search_facts(self, text, limit, *, owner_scope=None):
            calls.append("fts")
            raise AssertionError("fts reached")

    class Rules:
        def evaluate(self, query):
            calls.append("rules")
            raise AssertionError("rules reached")

    class Embedder:
        def embed(self, query):
            calls.append("embed")
            raise AssertionError("embed reached")

    hybrid = Hybrid(
        vector_provider=Vector(),
        embedder=Embedder(),
        rules=Rules(),
        graph=legacy,
        fts_provider=FTS(),
    )
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("x", owner_scope="direct:desk-a")
    assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    assert calls == []


@pytest.mark.asyncio
async def test_v4b2_graph_traversal_precutoff_and_visible_budget():
    from memory_server.application.contracts import GraphSearchCommand
    from memory_server.application.graph_service import GraphService
    from memory_server.providers.graph_provider import GraphBudgetExceeded, SimpleGraph
    from memory_server.router.graph_router import GraphRouter

    def _distractor_graph():
        g = SimpleGraph()
        for i in range(15):
            g.add_node(f"b{i:02d}", "entity", f"B{i:02d}", {"owners": ["direct:desk-b"]})
        for i in range(14):
            g.add_edge(f"b{i:02d}", f"b{i + 1:02d}", "links", {"owners": ["direct:desk-b"]})
        g.add_node("caller1", "entity", "CallerOne", {"owners": ["direct:desk-a"]})
        g.add_node("caller2", "entity", "CallerTwo", {"owners": ["direct:desk-a"]})
        g.add_node("common", "entity", "Common", {"owners": ["all"]})
        g.add_node("secret", "entity", "Secret", {"owners": ["direct:desk-b"]})
        g.add_edge("caller1", "common", "links", {"owners": ["direct:desk-a"]})
        g.add_edge("common", "caller2", "links", {"owners": ["all"]})
        g.add_edge("caller1", "secret", "links", {"owners": ["direct:desk-b"]})
        g.add_edge("common", "caller2", "claim", {"owners": ["~unclassified"]})
        g.add_edge("b00", "caller1", "links", {"owners": ["direct:desk-b"]})
        g.add_edge("b01", "common", "links", {"owners": ["direct:desk-b"]})
        return g

    graph = _distractor_graph()

    async def get_router():
        return GraphRouter(graph=graph)

    service = GraphService(get_router)
    scope = "direct:desk-a"

    relation_result = await service.search(
        GraphSearchCommand(relation_type="links"), owner_scope=scope
    )
    dumped = json.dumps(relation_result)
    assert "secret" not in dumped.lower()
    assert not any(f"b{i:02d}" in dumped for i in range(15))
    assert {edge["relation"] for edge in relation_result["edges"]} == {"links"}
    assert len(relation_result["edges"]) == 2
    assert "owners" not in dumped

    entity_result = await service.search(
        GraphSearchCommand(entity_id="common"), owner_scope=scope
    )
    dumped = json.dumps(entity_result)
    assert "secret" not in dumped.lower()
    assert not any(f"b{i:02d}" in dumped for i in range(15))
    node_ids = {node["id"] for node in entity_result["nodes"]}
    assert "common" in node_ids and "caller1" in node_ids and "caller2" in node_ids
    assert "owners" not in dumped

    path_result = await service.search(
        GraphSearchCommand(source_id="caller1", target_id="caller2"), owner_scope=scope
    )
    dumped = json.dumps(path_result)
    assert "secret" not in dumped.lower()
    assert not any(f"b{i:02d}" in dumped for i in range(15))
    assert path_result["paths"]
    for path in path_result["paths"]:
        assert {node["id"] for node in path} <= {"caller1", "caller2", "common"}
    assert "owners" not in dumped

    query_result = await service.search(
        GraphSearchCommand(query="CallerOne"), owner_scope=scope
    )
    dumped = json.dumps(query_result)
    assert "CallerOne" in dumped
    assert "secret" not in dumped.lower()
    assert not any(f"b{i:02d}" in dumped for i in range(15))
    assert "owners" not in dumped

    router = GraphRouter(graph=graph)
    bounded = router.query_bounded(
        "CallerOne Common",
        max_nodes=5,
        max_edges=6,
        max_pairs=3,
        max_depth=2,
        owner_scope=scope,
    )
    dumped = json.dumps(bounded)
    assert "secret" not in dumped.lower()
    assert not any(f"b{i:02d}" in dumped for i in range(15))

    overflow = _distractor_graph()
    for i in range(3):
        overflow.add_node(f"v{i}", "entity", f"Visible{i}", {"owners": ["all"]})
    with pytest.raises(GraphBudgetExceeded) as caught:
        GraphRouter(graph=overflow).query_bounded(
            "CallerOne",
            max_nodes=5,
            max_edges=6,
            max_pairs=3,
            max_depth=2,
            owner_scope=scope,
        )
    assert caught.value.dimension == "nodes"

    unscoped_relation = await service.search(GraphSearchCommand(relation_type="links"))
    assert len(unscoped_relation["edges"]) > 2
    assert "secret" in json.dumps(unscoped_relation).lower()
    unscoped_query = await service.search(GraphSearchCommand(query="CallerOne"))
    assert "secret" in json.dumps(unscoped_query).lower()


@pytest.mark.asyncio
async def test_v4b2_graph_search_route_identified_enabled(monkeypatch):
    from memory_server.application.contracts import DirectCallerIdentity, GraphSearchCommand
    from memory_server.application.graph_service import GraphService
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.router.rules import RoutingRule, RoutingRuleSet
    from memory_server.transports import mcp_stdio

    g = SimpleGraph()
    g.add_node("widget", "entity", "Widget", {"owners": ["direct:desk-a"]})
    g.add_node("shared", "entity", "Shared", {"owners": ["all"]})
    g.add_node("secret", "entity", "Secret", {"owners": ["direct:desk-b"]})
    g.add_edge("widget", "shared", "uses", {"owners": ["direct:desk-a"]})
    g.add_edge("secret", "widget", "uses", {"owners": ["direct:desk-b"]})

    class Vector:
        def __init__(self):
            self.calls = []

        async def supports_owner_filter(self, collection):
            return True

        async def search(self, **kwargs):
            self.calls.append(kwargs)
            return [
                {
                    "id": "vec-widget",
                    "score": 0.9,
                    "payload": {
                        "subject": "Widget",
                        "predicate": "uses",
                        "object": "Shared",
                        "source": "test",
                        "memory_type": "fact",
                    },
                }
            ]

    class Embedder:
        def embed(self, query):
            return [0.0]

    class FTS:
        def __init__(self):
            self.calls = []

        async def search_facts(self, text, limit, *, owner_scope=None):
            self.calls.append({"text": text, "limit": limit, "owner_scope": owner_scope})
            return []

    vector = Vector()
    fts = FTS()
    rules = RoutingRuleSet()
    rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
    hybrid = HybridRouter(
        vector_provider=vector,
        embedder=Embedder(),
        rules=rules,
        graph=g,
        fts_provider=fts,
    )

    async def get_graph_router():
        return GraphRouter(graph=g)

    service = GraphService(get_graph_router)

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

    composition = SimpleNamespace(
        runtime=Runtime(), app=SimpleNamespace(graph=service)
    )

    async def get_hybrid():
        return hybrid

    async def get_provider():
        return object()

    async def load_retired_async(provider):
        return set()

    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
    monkeypatch.setattr(mcp_stdio, "_get_hybrid_router", get_hybrid)
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    monkeypatch.setattr(mcp_stdio, "load_retired", load_retired_async)

    identity = DirectCallerIdentity("direct:desk-a")
    scope = "direct:desk-a"
    token = mcp_stdio._request_identity.set(identity)
    try:
        graph_payload = json.loads(await mcp_stdio.graph_search_tool(query="Widget"))
        route_payload = json.loads(
            await mcp_stdio.route_tool(query="Widget", top_k=3)
        )
        rule_result = await hybrid.route("port", owner_scope=scope)
    finally:
        mcp_stdio._request_identity.reset(token)

    graph_dump = json.dumps(graph_payload)
    assert "Widget" in graph_dump and "Shared" in graph_dump
    assert "Secret" not in graph_dump
    assert _no_owner_fields(graph_payload)

    route_dump = json.dumps(route_payload)
    assert "Widget" in route_dump
    assert "Secret" not in route_dump
    assert _no_owner_fields(route_payload)
    assert vector.calls[-1]["filter_"] == {
        "should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": scope}},
        ]
    }
    assert any(call["owner_scope"] == scope for call in fts.calls)

    assert rule_result["stage"] == 1
    assert rule_result["route"] == "rules"
    assert rule_result["rule_match"]["matched_keyword"] == "port"
    assert "Secret" not in str(rule_result)
    assert vector.calls[-1]["filter_"]["should"][1]["match"]["value"] == scope
    assert fts.calls[-1]["owner_scope"] == scope

    baseline = await service.search(GraphSearchCommand(query="Widget"))
    token = mcp_stdio._request_identity.set(None)
    try:
        no_identity = json.loads(await mcp_stdio.graph_search_tool(query="Widget"))
    finally:
        mcp_stdio._request_identity.reset(token)
    token = mcp_stdio._request_identity.set(identity)
    try:
        all_owners = json.loads(
            await mcp_stdio.graph_search_tool(query="Widget", all_owners=True)
        )
    finally:
        mcp_stdio._request_identity.reset(token)
    assert no_identity == baseline == all_owners
    assert _no_owner_fields(no_identity)
    assert _no_owner_fields(all_owners)


@pytest.mark.asyncio
async def test_v4b2_hybrid_route_capability_preflight_and_scoped_errors():
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import (
        OWNER_SCOPED_PROJECTION_ERROR,
        HybridRouter,
        StrictSourceFailed,
    )
    from memory_server.router.rules import RoutingRuleSet

    scope = "direct:desk-a"

    class Rules:
        def __init__(self, calls):
            self.calls = calls

        def evaluate(self, query):
            self.calls.append("rules")
            raise AssertionError("rules reached")

    class Embedder:
        def __init__(self, calls):
            self.calls = calls

        def embed(self, query):
            self.calls.append("embed")
            raise AssertionError("embed reached")

    class FTS:
        def __init__(self, calls, *, accepts=True, fail=False):
            self.calls = calls
            self.fail = fail
            if accepts:
                self._accepts = True

        async def search_facts(self, text, limit, *, owner_scope=None):
            self.calls.append("fts")
            if self.fail:
                raise ValueError("fts boom")
            return []

    class FTSNoScope:
        def __init__(self, calls):
            self.calls = calls

        async def search_facts(self, text, limit):
            self.calls.append("fts")
            raise AssertionError("fts reached")

    class Vector:
        def __init__(self, calls, *, probe="true", fail=False):
            self.calls = calls
            self.probe = probe
            self.fail = fail

        async def search(self, **kwargs):
            self.calls.append("vector")
            if self.fail:
                raise ValueError("vector boom")
            return [
                {
                    "id": "vec-1",
                    "score": 0.9,
                    "payload": {"subject": "A", "predicate": "is", "object": "B"},
                }
            ]

        def __getattr__(self, name):
            if name != "supports_owner_filter":
                raise AttributeError(name)
            if self.probe == "missing":
                raise AttributeError(name)

            async def probe(collection):
                if self.probe == "raise":
                    raise RuntimeError("probe boom")
                return self.probe == "true"

            return probe

    class VectorNoProbe:
        def __init__(self, calls):
            self.calls = calls

        async def search(self, **kwargs):
            self.calls.append("vector")
            raise AssertionError("vector reached")

    def _hybrid(vector, calls, *, fts=None, graph=None):
        return HybridRouter(
            vector_provider=vector,
            embedder=Embedder(calls),
            rules=Rules(calls),
            graph=SimpleGraph() if graph is None else graph,
            fts_provider=fts if fts is not None else FTS(calls),
        )

    # (a) vector missing probe
    calls = []
    hybrid = _hybrid(VectorNoProbe(calls), calls)
    for coro in (
        hybrid.route("q", owner_scope=scope),
        hybrid._search_all("q", 3, 0.0, owner_scope=scope),
    ):
        with pytest.raises(RuntimeError) as caught:
            await coro
        assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    assert calls == []

    # (b) vector probe false / raises
    for probe in ("false", "raise"):
        calls = []
        hybrid = _hybrid(Vector(calls, probe=probe), calls)
        for coro in (
            hybrid.route("q", owner_scope=scope),
            hybrid._search_all("q", 3, 0.0, owner_scope=scope),
        ):
            with pytest.raises(RuntimeError) as caught:
                await coro
            assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
        assert calls == []

    # (c) legacy nonempty graph
    calls = []
    legacy = SimpleGraph()
    legacy.add_node("legacy", "entity", "Legacy")
    hybrid = _hybrid(Vector(calls, probe="true"), calls, graph=legacy)
    for coro in (
        hybrid.route("q", owner_scope=scope),
        hybrid._search_all("q", 3, 0.0, owner_scope=scope),
    ):
        with pytest.raises(RuntimeError) as caught:
            await coro
        assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    assert calls == []

    # (d) FTS lacking owner_scope
    calls = []
    hybrid = _hybrid(
        Vector(calls, probe="true"), calls, fts=FTSNoScope(calls)
    )
    for coro in (
        hybrid.route("q", owner_scope=scope),
        hybrid._search_all("q", 3, 0.0, owner_scope=scope),
    ):
        with pytest.raises(RuntimeError) as caught:
            await coro
        assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    assert calls == []

    class BenignEmbedder:
        def embed(self, query):
            return [0.0]

    def _lane_hybrid(vector, calls, *, fts=None, graph=None):
        return HybridRouter(
            vector_provider=vector,
            embedder=BenignEmbedder(),
            rules=RoutingRuleSet(),
            graph=SimpleGraph() if graph is None else graph,
            fts_provider=fts if fts is not None else FTS(calls),
        )

    # (e) scoped lane failures surface as exact errors
    calls = []
    hybrid = _lane_hybrid(Vector(calls, probe="true"), calls, fts=FTS(calls, fail=True))
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("q", owner_scope=scope)
    assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR

    calls = []
    hybrid = _lane_hybrid(Vector(calls, probe="true", fail=True), calls)
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("q", owner_scope=scope)
    assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR

    calls = []

    def generic_graph_raises(*args, **kwargs):
        calls.append("graph")
        raise RuntimeError("generic boom")

    hybrid = _lane_hybrid(Vector(calls, probe="true"), calls)
    hybrid._graph_router.query_bounded = generic_graph_raises
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("q", owner_scope=scope)
    assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR

    calls = []

    def custom_graph_raises(*args, **kwargs):
        calls.append("graph")
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: custom graph")

    hybrid = _lane_hybrid(Vector(calls, probe="true"), calls)
    hybrid._graph_router.query_bounded = custom_graph_raises
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("q", owner_scope=scope)
    assert str(caught.value) == "E_PROJECTION_UNAVAILABLE: custom graph"

    # unscoped legacy swallow/StrictSourceFailed behavior
    calls = []
    hybrid = _lane_hybrid(Vector(calls, probe="true", fail=True), calls, fts=FTS(calls, fail=True))
    ranked, _ = await hybrid._search_all("q", 3, 0.0)
    assert ranked == []

    calls = []
    hybrid = _lane_hybrid(Vector(calls, probe="true"), calls)
    hybrid._graph_router.query_bounded = generic_graph_raises
    with pytest.raises(StrictSourceFailed) as caught:
        await hybrid._search_all("q", 3, 0.0)
    assert caught.value.code == "E_GRAPH_BACKEND"

    # (f) owner_scope=None benign legacy outputs unchanged
    calls = []
    vector_kwargs = []
    graph_kwargs = []

    class BenignVector:
        async def supports_owner_filter(self, collection):
            return True

        async def search(self, **kwargs):
            vector_kwargs.append(kwargs)
            return [
                {
                    "id": "vec-1",
                    "score": 0.9,
                    "payload": {"subject": "A", "predicate": "is", "object": "B"},
                }
            ]

    class BenignFTS:
        async def search_facts(self, text, limit, *, owner_scope=None):
            calls.append(("fts", owner_scope))
            return []

    hybrid = HybridRouter(
        vector_provider=BenignVector(),
        embedder=BenignEmbedder(),
        rules=RoutingRuleSet(),
        graph=SimpleGraph(),
        fts_provider=BenignFTS(),
    )
    original_query_bounded = hybrid._graph_router.query_bounded

    def capture_query_bounded(*args, **kwargs):
        graph_kwargs.append(kwargs)
        return original_query_bounded(*args, **kwargs)

    hybrid._graph_router.query_bounded = capture_query_bounded
    result = await hybrid.route("q", top_k=3)
    assert result["stage"] == 2
    assert result["route"] == "semantic"
    assert vector_kwargs and "filter_" not in vector_kwargs[-1]
    assert calls and calls[-1][1] is None
    assert graph_kwargs and "owner_scope" not in graph_kwargs[-1]


@pytest.mark.asyncio
async def test_v4b2_get_context_secondary_lanes_precutoff_and_explicit_error():
    from memory_server.application.contracts import (
        ContextCommand,
        DirectCallerIdentity,
        RetrievalPolicy,
        SemanticSearchCommand,
    )
    from memory_server.application.graph_service import GraphService
    from memory_server.application.retrieval_service import RetrievalService
    from memory_server.models import Fact
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter

    scope = "direct:desk-a"

    class Handle:
        def __init__(self, value):
            self._value = value

        async def result(self):
            return self._value

    async def fake_native(function, *args, **kwargs):
        return Handle(function(*args))

    class Embedder:
        def embed(self, query):
            return [0.0]

    class CapableVector:
        def __init__(self):
            self.calls = []
            self.corpus = [
                {
                    "id": "b1",
                    "score": 0.99,
                    "payload": {"subject": "BSecret", "predicate": "x", "object": "B1", "owner": "direct:desk-b"},
                },
                {
                    "id": "b2",
                    "score": 0.98,
                    "payload": {"subject": "BOther", "predicate": "x", "object": "B2", "owner": "direct:desk-b"},
                },
                {
                    "id": "a1",
                    "score": 0.9,
                    "payload": {"subject": "Caller", "predicate": "uses", "object": "Common", "owner": scope},
                },
                {
                    "id": "a2",
                    "score": 0.8,
                    "payload": {"subject": "CallerTwo", "predicate": "uses", "object": "Common", "owner": "all"},
                },
            ]

        async def supports_owner_filter(self, collection):
            return True

        async def search(self, **kwargs):
            self.calls.append(kwargs)
            filter_ = kwargs.get("filter_")
            rows = self.corpus
            if filter_:
                allowed = {
                    clause["match"]["value"] for clause in filter_["should"]
                }
                rows = [
                    row for row in rows if row["payload"]["owner"] in allowed
                ]
            return rows[: kwargs["limit"]]

    class IncapableVector:
        async def search(self, **kwargs):
            raise AssertionError("vector reached")

    graph = SimpleGraph()
    for i in range(4):
        graph.add_node(f"b{i:02d}", "entity", f"B{i:02d}", {"owners": ["direct:desk-b"]})
    graph.add_node("caller", "entity", "Caller", {"owners": [scope]})
    graph.add_node("caller2", "entity", "CallerTwo", {"owners": [scope]})
    graph.add_node("common", "entity", "Common", {"owners": ["all"]})
    graph.add_node("secret", "entity", "Secret", {"owners": ["direct:desk-b"]})
    graph.add_edge("b00", "caller", "links", {"owners": ["direct:desk-b"]})
    graph.add_edge("caller", "common", "links", {"owners": [scope]})
    graph.add_edge("common", "caller2", "links", {"owners": ["all"]})
    graph.add_edge("caller", "secret", "links", {"owners": ["direct:desk-b"]})

    vector = CapableVector()
    router = EmbeddingRouter(
        vector_provider=vector, embedder=Embedder(), collection="v4b2_ctx"
    )

    async def get_embedding_router():
        return router

    async def get_graph_router():
        return GraphRouter(graph=graph)

    service = RetrievalService(
        provider=object(),
        policy=RetrievalPolicy(50, 10, 4, 10, 0.0),
        get_embedding_router=get_embedding_router,
        context_native=fake_native,
        context_graph=GraphService(get_graph_router),
    )

    semantic, graph_outcome = await service.context_sources(
        "Caller Common", 2, owner_scope=scope
    )
    assert semantic is not None and semantic.state == "ok"
    semantic_dump = json.dumps(semantic.results)
    assert "BSecret" not in semantic_dump and "BOther" not in semantic_dump
    assert "Caller" in semantic_dump and "Common" in semantic_dump
    assert vector.calls[-1]["filter_"] == {
        "should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": scope}},
        ]
    }
    assert graph_outcome is not None and graph_outcome.state == "ok"
    graph_dump = json.dumps(graph_outcome.relations)
    assert "Secret" not in graph_dump
    assert "B0" not in graph_dump
    assert "Caller" in graph_dump and "Common" in graph_dump
    assert len(graph_outcome.relations) <= 2

    forwarded = []
    original_search_outcome = router.search_outcome

    async def spy_search_outcome(*args, **kwargs):
        forwarded.append(kwargs)
        return await original_search_outcome(*args, **kwargs)

    router.search_outcome = spy_search_outcome
    await service.gateway_semantic(
        SemanticSearchCommand(query="Caller Common", top_k=2),
        native=fake_native,
        owner_scope=scope,
    )
    assert forwarded and forwarded[-1]["owner_scope"] == scope
    router.search_outcome = original_search_outcome

    # incapable semantic secondary
    bad_router = EmbeddingRouter(
        vector_provider=IncapableVector(), embedder=Embedder(), collection="v4b2_ctx"
    )

    async def get_bad_router():
        return bad_router

    bad_service = RetrievalService(
        provider=object(),
        policy=RetrievalPolicy(50, 10, 4, 10, 0.0),
        get_embedding_router=get_bad_router,
        context_native=fake_native,
    )
    semantic, graph_outcome = await bad_service.context_sources(
        "Caller", 2, owner_scope=scope
    )
    assert semantic is None
    assert graph_outcome is None

    # incapable graph secondary
    legacy = SimpleGraph()
    legacy.add_node("legacy", "entity", "Legacy")

    async def get_legacy_graph_router():
        return GraphRouter(graph=legacy)

    legacy_service = RetrievalService(
        provider=object(),
        policy=RetrievalPolicy(50, 10, 4, 10, 0.0),
        get_embedding_router=get_embedding_router,
        context_native=fake_native,
        context_graph=GraphService(get_legacy_graph_router),
    )

    async def failing_native(function, *args, **kwargs):
        return Handle(function(*args))

    legacy_service._context_native = failing_native
    semantic, graph_outcome = await legacy_service.context_sources(
        "Caller", 2, owner_scope=scope
    )
    assert semantic is not None and semantic.state == "ok"
    assert graph_outcome is None

    # owner_scope=None unscoped paths
    unscoped_vector = []
    original_search = vector.search

    async def capturing_search(**kwargs):
        unscoped_vector.append(kwargs)
        return await original_search(**kwargs)

    vector.search = capturing_search
    graph_calls = []
    original_query_bounded = service._context_graph.query_bounded

    async def spy_query_bounded(command, **kwargs):
        graph_calls.append(kwargs)
        return await original_query_bounded(command, **kwargs)

    service._context_graph.query_bounded = spy_query_bounded
    await service.context_sources("Caller Common", 2)
    assert "filter_" not in unscoped_vector[-1]
    assert "owner_scope" not in graph_calls[-1]
    vector.search = original_search
    service._context_graph.query_bounded = original_query_bounded

    # SQLite get_context shape and no owners
    provider = SQLiteProvider(url="sqlite+aiosqlite:///:memory:")
    await provider.initialize()
    try:
        await provider.create_fact(
            Fact(id="f1", subject="Caller", predicate="uses", object="Common")
        )
        sql_service = RetrievalService(
            provider=provider, policy=RetrievalPolicy(50, 10, 4, 10, 0.0)
        )
        result = await sql_service.get_context(
            ContextCommand(task="Caller", max_results=3)
        )
        assert set(result) == {"facts", "decisions", "total"}
        assert _no_owner_fields(result)

        identified_service = RetrievalService(
            provider=provider,
            policy=RetrievalPolicy(50, 10, 4, 10, 0.0),
            get_embedding_router=get_bad_router,
            context_native=fake_native,
            context_graph=GraphService(get_legacy_graph_router),
        )
        identified = await identified_service.get_context(
            ContextCommand(
                task="Caller",
                max_results=3,
                caller_identity=DirectCallerIdentity(scope),
            )
        )
        assert set(identified) == {"facts", "decisions", "total"}
        assert _no_owner_fields(identified)
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v4b2_outbox_graph_sync_owner_stamping_and_legacy_compat(tmp_path):
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine
    from storage.base import Base
    from storage.dedup import fact_dedup_key
    from storage.models.decision import DecisionORM
    from storage.models.fact import FactORM
    from storage.outbox import OutboxRepository
    from storage.outbox_worker import OutboxWorker

    from memory_server.providers.embedding_provider import MockEmbeddingProvider

    events = []

    class FakeQdrant:
        def __init__(self):
            self.upserts = []
            self.batches = []

        async def upsert(self, **kwargs):
            events.append("vector")
            self.upserts.append(kwargs)
            return True

        async def upsert_batch(self, points):
            events.append("vector")
            self.batches.append(points)
            return True

    class GraphBase:
        def __init__(self):
            self.sync_fact_calls = []
            self.sync_batch_calls = []
            self.sync_decision_calls = []
            self.sync_skill_calls = []

        def sync_fact(self, *args, **kwargs):
            events.append("graph")
            self.sync_fact_calls.append((args, kwargs))
            return True

        def sync_facts_batch(self, triples):
            events.append("graph")
            self.sync_batch_calls.append(triples)
            return True

        def sync_decision(self, *args, **kwargs):
            events.append("graph")
            self.sync_decision_calls.append((args, kwargs))
            return True

        def sync_skill(self, *args, **kwargs):
            events.append("graph")
            self.sync_skill_calls.append((args, kwargs))
            return True

    class GraphCapable(GraphBase):
        def supports_owner_filter(self):
            return True

    class GraphUncapable(GraphBase):
        pass

    db_path = tmp_path / "v4b2_outbox.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()

    qdrant = FakeQdrant()
    graph_router = GraphCapable()
    worker = OutboxWorker(
        db_url=f"sqlite+aiosqlite:///{db_path}",
        qdrant=qdrant,
        embedder=MockEmbeddingProvider(vector_size=4),
        graph_router=graph_router,
    )
    await worker.initialize()
    try:
        async with worker._session_factory() as session:
            session.add(
                FactORM(
                    id="f-common",
                    subject="Common",
                    predicate="is",
                    object="Shared",
                    dedup_key=fact_dedup_key("Common", "is", "Shared"),
                    creator="test",
                    owner=None,
                    creator_kind="legacy_label",
                )
            )
            session.add(
                FactORM(
                    id="f-a",
                    subject="A",
                    predicate="is",
                    object="B",
                    dedup_key=fact_dedup_key("A", "is", "B"),
                    creator="test",
                    owner="direct:desk-a",
                    creator_kind="known_identity",
                )
            )
            session.add(
                FactORM(
                    id="f-un",
                    subject="Unk",
                    predicate="is",
                    object="Thing",
                    dedup_key=fact_dedup_key("Unk", "is", "Thing"),
                    creator="test",
                    owner=None,
                    creator_kind="unclassified",
                )
            )
            session.add(
                DecisionORM(
                    id="d-a",
                    context="API",
                    choice="Pick Caddy",
                    dedup_key="pick-caddy",
                    reason="safe",
                    creator="test",
                    owner="direct:desk-a",
                    creator_kind="known_identity",
                )
            )
            await session.commit()

        specs = [
            (
                "fact",
                "f-common",
                "index_fact",
                {"subject": "Common", "predicate": "is", "object": "Shared", "source": "t"},
            ),
            (
                "fact",
                "f-a",
                "index_fact",
                {"subject": "A", "predicate": "is", "object": "B", "source": "t"},
            ),
            (
                "fact",
                "f-un",
                "index_fact",
                {"subject": "Unk", "predicate": "is", "object": "Thing", "source": "t"},
            ),
            (
                "fact",
                "f-missing",
                "index_fact",
                {"subject": "Missing", "predicate": "is", "object": "Row", "source": "t"},
            ),
            (
                "decision",
                "d-a",
                "index_decision",
                {"choice": "Pick Caddy", "reason": "safe", "context": "API"},
            ),
            (
                "decision",
                "d-missing",
                "index_decision",
                {"choice": "Pick Other", "reason": "x", "context": "API"},
            ),
            (
                "skill",
                "skill-1",
                "index_skill",
                {"purpose": "Deploy Docker", "steps": ["pull"]},
            ),
        ]
        entries = {}
        async with worker._session_factory() as session:
            repo = OutboxRepository(session)
            for record_type, record_id, operation, payload in specs:
                entries[record_id] = await repo.add_entry(
                    record_type=record_type,
                    record_id=record_id,
                    operation=operation,
                    payload=payload,
                )
            await session.commit()

        async with worker._session_factory() as session:
            for record_id in ("f-common", "f-a", "f-un", "f-missing"):
                await worker._process_index_fact(entries[record_id], session=session)
        owners = [call[1].get("owner") for call in graph_router.sync_fact_calls]
        assert owners == ["all", "direct:desk-a", "~unclassified", "~unclassified"]
        vector_payloads = [call["payload"] for call in qdrant.upserts]
        assert vector_payloads[0].get("owner") == "all"
        assert vector_payloads[1].get("owner") == "direct:desk-a"
        assert vector_payloads[2].get("owner") == "~unclassified"
        assert "owner" not in vector_payloads[3]

        events.clear()
        chunk = [entries["f-a"], entries["f-common"], entries["f-missing"]]
        await worker._process_fact_chunk(chunk)
        assert events == ["vector", "graph"]
        assert len(graph_router.sync_batch_calls) == 1
        triples = graph_router.sync_batch_calls[0]
        assert [triple.get("owner") for triple in triples] == [
            "direct:desk-a",
            "all",
            "~unclassified",
        ]
        async with worker._session_factory() as session:
            rows = (
                await session.execute(
                    text(
                        "SELECT payload_json FROM outbox_entries WHERE record_id IN "
                        "('f-a', 'f-common', 'f-missing')"
                    )
                )
            ).scalars().all()
        for payload_json in rows:
            assert "owner" not in json.loads(payload_json)

        async with worker._session_factory() as session:
            await worker._process_index_decision(entries["d-a"], session=session)
            await worker._process_index_decision(entries["d-missing"], session=session)
        decision_owners = [
            call[1].get("owner") for call in graph_router.sync_decision_calls
        ]
        assert decision_owners == ["direct:desk-a", "~unclassified"]

        await worker._process_index_skill(entries["skill-1"])
        assert len(graph_router.sync_skill_calls) == 1
        skill_kwargs = graph_router.sync_skill_calls[0][1]
        assert skill_kwargs["purpose"] == "Deploy Docker"
        assert skill_kwargs["steps"] == ["pull"]
        assert "owner" not in skill_kwargs

        # Uncapable router: exact legacy call shapes
        graph_un = GraphUncapable()
        worker._graph_router = graph_un
        events.clear()
        async with worker._session_factory() as session:
            for record_id in ("f-common", "f-a", "f-un", "f-missing"):
                await worker._process_index_fact(entries[record_id], session=session)
        assert all("owner" not in call[1] for call in graph_un.sync_fact_calls)
        assert graph_un.sync_batch_calls == []
        await worker._process_fact_chunk(chunk)
        assert len(graph_un.sync_batch_calls) == 1
        assert all("owner" not in triple for triple in graph_un.sync_batch_calls[0])
        async with worker._session_factory() as session:
            await worker._process_index_decision(entries["d-a"], session=session)
        assert all("owner" not in call[1] for call in graph_un.sync_decision_calls)
        await worker._process_index_skill(entries["skill-1"])
        assert len(graph_un.sync_skill_calls) == 1
        assert "owner" not in graph_un.sync_skill_calls[0][1]
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_v4b2_rebuild_reindex_owned_graph_and_deferred_head_0012():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration
    from memory_server.application.contracts import GraphSearchCommand
    from memory_server.application.gateway_retrieval import mask_context_package
    from memory_server.application.graph_service import (
        OWNER_SCOPED_GRAPH_PROJECTION_ERROR,
        GraphService,
    )
    from memory_server.application.remote_beliefs import validate_read_command
    from memory_server.gateway_contracts import dto as d
    from memory_server.native import schema_v1
    from memory_server.projection_rebuild import (
        _owned_stage,
        build_shared_projection_graph,
    )
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.graph_router import GraphRouter
    from memory_server.transports.http.errors import HttpError

    root = Path(__file__).resolve().parents[1]

    def _sha_pinned(relative_path, expected):
        data = (root / relative_path).read_bytes()
        assert hashlib.sha256(data).hexdigest() == expected, relative_path

    def _tree_sha(paths):
        digest = hashlib.sha256()
        for path in paths:
            relative = path.relative_to(root)
            digest.update(str(relative).encode())
            digest.update(b"\0")
            digest.update(path.read_bytes())
            digest.update(b"\0")
        return digest.hexdigest()

    records = _mapping_records()
    rebuilt = build_shared_projection_graph(records)
    assert rebuilt.supports_owner_filter() is True
    assert rebuilt.get_node("widget").attributes["owners"] == [
        "all",
        "direct:desk-a",
        "~unclassified",
    ]
    assert rebuilt.get_edge("widget", "caddy", relation="uses").attributes["owners"] == [
        "all",
        "direct:desk-a",
    ]

    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp) / "stage"
        stage.mkdir()
        _owned_stage(
            stage,
            records,
            frozenset({"graph"}),
            None,
            4,
            time.monotonic() + 30,
        )
        staged = SimpleGraph(snapshot_path=stage / "graph")
        staged.load_snapshot()
        assert staged.supports_owner_filter() is True
        assert staged.get_node("widget").attributes["owners"] == [
            "all",
            "direct:desk-a",
            "~unclassified",
        ]
        assert staged.get_edge("api", "docker", relation="runs_on").attributes[
            "owners"
        ] == ["direct:desk-a", "direct:desk-b"]

    legacy = SimpleGraph()
    legacy.add_node("legacy", "entity", "Legacy")

    async def legacy_router():
        return GraphRouter(graph=legacy)

    with pytest.raises(RuntimeError) as caught:
        await GraphService(legacy_router).search(
            GraphSearchCommand(query="A"), owner_scope="direct:desk-a"
        )
    assert str(caught.value) == OWNER_SCOPED_GRAPH_PROJECTION_ERROR

    _sha_pinned(
        "scripts/reindex_graph.py",
        "14595da35f6f5610d51d3ac98b450faa339f6da8d87d205be680b33033b48f6f",
    )

    def list_command(tags):
        payload = d.BeliefListQuery(
            cursor=None,
            proposition=None,
            source=None,
            creator=None,
            source_id=None,
            tags=tags,
        )
        return d.COMMAND_TYPES["beliefs.list"](
            operation="beliefs.list",
            profile_id="alpha",
            path_ids={},
            payload=payload,
        )

    with pytest.raises(HttpError) as caught:
        validate_read_command(list_command(["prod"]))
    assert caught.value.code == "E_PERMISSION_DENIED"

    with pytest.raises(ValueError):
        mask_context_package(
            {"facts": [], "decisions": [], "total": 0, "owner": "direct:desk-a"}
        )
    assert mask_context_package({"facts": [], "decisions": [], "total": 0}) == {
        "facts": [],
        "decisions": [],
        "total": 0,
    }

    _sha_pinned(
        "contracts/route.schema.json",
        "7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508",
    )
    _sha_pinned(
        "contracts/semantic_search.schema.json",
        "c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc",
    )
    _sha_pinned(
        "contracts/graph_search.schema.json",
        "afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86",
    )
    _sha_pinned(
        "tests/fixtures/runtime_contracts.json",
        "2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b",
    )
    _sha_pinned(
        "plugin-dist/memory_server_proxy/schema_v1.json",
        "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d",
    )
    _sha_pinned(
        "plugin-dist/memory_server_proxy/system_prompt.txt",
        "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539",
    )
    _sha_pinned(
        "src/memory_server/api/get_context.py",
        "736e20f2b307b6e6e77c86f345ff9fa62f3e7ac0a2f4f28403e50029780fbf64",
    )
    _sha_pinned(
        "src/memory_server/application/retrieval_candidates.py",
        "41441a30b3554a86bb0fd65130cdf8411d1437f1e3e214193a9aaa82c3101921",
    )
    _sha_pinned(
        "src/memory_server/providers/lancedb_provider.py",
        "7c0f7bed199cc9271904a6850e1c2e00c225b40cc001920c9ac1fa9938c4502c",
    )
    _sha_pinned(
        "src/memory_server/providers/qdrant_provider.py",
        "9e067899324868d24874492200e0b0b71280273ad1c5d1bf63a67faa42621f53",
    )

    assert _tree_sha(
        sorted((root / "contracts").glob("*.json"))
    ) == "f442965b86a264c007a19b1127eb7e30fcc12abd1e22f5b4d94aea6be439f87c"
    gateway_paths = [
        *sorted((root / "src/memory_server/application").glob("gateway_*.py")),
        *sorted((root / "src/memory_server/application").glob("remote_*.py")),
        *sorted((root / "src/memory_server/gateway_contracts").glob("*.py")),
        *sorted((root / "src/memory_server/native").glob("*.py")),
        *sorted((root / "src/memory_server/plugins").rglob("*.py")),
    ]
    assert _tree_sha(
        gateway_paths
    ) == "e6c1888ff05df99ccb00f91879ea834519c8dc06448872aaa9e8be71b48eb0d3"

    assert schema_v1.schema_hash() == (
        "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    )
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0013"})
    assert ScriptDirectory.from_config(Config(str(root / "alembic.ini"))).get_heads() == [
        "0013"
    ]
    assert sorted(
        path.name for path in (root / "alembic/versions").glob("*.py")
    )[-1] == "0013_fact_decision_tags.py"
    assert not any((root / "alembic/versions").glob("0014*.py"))
    assert not any((root / "migrations/versions").glob("0014*.py"))
    assert len(list((root / "migrations/versions").glob("*.py"))) == 5
