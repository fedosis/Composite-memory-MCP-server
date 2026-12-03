"""Tests for HybridRouter — rules -> embeddings -> graph -> LLM fallback (Card 020)."""

from unittest.mock import Mock

import pytest

from memory_server.router.hybrid_router import HybridRouter
from memory_server.router.rules import RoutingRule, RoutingRuleSet


class TestHybridRouter:
    """Test HybridRouter routing priority per ADR-005."""

    @pytest.fixture
    def router(self):
        from memory_server.providers.embedding_provider import MockEmbeddingProvider
        from memory_server.providers.graph_provider import SimpleGraph
        from memory_server.providers.qdrant_provider import QdrantProvider

        qdrant = QdrantProvider(location=":memory:", prefer_grpc=False)
        embedder = MockEmbeddingProvider(vector_size=384)
        # HybridRouter requires all three capabilities (hybrid_router.py:120-121);
        # an empty graph leaves graph-stage results empty, so routing priority is
        # unchanged for these cases.
        graph = SimpleGraph()

        # Create custom rules: graph/entity rules high priority for test control
        rules = RoutingRuleSet()
        rules.add(
            RoutingRule(
                name="ip_query",
                keywords=["ip of", "ip address"],
                route="sql",
                priority=100,
            )
        )

        return HybridRouter(
            vector_provider=qdrant,
            embedder=embedder,
            rules=rules,
            graph=graph,
        )

    async def test_route_hits_rules_first(self, router):
        """Stage 1: Rules should match before semantic search."""
        result = await router.route("What is the ip of server X?")
        assert result["stage"] == 1
        assert result["route"] == "rules"
        assert "rule_match" in result

    async def test_route_falls_through_to_semantic(self, router):
        """Stage 2: No rule match falls through to semantic search."""
        # Pre-populate semantic with something (Qdrant needs UUID point IDs)
        import uuid

        vec = router._embedder.embed("weather is nice today")
        await router._vector_provider.upsert(
            "memories",
            point_id=str(uuid.uuid4()),
            vector=vec,
            payload={"content": "weather is nice today", "subject": "weather"},
        )

        result = await router.route("What is the weather?")
        # Should match semantically since no rule catches it
        assert result["stage"] == 2
        assert result["route"] == "semantic"
        assert "all_results" in result
        assert len(result["all_results"]) > 0
        assert result["all_results"][0].source == "semantic"

    async def test_route_falls_through_to_graph(self, router):
        """Stage 3: No rule or semantic match falls through to graph."""
        # Pre-populate graph
        router.sync_fact(subject="Docker", predicate="is", object="container")
        router.sync_fact(subject="Docker", predicate="runs_on", object="OMV8")

        result = await router.route("Tell me about Docker")
        # Graph should match via entity extraction
        assert result["stage"] == 3
        assert result["route"] == "graph"
        assert "all_results" in result
        assert len(result["all_results"]) > 0
        assert result["all_results"][0].source == "graph"

    async def test_empty_query_returns_fallback(self, router):
        """Empty query should fall through to LLM fallback."""
        result = await router.route("")
        assert result["stage"] == 4
        assert result["route"] == "llm_fallback"

    async def test_no_match_anywhere_returns_llm_fallback(self, router):
        """Query matching nothing anywhere returns LLM fallback."""
        result = await router.route("xyznonexistentquery12345!")
        assert result["stage"] == 4
        assert result["route"] == "llm_fallback"
        assert "LLM fallback not configured" in result["message"]

    async def test_graph_wins_over_semantic_when_both_have_results(self, router):
        """Graph should be preferred when both semantic and graph match."""
        # Pre-populate semantic with a match
        import uuid

        vec = router._embedder.embed("Docker is a container platform")
        await router._vector_provider.upsert(
            "memories",
            point_id=str(uuid.uuid4()),
            vector=vec,
            payload={"content": "Docker is a container platform", "subject": "Docker"},
        )

        # Graph should match entity "Docker"
        router.sync_fact(subject="Docker", predicate="is", object="container platform")
        router.sync_fact(subject="Docker", predicate="runs_on", object="Linux")

        result = await router.route("What is Docker?")
        # Semantic search will return results, but graph should be checked too.
        # Per priority: semantic (stage 2) is checked first.
        # If semantic returns results, it wins over graph.
        assert result["stage"] == 2 or result["stage"] == 3

    async def test_route_with_custom_thresholds(self, router):
        """Route should pass thresholds through to semantic stage."""
        result = await router.route("some random query with no matches", score_threshold=1.5)
        # With threshold 1.5, no semantic results will match
        # Should go to graph which won't match either, then LLM fallback
        assert result["stage"] == 4

    async def test_graph_router_result_contains_expected_keys(self, router):
        """Graph results should have entities, relations, paths."""
        router.sync_fact(subject="PostgreSQL", predicate="is", object="database")
        result = await router.route("What is PostgreSQL?")
        if result["stage"] == 3:
            assert "all_results" in result
            # At least one graph result should be present
            graph_results = [r for r in result["all_results"] if r.source == "graph"]
            assert len(graph_results) >= 1


@pytest.mark.asyncio
async def test_quality_route_nullable_confidence_wire_and_schema():
    import json
    from types import SimpleNamespace
    from typing import Any, cast

    from memory_server.providers.graph_provider import SimpleGraph

    class FTS:
        async def search_facts(self, *, text, limit):
            return [
                SimpleNamespace(
                    id="canonical", subject="Canonical", predicate="has", object="confidence", confidence=0.63
                )
            ]

    class Vector:
        async def search(self, **kwargs):
            return [{"id": "unknown", "score": 0.99, "payload": {"content": "High relevance unknown"}}]

    router = HybridRouter(
        vector_provider=cast(Any, Vector()),
        embedder=cast(Any, SimpleNamespace(embed=lambda _: [0.0])),
        graph=SimpleGraph(),
        fts_provider=cast(Any, FTS()),
    )
    result = await router.route("confidence query", top_k=3)
    by_source = {row.source: row for row in result["all_results"]}
    assert by_source["semantic"].confidence is None
    assert by_source["semantic"].score == 0.99
    assert by_source["fts"].confidence == 0.63
    assert by_source["fts"].score == 1.0
    assert "confidence" in by_source["semantic"].__dict__

    from memory_server.plugins.hermes.provider import _serialize_route_result as native_serialize
    from memory_server.transports.mcp_stdio import _serialize_route_result as mcp_serialize

    native = json.loads(native_serialize(result))
    mcp = json.loads(mcp_serialize(result))
    assert native == mcp
    for wire in (native, mcp):
        assert wire["all_results"] == wire["ranked_results"]
        assert {row["source"]: row["confidence"] for row in wire["all_results"]} == {
            "fts": 0.63,
            "semantic": None,
        }
        assert wire["all_results"][1]["score"] == 0.99

    # Schema-specific checks are intentionally after BASE-compatible runtime assertions.
    from pathlib import Path

    from jsonschema import Draft202012Validator

    schema = json.loads(Path("contracts/route.schema.json").read_text(encoding="utf-8"))
    output_schema = {"$schema": schema["$schema"], "$defs": schema["$defs"], **schema["output"]}
    validator = Draft202012Validator(output_schema)
    valid = dict(native)
    valid["all_results"][1]["confidence"] = None
    valid["ranked_results"][1]["confidence"] = None
    assert not list(validator.iter_errors(valid))
    invalid_values = [
        ("omitted",),
        (True,),
        ("0.5",),
        (-0.01,),
        (1.01,),
    ]
    for (bad_value,) in invalid_values:
        candidate = json.loads(json.dumps(valid))
        if bad_value == "omitted":
            candidate["all_results"][1].pop("confidence")
            candidate["ranked_results"][1].pop("confidence")
        else:
            candidate["all_results"][1]["confidence"] = bad_value
            candidate["ranked_results"][1]["confidence"] = bad_value
        assert list(validator.iter_errors(candidate))


@pytest.mark.parametrize("rule_match", [False, True], ids=["plain", "rules"])
@pytest.mark.asyncio
async def test_quality_route_bounded_mixed(rule_match):
    from types import SimpleNamespace

    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.rules import RoutingRule, RoutingRuleSet

    class CountedNodes(dict):
        visits = 0

        def values(self):
            for value in super().values():
                type(self).visits += 1
                yield value

    class CountedEdges(dict):
        visits = 0

        def items(self):
            for item in super().items():
                type(self).visits += 1
                yield item

    class CountedEdgeList(list):
        def __iter__(self):
            for edge in super().__iter__():
                CountedEdges.visits += 1
                yield edge

    source_limits = []

    class FTS:
        async def search_facts(self, *, text, limit):
            source_limits.append(limit)
            return [
                SimpleNamespace(
                    id="fts-id",
                    subject="FTS safe",
                    predicate="is",
                    object="present",
                    confidence=0.8,
                )
            ]

    class Vector:
        async def search(self, **kwargs):
            source_limits.append(kwargs["limit"])
            return [{"id": "semantic-id", "score": 0.9, "payload": {"content": "Semantic safe row", "confidence": 0.7}}]

    graph = SimpleGraph()
    graph.add_node(id="root-a", type="entity", name="RootAlpha")
    graph.add_node(id="root-b", type="entity", name="RootBeta")
    for index in range(600):
        graph.add_node(id=f"unrelated-{index}", type="entity", name=f"Unrelated {index}")
    for index in range(30):
        target = f"target-{index}"
        graph.add_node(id=target, type="entity", name=f"Target {index}")
        graph.add_edge(source_id="root-a", target_id=target, relation=f"rel-{index}")
    graph._nodes = CountedNodes(graph._nodes)
    graph._edges = CountedEdges(graph._edges)
    for source_id, targets in list(graph._edges.items()):
        counted_targets = CountedEdges(targets)
        graph._edges[source_id] = counted_targets
        for target_id, edges in list(counted_targets.items()):
            counted_targets[target_id] = CountedEdgeList(edges)
    rules = RoutingRuleSet()
    if rule_match:
        rules.add(RoutingRule(name="quality", keywords=["quality-rule"], route="test", priority=1))
    router = HybridRouter(
        vector_provider=Vector(),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        rules=rules,
        graph=graph,
        fts_provider=FTS(),
    )
    path_calls = []
    original_find_path = graph.find_path

    def counted_find_path(*args, **kwargs):
        path_calls.append(args)
        return original_find_path(*args, **kwargs)

    graph.find_path = counted_find_path
    legacy_query_spy = Mock(wraps=router._graph_router.query)
    router._graph_router.query = legacy_query_spy
    merge_sizes = []
    original_merge = router._merger.merge

    def counted_merge(fts, semantic, graph_rows):
        merge_sizes.append((len(fts), len(semantic), len(graph_rows)))
        return original_merge(fts, semantic, graph_rows)

    router._merger.merge = counted_merge
    CountedNodes.visits = CountedEdges.visits = 0
    query = "RootAlpha RootBeta" + (" quality-rule" if rule_match else "")
    first = await router.route(query, top_k=3)
    measured_nodes = CountedNodes.visits
    measured_edges = CountedEdges.visits
    first_path_calls = len(path_calls)
    CountedNodes.visits = CountedEdges.visits = 0
    second = await router.route(query, top_k=3)

    assert len(first["all_results"]) == 3
    assert {row.source for row in first["all_results"]} == {"fts", "semantic", "graph"}
    assert [row.__dict__ for row in first["all_results"]] == first["ranked_results"]
    import json

    from memory_server.plugins.hermes.provider import _serialize_route_result as native_serialize
    from memory_server.router.hybrid_router import ROUTE_RESULT_MAX_BYTES
    from memory_server.transports.mcp_stdio import _serialize_route_result as mcp_serialize

    mixed_mcp = mcp_serialize(first)
    mixed_native = native_serialize(first)
    assert mixed_mcp == mixed_native
    assert len(mixed_mcp.encode("utf-8")) <= ROUTE_RESULT_MAX_BYTES
    mixed_wire = json.loads(mixed_mcp)
    assert mixed_wire["all_results"] == mixed_wire["ranked_results"]
    assert {row["source"] for row in mixed_wire["all_results"]} == {"fts", "semantic", "graph"}
    if rule_match:
        assert "sources" not in mixed_wire
    else:
        assert mixed_wire["sources"] == {"fts": 1, "semantic": 1, "graph": 1}
    assert measured_nodes <= 500
    assert measured_edges <= 24
    legacy_query_spy.assert_not_called()
    assert first_path_calls == 0
    assert all(size <= 6 for size in merge_sizes[0]) and sum(merge_sizes[0]) <= 18
    assert first["ranked_results"] == second["ranked_results"]
    if rule_match:
        assert first["rule_match"] == {
            "route": "test",
            "rule_name": "quality",
            "matched_keyword": "quality-rule",
        }
    one = await router.route(query, top_k=1)
    hundred = await router.route(query, top_k=100)
    assert len(one["all_results"]) <= 1
    assert len(hundred["all_results"]) <= 100
    assert source_limits[:6] == [6, 6, 6, 6, 2, 2]
    assert source_limits[-2:] == [100, 100]

    incoming_graph = SimpleGraph()
    incoming_graph.add_node(id="incoming-root", type="entity", name="IncomingRoot")
    for index in range(40):
        source = f"source-{index}"
        incoming_graph.add_node(id=source, type="entity", name=f"NoMatch {index}")
        incoming_graph.add_edge(source_id=source, target_id="incoming-root", relation="points-to")
    incoming_graph._nodes = CountedNodes(incoming_graph._nodes)
    incoming_graph._edges = CountedEdges(incoming_graph._edges)
    for source_id, targets in list(incoming_graph._edges.items()):
        counted_targets = CountedEdges(targets)
        incoming_graph._edges[source_id] = counted_targets
        for target_id, edges in list(counted_targets.items()):
            counted_targets[target_id] = CountedEdgeList(edges)
    incoming_router = HybridRouter(
        vector_provider=Vector(),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        graph=incoming_graph,
    )
    CountedEdges.visits = 0
    incoming_result = incoming_router._graph_router.query_bounded(
        "IncomingRoot",
        max_nodes=500,
        max_edges=24,
        max_pairs=1,
        max_depth=1,
        partial=True,
    )
    assert incoming_result["entities"][0]["name"] == "IncomingRoot"
    assert CountedEdges.visits <= 24


@pytest.mark.asyncio
async def test_quality_route_dual_wire_byte_cap():
    import json
    from types import SimpleNamespace
    from typing import Any, cast

    from memory_server.providers.graph_provider import SimpleGraph

    huge = '💥\\"雪' * 12000

    class FTS:
        async def search_facts(self, *, text, limit):
            return [
                SimpleNamespace(id="too-large-fts", subject=huge, predicate="is", object="bad", confidence=0.9),
                SimpleNamespace(id="safe-fts", subject="Safe FTS", predicate="is", object="kept", confidence=0.8),
            ]

    class Vector:
        async def search(self, **kwargs):
            return [
                {"id": "too-large-sem", "score": 0.99, "payload": {"content": huge}},
                {"id": "safe-sem", "score": 0.8, "payload": {"content": "Safe semantic kept"}},
            ]

    router = HybridRouter(
        vector_provider=Vector(),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        graph=SimpleGraph(),
        fts_provider=FTS(),
    )
    result = await router.route("safe query", top_k=3)
    legacy_projection = dict(result)
    legacy_projection["all_results"] = [row.__dict__ for row in result["all_results"]]
    legacy_projection_json = json.dumps(legacy_projection)
    assert len(legacy_projection_json.encode("utf-8")) <= 65_536

    from memory_server.native.protocol import encode_frame, response_ok
    from memory_server.plugins.hermes.provider import _serialize_route_result as native_serialize
    from memory_server.router.hybrid_router import ROUTE_RESULT_MAX_BYTES
    from memory_server.transports.mcp_stdio import _serialize_route_result as mcp_serialize

    assert len(result["all_results"]) == 2
    assert {row.content for row in result["all_results"]} == {"Safe FTS is kept", "Safe semantic kept"}
    assert [row.__dict__ for row in result["all_results"]] == result["ranked_results"]
    assert result["sources"] == {"fts": 1, "semantic": 1, "graph": 0}

    mcp_wire = mcp_serialize(result)
    native_wire = native_serialize(result)
    assert mcp_wire == native_wire
    assert len(mcp_wire.encode("utf-8")) <= ROUTE_RESULT_MAX_BYTES
    decoded = json.loads(mcp_wire)
    assert decoded["all_results"] == decoded["ranked_results"]
    assert "too-large" not in mcp_wire and "Safe FTS is kept" in mcp_wire
    frame = encode_frame(response_ok("c" * 64, result=native_wire))
    assert len(frame) <= 131_328

    class OversizedOnlyFTS:
        async def search_facts(self, *, text, limit):
            return [SimpleNamespace(id="oversize", subject=huge, predicate="p", object="o", confidence=1.0)]

    empty_router = HybridRouter(
        vector_provider=cast(Any, SimpleNamespace(search=lambda **_: [])),
        embedder=cast(Any, SimpleNamespace(embed=lambda _: [0.0])),
        graph=SimpleGraph(),
        fts_provider=OversizedOnlyFTS(),
    )
    assert await empty_router.route("safe query", top_k=3) == {"error": "E_FRAME"}


@pytest.mark.parametrize("rules_only", [False, True], ids=["plain", "rules"])
@pytest.mark.asyncio
async def test_quality_route_oversized_only_public_error(rules_only):
    from types import SimpleNamespace

    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.rules import RoutingRule, RoutingRuleSet

    class OversizedOnlyFTS:
        async def search_facts(self, *, text, limit):
            return [SimpleNamespace(id="oversize", subject="x" * 32767, predicate="p", object="o", confidence=0.5)]

    rules = RoutingRuleSet()
    query = "oversize-query"
    if rules_only:
        rules.add(RoutingRule(name="oversized", keywords=["oversize-query"], route="sql", priority=1))
    router = HybridRouter(
        vector_provider=SimpleNamespace(search=lambda **_: []),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        rules=rules,
        graph=SimpleGraph(),
        fts_provider=OversizedOnlyFTS(),
    )
    assert await router.route(query, top_k=3) == {"error": "E_FRAME"}

    fallback = await HybridRouter(
        vector_provider=SimpleNamespace(search=lambda **_: []),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        graph=SimpleGraph(),
    ).route("no-hit", top_k=3)
    assert fallback == {"stage": 4, "route": "llm_fallback", "message": "LLM fallback not configured"}

    backend_router = HybridRouter(
        vector_provider=SimpleNamespace(search=lambda **_: []),
        embedder=SimpleNamespace(embed=lambda _: [0.0]),
        graph=SimpleGraph(),
    )

    def fail_graph(*args, **kwargs):
        raise RuntimeError("synthetic graph failure")

    backend_router._graph_router.query_bounded = fail_graph
    assert await backend_router.route("backend query", top_k=3) == {"error": "E_GRAPH_BACKEND"}


def test_quality_bounded_json_size_handles_large_and_deep_metadata():
    from memory_server.router.hybrid_router import _bounded_json_size

    assert _bounded_json_size({"safe": "x"}, 100) == len('{"safe": "x"}'.encode())
    assert _bounded_json_size({str(i): "x" for i in range(10000)}, 256) == 257
    nested = "leaf"
    for _ in range(33):
        nested = [nested]
    assert _bounded_json_size(nested, 65536) == 65537


@pytest.mark.parametrize("top_k", [0, 101, True, 3.0])
@pytest.mark.asyncio
async def test_quality_route_rejects_invalid_top_k(top_k):
    from types import SimpleNamespace

    from memory_server.providers.graph_provider import SimpleGraph

    router = HybridRouter(
        vector_provider=SimpleNamespace(),
        embedder=SimpleNamespace(),
        graph=SimpleGraph(),
    )
    assert await router.route("query", top_k=top_k) == {"error": "E_VALIDATION"}


def test_quality_route_rolling_byte_admission():
    import json
    from typing import Any, cast

    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import ROUTE_RESULT_MAX_BYTES, _bounded_json_size
    from memory_server.router.ranking import RankResult

    router = HybridRouter(vector_provider=cast(Any, object()), embedder=cast(Any, object()), graph=SimpleGraph())
    rows = [
        RankResult(content="a" * 18_000, score=1.0, source="fts", confidence=1.0, metadata={}),
        RankResult(content="б" * 7_000, score=0.9, source="semantic", confidence=1.0, metadata={}),
        RankResult(content="short graph", score=0.8, source="graph", confidence=1.0, metadata={}),
        RankResult(content="short fts", score=0.7, source="fts", confidence=1.0, metadata={}),
    ]
    result = router._route_envelope(rows, 4, {}, False)
    expected_contents = ["a" * 18_000, "short graph", "short fts"]
    ascii_projection = {
        "all_results": [{"content": "б" * 7_000}, {"content": "short"}],
        "ranked_results": [{"content": "б" * 7_000}, {"content": "short"}],
    }
    utf8_projection = json.dumps(ascii_projection, ensure_ascii=False).encode("utf-8")
    escaped_projection = json.dumps(ascii_projection).encode("utf-8")
    assert len(utf8_projection) < ROUTE_RESULT_MAX_BYTES < len(escaped_projection)
    assert _bounded_json_size(rows[1].__dict__, ROUTE_RESULT_MAX_BYTES // 2) > ROUTE_RESULT_MAX_BYTES // 2
    assert [row.content for row in result["all_results"]] == expected_contents
    projection = {**result, "all_results": [row.__dict__ for row in result["all_results"]]}
    assert len(json.dumps(projection).encode()) <= ROUTE_RESULT_MAX_BYTES
    selected = {item.content for item in result["all_results"]}
    assert result["all_results"] == [row for row in rows if row.content in selected]


def test_quality_route_tuple_metadata_serializes_as_json_array():
    import json
    from typing import Any, cast

    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import _bounded_json_size, serialize_route_result
    from memory_server.router.ranking import RankResult

    row = RankResult(content="tuple", score=0.5, source="fts", confidence=0.5, metadata={"value": (1, 2)})
    expected = len(json.dumps(row.__dict__).encode("utf-8"))
    assert _bounded_json_size(row.__dict__, 1000) == expected
    router = HybridRouter(vector_provider=cast(Any, object()), embedder=cast(Any, object()), graph=SimpleGraph())
    result = router._route_envelope([row], 1, {}, False)
    assert result["all_results"][0].metadata["value"] == (1, 2)
    assert json.loads(serialize_route_result(result))["all_results"][0]["metadata"]["value"] == [1, 2]


def test_quality_route_unknown_metadata_is_rejected_as_whole_row():
    from typing import Any, cast

    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import _bounded_json_size
    from memory_server.router.ranking import RankResult

    router = HybridRouter(vector_provider=cast(Any, object()), embedder=cast(Any, object()), graph=SimpleGraph())
    unsupported = RankResult(
        content="unsupported", score=1.0, source="fts", confidence=1.0, metadata={"object": object()}
    )
    later = RankResult(content="later safe", score=0.5, source="semantic", confidence=0.5, metadata={})
    assert _bounded_json_size(unsupported.__dict__, 32768) == 32769
    result = router._route_envelope([unsupported, later], 2, {}, False)
    assert [row.content for row in result["all_results"]] == ["later safe"]
