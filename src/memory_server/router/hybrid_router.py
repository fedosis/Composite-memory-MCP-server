"""Hybrid router — unified query routing across all backends.

Per ADR-005 routing priority:
1. Stage 1: RulesEngine (exact keyword match)
2. Stage 2: SemanticRouter (embedding similarity)
3. Stage 3: GraphRouter (entity relations)
4. Stage 4: LLM fallback (placeholder)

v0.6 Phase 6: route() uses RankMerger to merge and normalize results
from all three sources (FTS, semantic, graph) into a unified ranked
result set.
"""

from __future__ import annotations

import inspect
import json
import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from memory_server.application.errors import UnknownDependencyError
from memory_server.application.graph_service import retrieval_graph_budget
from memory_server.providers.embedding_provider import (
    EmbeddingProvider,
)
from memory_server.providers.graph_provider import SimpleGraph
from memory_server.router.embedding_router import _owner_scope_filter
from memory_server.router.graph_router import GraphRouter
from memory_server.router.ranking import RankMerger, RankResult
from memory_server.router.rules import RoutingRuleSet

if TYPE_CHECKING:
    from memory_server.providers.lancedb_provider import LanceDBProvider
    from memory_server.providers.qdrant_provider import QdrantProvider

logger = logging.getLogger(__name__)

DEFAULT_COLLECTION = "memories"
DEFAULT_TOP_K = 10
DEFAULT_SCORE_THRESHOLD = 0.0
ROUTE_RESULT_MAX_BYTES = 65_536
OWNER_SCOPED_PROJECTION_ERROR = (
    "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"
)

# Union type for vector providers. Keep runtime as Any so importing the router
# does not import optional vector backend packages in clean base installs.
if TYPE_CHECKING:
    VectorProvider = QdrantProvider | LanceDBProvider
else:
    VectorProvider = Any


Source = Literal["fts", "semantic", "graph"]
BackendCode = Literal["E_VECTOR_BACKEND", "E_GRAPH_BACKEND"]
FailureCode = Literal["E_CAPABILITY_UNAVAILABLE", "E_VECTOR_BACKEND", "E_GRAPH_BACKEND"]
RankCollector = Callable[[], Awaitable[list[RankResult]]]


def _bounded_json_size(value: Any, limit: int) -> int:
    """Return exact default JSON byte size, or limit+1 without unbounded dumps."""
    seen: set[int] = set()

    def add_string(value: str, remaining: int) -> int:
        if len(value) + 2 > remaining:
            return limit + 1
        size = 2
        for offset in range(0, len(value), 256):
            part = value[offset : offset + 256]
            size += len(json.dumps(part, ensure_ascii=True, allow_nan=False).encode("ascii")) - 2
            if size > remaining:
                return limit + 1
        return size

    def scalar_size(item: Any, remaining: int, *, key: bool = False) -> int:
        if isinstance(item, str):
            return add_string(item, remaining)
        if item is None or isinstance(item, bool):
            raw = json.dumps(item, ensure_ascii=True, allow_nan=False)
        elif isinstance(item, int):
            if item.bit_length() > max(1, remaining * 4):
                return limit + 1
            raw = json.dumps(item, ensure_ascii=True, allow_nan=False)
        elif isinstance(item, float):
            if not math.isfinite(item):
                return limit + 1
            raw = json.dumps(item, ensure_ascii=True, allow_nan=False)
        else:
            return limit + 1
        if key:
            raw = json.dumps(raw, ensure_ascii=True)
        size = len(raw.encode("ascii"))
        return size if size <= remaining else limit + 1

    def walk(item: Any, remaining: int, depth: int) -> int:
        if isinstance(item, (dict, list, tuple)):
            if depth >= 32:
                return limit + 1
            ident = id(item)
            if ident in seen:
                return limit + 1
            seen.add(ident)
            size = 2
            first = True
            iterator = item.items() if isinstance(item, dict) else enumerate(item)
            for key, child in iterator:
                if not first:
                    size += 2
                first = False
                if isinstance(item, dict):
                    key_size = scalar_size(key, remaining - size, key=True)
                    if key_size > remaining - size:
                        return limit + 1
                    size += key_size + 2
                child_size = walk(child, remaining - size, depth + 1)
                if child_size > remaining - size:
                    return limit + 1
                size += child_size
                if size > remaining:
                    return limit + 1
            seen.remove(ident)
            return size
        return scalar_size(item, remaining)

    if type(limit) is not int or limit < 0:
        return 0
    try:
        return walk(value, limit, 0)
    except (TypeError, ValueError, OverflowError, RecursionError):
        return limit + 1


def serialize_route_result(result: dict[str, Any]) -> str:
    """Serialize shared route/semantic payloads using the legacy JSON style."""
    if isinstance(result, dict) and "all_results" in result:
        result = dict(result)
        result["all_results"] = _route_rows_as_dicts(result["all_results"])
    return json.dumps(result)


def _route_rows_as_dicts(rows: Any) -> list[Any]:
    """Project public rank rows for JSON, retaining legacy duck-typed rows."""
    return [row if isinstance(row, dict) else row.__dict__ for row in rows]


class StrictSourceFailed(Exception):  # noqa: N818 - frozen public contract name
    def __init__(self, code: BackendCode) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class HybridOutcome:
    ranked: list[RankResult]
    failures: dict[Source, FailureCode]
    executed: set[Source]


async def collect_strict(
    *,
    fts: RankCollector | None,
    semantic: RankCollector | None,
    graph: RankCollector | None,
    merger: RankMerger,
    limit: int,
) -> HybridOutcome:
    failures: dict[Source, FailureCode] = {}
    executed: set[Source] = set()
    batches = []
    for source, callback in (("fts", fts), ("semantic", semantic), ("graph", graph)):
        batch = []
        if callback is None:
            failures[source] = "E_CAPABILITY_UNAVAILABLE"
        else:
            try:
                batch = await callback()
            except StrictSourceFailed as exc:
                if source == "fts":
                    raise
                failures[source] = exc.code
            else:
                executed.add(source)
        batches.append(batch)
    if not executed:
        for source in ("semantic", "graph"):
            if failures.get(source) in ("E_VECTOR_BACKEND", "E_GRAPH_BACKEND"):
                raise StrictSourceFailed(failures[source])
        raise UnknownDependencyError("retrieval sources")
    return HybridOutcome(merger.merge(*batches)[:limit], failures, executed)


class HybridRouter:
    """Unified query router across rules, semantic search, graph, and LLM fallback.

    Routes queries through 4 stages. The route() method uses RankMerger to
    merge results from FTS keyword search, semantic search, and graph search
    into a unified ranked result list.

    Args:
        vector_provider: LanceDBProvider or QdrantProvider for semantic search.
        embedder: EmbeddingProvider for text-to-vector conversion.
        rules: Optional RoutingRuleSet (uses defaults if not provided).
        graph: Optional SimpleGraph instance.
        collection: Default collection name.
    """

    def __init__(
        self,
        vector_provider: VectorProvider,
        embedder: EmbeddingProvider | None = None,
        rules: RoutingRuleSet | None = None,
        graph: SimpleGraph | None = None,
        collection: str = DEFAULT_COLLECTION,
        *,
        fts_provider: Any = None,
    ) -> None:
        if vector_provider is None or embedder is None or graph is None:
            raise ValueError("E_CAPABILITY_UNAVAILABLE")
        self._vector_provider = vector_provider
        self._embedder = embedder
        self._rules = rules or RoutingRuleSet.default()
        self._graph = graph
        self._graph_router = GraphRouter(graph=self._graph)
        self._collection = collection
        self._merger = RankMerger()
        # Legacy compositions omit FTS; daemon composition supplies it explicitly.
        self._fts_provider = fts_provider

    @staticmethod
    def _accepts_owner_scope(function: Any) -> bool:
        try:
            parameters = inspect.signature(function).parameters.values()
        except (TypeError, ValueError):
            return False
        return any(
            parameter.kind is inspect.Parameter.VAR_KEYWORD
            or (
                parameter.name == "owner_scope"
                and parameter.kind
                in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
            )
            for parameter in parameters
        )

    async def _require_owner_capable(self, owner_scope: str) -> None:
        vector_probe = getattr(self._vector_provider, "supports_owner_filter", None)
        if not callable(vector_probe):
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        try:
            vector_ok = vector_probe(self._collection)
            if inspect.isawaitable(vector_ok):
                vector_ok = await vector_ok
        except Exception:
            vector_ok = False
        if not vector_ok:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        graph_probe = getattr(self._graph_router, "supports_owner_filter", None)
        if not callable(graph_probe):
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        try:
            graph_ok = graph_probe()
            if inspect.isawaitable(graph_ok):
                graph_ok = await graph_ok
        except Exception:
            graph_ok = False
        if not graph_ok:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        if self._fts_provider is not None:
            fts_search = getattr(self._fts_provider, "search_facts", None)
            if not callable(fts_search) or not self._accepts_owner_scope(fts_search):
                raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)

    @property
    def fts_provider(self):
        """Get the FTS search provider (set externally)."""
        return self._fts_provider

    @fts_provider.setter
    def fts_provider(self, provider: Any) -> None:
        """Set the FTS search provider (e.g. SQLiteProvider)."""
        self._fts_provider = provider

    async def route(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> dict[str, Any]:
        """Route a query through all stages and merge results via RankMerger.

        Searches all 3 sources (FTS, semantic, graph) then uses RankMerger
        to normalize scores, deduplicate, and return a unified ranked list.

        Args:
            query: User query text.
            top_k: Max semantic results (default 10).
            score_threshold: Minimum similarity score (default 0.0).

        Returns:
            Dict with:
              - stage: winning stage (1-4)
              - route: winning route name
              - all_results: unified ranked list from RankMerger
              - ranked_results: list of RankResult dicts
              - sources: breakdown of results by source
              - total: total unique results
        """
        if owner_scope is not None:
            await self._require_owner_capable(owner_scope)
        if type(top_k) is not int or not 1 <= top_k <= 100:
            return {"error": "E_VALIDATION"}
        if not query or not query.strip():
            return self._llm_fallback(query)

        # Stage 1: RulesEngine (keyword-based exact match)
        rule_result = self._rules.evaluate(query)
        if rule_result is not None:
            logger.info(
                "routing rule matched",
            )
            # Even with a rule match, run all searches and merge
            try:
                all_ranked, saw_oversized = await self._search_all(
                    query, top_k, score_threshold, owner_scope=owner_scope
                )
            except StrictSourceFailed as exc:
                if exc.code == "E_GRAPH_BACKEND":
                    logger.warning("graph route backend failed")
                    return {"error": "E_GRAPH_BACKEND"}
                raise
            base = {
                "stage": 1,
                "route": "rules",
                "rule_match": {
                    "route": rule_result.route,
                    "rule_name": rule_result.rule_name,
                    "matched_keyword": rule_result.matched_keyword,
                },
            }
            return self._route_envelope(all_ranked, top_k, base, saw_oversized)

        # Search all sources and merge via RankMerger
        try:
            all_ranked, saw_oversized = await self._search_all(
                query, top_k, score_threshold, owner_scope=owner_scope
            )
        except StrictSourceFailed as exc:
            if exc.code == "E_GRAPH_BACKEND":
                logger.warning("graph route backend failed")
                return {"error": "E_GRAPH_BACKEND"}
            raise

        if not all_ranked:
            if saw_oversized:
                return {"error": "E_FRAME"}
            logger.info("routing no results")
            return self._llm_fallback(query)
        return self._route_envelope(all_ranked, top_k, {}, saw_oversized)

    def _route_envelope(
        self, rows: list[RankResult], top_k: int, base: dict[str, Any], saw_oversized: bool
    ) -> dict[str, Any]:
        ranked = list(rows)
        row_sizes = [_bounded_json_size(_route_rows_as_dicts([row])[0], ROUTE_RESULT_MAX_BYTES // 2) for row in ranked]

        def fits(index: int, current_count: int, accumulated_size: int) -> bool:
            headers = []
            for source, stage in (("fts", 1), ("semantic", 2), ("graph", 3)):
                empty = (
                    {**base, "all_results": [], "ranked_results": [], "total": 0}
                    if base
                    else {
                        "stage": stage,
                        "route": source,
                        "all_results": [],
                        "ranked_results": [],
                        "sources": {"fts": 0, "semantic": 0, "graph": 0},
                        "total": 0,
                    }
                )
                headers.append(_bounded_json_size(empty, ROUTE_RESULT_MAX_BYTES))
            size = row_sizes[index]
            return (
                size <= ROUTE_RESULT_MAX_BYTES // 2
                and max(headers) + 8 + accumulated_size + 2 * size + 4 * current_count <= ROUTE_RESULT_MAX_BYTES
            )

        if top_k >= 3:
            chosen: set[int] = set()
            represented: set[str] = set()
            accumulated_size = 0
            for index, row in enumerate(ranked):
                if row.source in represented:
                    continue
                if fits(index, len(chosen), accumulated_size):
                    chosen.add(index)
                    represented.add(row.source)
                    accumulated_size += 2 * row_sizes[index]
                    if len(chosen) == top_k:
                        break
        else:
            chosen = set()
            accumulated_size = 0
        if len(chosen) < top_k:
            for index, row in enumerate(ranked):
                if index in chosen:
                    continue
                if fits(index, len(chosen), accumulated_size):
                    chosen.add(index)
                    accumulated_size += 2 * row_sizes[index]
                    if len(chosen) == top_k:
                        break
        final = [row for index, row in enumerate(ranked) if index in chosen]
        if not final and saw_oversized:
            return {"error": "E_FRAME"}
        if rows and not final:
            return {"error": "E_FRAME"}
        if base:
            envelope = {
                **base,
                "all_results": final,
                "ranked_results": [row.__dict__ for row in final],
                "total": len(final),
            }
        else:
            sources = {"fts": 0, "semantic": 0, "graph": 0}
            for row in final:
                if row.source in sources:
                    sources[row.source] += 1
            stage = {"fts": 1, "semantic": 2, "graph": 3}.get(final[0].source, 4) if final else 4
            route = final[0].source if final else "llm_fallback"
            if not final:
                return self._llm_fallback("")
            envelope = {
                "stage": stage,
                "route": route,
                "all_results": final,
                "ranked_results": [row.__dict__ for row in final],
                "sources": sources,
                "total": len(final),
            }
        budget_envelope = dict(envelope)
        budget_envelope["all_results"] = _route_rows_as_dicts(envelope["all_results"])
        if _bounded_json_size(budget_envelope, ROUTE_RESULT_MAX_BYTES) > ROUTE_RESULT_MAX_BYTES:
            return {"error": "E_FRAME"}
        return envelope

    async def _search_all(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> tuple[list[RankResult], bool]:
        """Search all three sources (FTS, semantic, graph) and merge.

        Args:
            query: User query text.
            top_k: Max results per source.
            score_threshold: Min similarity score for semantic.

        Returns:
            Unified ranked list of RankResult, deduplicated and sorted.
        """
        if owner_scope is not None:
            await self._require_owner_capable(owner_scope)
        candidate_limit = min(100, 2 * top_k)
        saw_oversized = False
        fts_results: list[RankResult] = []
        semantic_results: list[RankResult] = []
        graph_results: list[RankResult] = []

        # FTS keyword search (if provider is configured)
        if self._fts_provider is not None:
            try:
                if owner_scope is None:
                    facts = await self._fts_provider.search_facts(text=query, limit=candidate_limit)
                else:
                    facts = await self._fts_provider.search_facts(
                        text=query, limit=candidate_limit, owner_scope=owner_scope
                    )
                if len(facts) > candidate_limit:
                    raise ValueError("FTS adapter exceeded candidate limit")
                bounded_facts = []
                for fact in facts:
                    fields = (
                        getattr(fact, "subject", None),
                        getattr(fact, "predicate", None),
                        getattr(fact, "object", None),
                    )
                    if all(type(value) is str for value in fields) and sum(map(len, fields)) + 2 > 32768:
                        saw_oversized = True
                        continue
                    bounded_facts.append(fact)
                fts_results = RankMerger.fts_from_facts(bounded_facts, query)
                logger.debug("FTS returned %d results", len(fts_results))
            except Exception as exc:
                if owner_scope is not None:
                    raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR) from exc
                logger.warning("FTS search failed")

        # Semantic search (embedding-based)
        try:
            vector = self._embedder.embed(query)
            search_kwargs: dict[str, Any] = {
                "collection": self._collection,
                "vector": vector,
                "limit": candidate_limit,
                "score_threshold": score_threshold,
            }
            if owner_scope is not None:
                search_kwargs["filter_"] = _owner_scope_filter(owner_scope)
            qdrant_results = await self._vector_provider.search(**search_kwargs)
            if len(qdrant_results) > candidate_limit:
                raise ValueError("semantic adapter exceeded candidate limit")
            semantic_rows = []
            for result in qdrant_results:
                if not isinstance(result, dict):
                    continue
                score = result.get("score")
                if isinstance(score, bool) or not isinstance(score, (int, float)) or not math.isfinite(score):
                    continue
                payload = result.get("payload", {})
                if isinstance(payload, dict):
                    content = payload.get("content")
                    if isinstance(content, str) and len(content) > 32768:
                        saw_oversized = True
                        continue
                    pieces = (payload.get("subject"), payload.get("predicate"), payload.get("object"))
                    if all(type(value) is str for value in pieces) and sum(map(len, pieces)) + 2 > 32768:
                        saw_oversized = True
                        continue
                semantic_rows.append(result)
            semantic_rows.sort(
                key=lambda result: (
                    -float(result["score"]),
                    result.get("id") if type(result.get("id")) is str else "",
                    (
                        result.get("payload", {}).get("content")
                        if isinstance(result.get("payload"), dict) and type(result["payload"].get("content")) is str
                        else ""
                    ),
                )
            )
            semantic_results = RankMerger.semantic_from_vector(semantic_rows)
            logger.debug("Semantic search returned %d results", len(semantic_results))
        except Exception as exc:
            if owner_scope is not None:
                raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR) from exc
            logger.warning("Semantic search failed")

        # Graph search (entity relation)
        try:
            budget = retrieval_graph_budget(candidate_limit)
            graph_kwargs: dict[str, Any] = {
                "max_nodes": budget.max_nodes,
                "max_edges": budget.max_edges,
                "max_pairs": budget.max_pairs,
                "max_depth": budget.max_depth,
                "partial": True,
            }
            if owner_scope is not None:
                graph_kwargs["owner_scope"] = owner_scope
            graph_result = self._graph_router.query_bounded(query, **graph_kwargs)
            entities = graph_result.get("entities", [])[:500]
            relations = graph_result.get("relations", [])[: 4 * candidate_limit]
            bounded_entities = []
            for entity in entities:
                if not isinstance(entity, dict):
                    continue
                name, ident = entity.get("name"), entity.get("id")
                if (type(name) is str and len(name) > 32768) or (type(ident) is str and len(ident) > 32768):
                    saw_oversized = True
                    continue
                bounded_entities.append(entity)
            bounded_relations = []
            for relation in relations:
                if not isinstance(relation, dict):
                    continue
                strings = tuple(relation.get(key) for key in ("source_name", "relation", "target_name"))
                if all(type(value) is str for value in strings) and sum(map(len, strings)) + 2 > 32768:
                    saw_oversized = True
                    continue
                bounded_relations.append(relation)
            graph_results = RankMerger.graph_from_router({"entities": bounded_entities, "relations": bounded_relations})
            graph_results.sort(
                key=lambda row: (
                    -row.score,
                    (0, row.metadata.get("id", ""))
                    if "id" in row.metadata
                    else (
                        1,
                        row.metadata.get("source_id", ""),
                        row.metadata.get("target_id", ""),
                        row.metadata.get("relation", ""),
                    ),
                )
            )
            graph_results = graph_results[:candidate_limit]
            logger.debug("Graph search returned %d results", len(graph_results))
        except Exception as exc:
            if owner_scope is not None:
                if isinstance(exc, RuntimeError) and str(exc).startswith("E_PROJECTION_UNAVAILABLE"):
                    raise
                raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR) from exc
            logger.warning("Graph search failed")
            raise StrictSourceFailed("E_GRAPH_BACKEND") from exc

        # Merge all results
        return self._merger.merge(fts_results, semantic_results, graph_results), saw_oversized

    # --- Graph integration helpers ---

    def sync_fact(self, subject: str, predicate: str, object: str) -> None:
        """Sync an extracted fact into the graph.

        Args:
            subject: Subject entity name.
            predicate: Relation/predicate.
            object: Object entity name.
        """
        self._graph_router.sync_fact(subject, predicate, object)

    def sync_decision(
        self,
        choice: str,
        reason: str,
        entities: list[str],
    ) -> None:
        """Sync an extracted decision into the graph.

        Args:
            choice: Decision choice text.
            reason: Decision reason.
            entities: List of entity names mentioned.
        """
        self._graph_router.sync_decision(choice, reason, entities)

    # --- Internal ---

    def _llm_fallback(self, query: str) -> dict[str, Any]:
        """Return a placeholder LLM fallback response.

        Args:
            query: Original query string.

        Returns:
            Fallback response dict.
        """
        return {
            "stage": 4,
            "route": "llm_fallback",
            "message": "LLM fallback not configured",
        }
