"""Transport-free graph retrieval application service."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal

from memory_server.application.contracts import GraphPolicy, GraphSearchCommand
from memory_server.application.errors import InvalidCommandError, UnknownDependencyError
from memory_server.providers.graph_provider import owner_visible, public_attributes
from memory_server.router.embedding_router import NativeSubmitter

OWNER_SCOPED_GRAPH_PROJECTION_ERROR = (
    "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable"
)


def _owner_capable(router: Any) -> bool:
    probe = getattr(router, "supports_owner_filter", None)
    if not callable(probe):
        return False
    try:
        return probe() is True
    except Exception:
        return False


@dataclass(frozen=True, slots=True)
class GraphBudget:
    max_nodes: int = 500
    max_edges: int = 1000
    max_pairs: int = 100
    max_depth: int = 4


def retrieval_graph_budget(candidate_limit: int) -> GraphBudget:
    return GraphBudget(max_nodes=500, max_edges=4 * candidate_limit, max_pairs=1, max_depth=1)


def _iterator_invalidated(exc: RuntimeError) -> bool:
    from memory_server.providers.graph_provider import SimpleGraph

    if str(exc) not in {"dictionary changed size during iteration", "dictionary keys changed during iteration"}:
        return False
    origin = exc.__traceback__
    if origin is None:
        return False
    while origin.tb_next is not None:
        origin = origin.tb_next
    frame = origin.tb_frame
    if frame.f_code is SimpleGraph.get_all_nodes.__code__:
        return True  # next(islice(_nodes.values())) in the partial node scan
    neighbors = SimpleGraph._get_neighbors_partial.__code__
    return (
        frame.f_code in neighbors.co_consts
        and frame.f_code.co_name == "charged"
        and type(frame.f_locals.get("iterator")) is type(iter({}.items()))
    )


@dataclass(frozen=True, slots=True)
class GraphOutcome:
    state: Literal["ok", "failed"]
    relations: tuple[dict[str, Any], ...]
    code: Literal["E_GRAPH_BACKEND"] | None


class GraphService:
    """Graph search orchestration over a borrowed graph router."""

    def __init__(
        self,
        get_graph_router: Callable[[], Awaitable[Any]] | None = None,
        *,
        policy: GraphPolicy | None = None,
    ) -> None:
        self._get_graph_router = get_graph_router
        self._policy = policy if policy is not None else GraphPolicy.capture()

    @property
    def policy(self) -> GraphPolicy:
        return self._policy

    async def search(self, command: GraphSearchCommand, *, owner_scope: str | None = None) -> dict:
        if self._get_graph_router is None:
            raise UnknownDependencyError("graph router")
        router = await self._get_graph_router()
        if owner_scope is not None and not _owner_capable(router):
            raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)
        graph = router.graph
        nodes: list[dict] = []
        edges: list[dict] = []
        paths: list[list[dict]] = []

        if command.relation_type:
            normalized_relation = command.relation_type.strip().lower()
            if owner_scope is None:
                matched_edges = graph.search_by_relation(normalized_relation)
            else:
                matched_edges = graph.search_by_relation(
                    normalized_relation, owner_scope=owner_scope
                )
            seen_nodes: dict[str, dict] = {}
            for edge in matched_edges:
                source_node = graph.get_node(edge.source_id)
                target_node = graph.get_node(edge.target_id)
                if source_node is not None:
                    seen_nodes[source_node.id] = {
                        "id": source_node.id,
                        "name": source_node.name,
                        "type": source_node.type,
                        "attributes": public_attributes(source_node.attributes),
                    }
                if target_node is not None:
                    seen_nodes[target_node.id] = {
                        "id": target_node.id,
                        "name": target_node.name,
                        "type": target_node.type,
                        "attributes": public_attributes(target_node.attributes),
                    }
                edges.append(
                    {
                        "source_id": edge.source_id,
                        "source_name": source_node.name if source_node is not None else edge.source_id,
                        "target_id": edge.target_id,
                        "target_name": target_node.name if target_node is not None else edge.target_id,
                        "relation": edge.relation,
                        "attributes": public_attributes(edge.attributes),
                    }
                )
            nodes = list(seen_nodes.values())
        elif command.entity_id:
            node = graph.get_node(command.entity_id)
            if node is not None and (owner_scope is None or owner_visible(node.attributes, owner_scope)):
                nodes.append(
                    {
                        "id": node.id,
                        "name": node.name,
                        "type": node.type,
                        "attributes": public_attributes(node.attributes),
                    }
                )
                if owner_scope is None:
                    neighbors = graph.get_neighbors(command.entity_id)
                else:
                    neighbors = graph.get_neighbors(command.entity_id, owner_scope=owner_scope)
                for neighbor_node, edge in neighbors:
                    nodes.append(
                        {
                            "id": neighbor_node.id,
                            "name": neighbor_node.name,
                            "type": neighbor_node.type,
                            "attributes": public_attributes(neighbor_node.attributes),
                        }
                    )
                    edges.append(
                        {
                            "source_id": edge.source_id,
                            "target_id": edge.target_id,
                            "relation": edge.relation,
                            "attributes": public_attributes(edge.attributes),
                        }
                    )
        elif command.source_id and command.target_id:
            if owner_scope is None:
                found_paths = graph.find_path(
                    command.source_id,
                    command.target_id,
                    max_depth=self._policy.graph_max_path_depth,
                )
            else:
                found_paths = graph.find_path(
                    command.source_id,
                    command.target_id,
                    max_depth=self._policy.graph_max_path_depth,
                    owner_scope=owner_scope,
                )
            for path in found_paths:
                paths.append([{"id": node.id, "name": node.name, "type": node.type} for node in path])
        elif command.query:
            if owner_scope is None:
                result = router.query(command.query)
            else:
                result = router.query(command.query, owner_scope=owner_scope)
            nodes = [
                (
                    {**entity, "attributes": public_attributes(entity["attributes"])}
                    if isinstance(entity, dict) and "attributes" in entity
                    else (dict(entity) if isinstance(entity, dict) else entity)
                )
                for entity in result.get("entities", [])
            ]
            edges = [
                (
                    {**edge, "attributes": public_attributes(edge["attributes"])}
                    if isinstance(edge, dict) and "attributes" in edge
                    else (dict(edge) if isinstance(edge, dict) else edge)
                )
                for edge in result.get("relations", [])
            ]
            paths = result.get("paths", [])

        return {"nodes": nodes, "edges": edges, "paths": paths}

    async def query_bounded(
        self,
        command: GraphSearchCommand,
        *,
        budget: GraphBudget | None = None,
        native: "NativeSubmitter",
        partial: bool = False,
        relation_limit: int | None = None,
        owner_scope: str | None = None,
    ) -> GraphOutcome:
        if any(getattr(command, field) for field in ("entity_id", "source_id", "target_id", "relation_type")):
            raise InvalidCommandError("bounded graph search accepts query only")
        if partial and (type(relation_limit) is not int or not 1 <= relation_limit <= 100):
            raise InvalidCommandError("partial graph search requires relation limit 1..100")
        if self._get_graph_router is None:
            raise UnknownDependencyError("graph router")
        try:
            router = await self._get_graph_router()
        except ValueError:
            raise UnknownDependencyError("graph router") from None
        if router is None:
            raise UnknownDependencyError("graph router")
        if owner_scope is not None and not _owner_capable(router):
            raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)
        limits = budget if budget is not None else GraphBudget()

        def run() -> GraphOutcome:
            from memory_server.providers.graph_provider import GraphBudgetExceeded

            try:
                query_kwargs: dict[str, Any] = {
                    "max_nodes": limits.max_nodes,
                    "max_edges": limits.max_edges,
                    "max_pairs": limits.max_pairs,
                    "max_depth": limits.max_depth,
                    **({"partial": True} if partial else {}),
                }
                if owner_scope is not None:
                    query_kwargs["owner_scope"] = owner_scope
                result = router.query_bounded(command.query, **query_kwargs)
                relations: list[dict[str, Any]] = []
                seen = set()
                graph = router.graph
                for relation in result.get("relations", ()):
                    if not isinstance(relation, dict):
                        continue
                    source_id = relation.get("source_id")
                    target_id = relation.get("target_id")
                    edge_relation = relation.get("relation")
                    if not all(isinstance(value, str) and value for value in (source_id, target_id, edge_relation)):
                        continue
                    source = graph.get_node(source_id)
                    target = graph.get_node(target_id)
                    if (
                        source is None
                        or target is None
                        or source.type != "entity"
                        or target.type != "entity"
                        or not isinstance(source.name, str)
                        or not source.name
                        or not isinstance(target.name, str)
                        or not target.name
                    ):
                        continue
                    if partial:
                        triple = (source.name, edge_relation, target.name)
                        if any(type(value) is not str or len(value) > 8192 for value in triple) or triple in seen:
                            continue
                        seen.add(triple)
                    relations.append(
                        {
                            "source_id": source.id,
                            "target_id": target.id,
                            "source_name": source.name,
                            "target_name": target.name,
                            "relation": edge_relation,
                        }
                    )
                    if partial and len(relations) == relation_limit:
                        break
                return GraphOutcome("ok", tuple(relations), None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                if isinstance(code, str) and code.startswith("E_RUNTIME_"):
                    raise
                if isinstance(exc, RuntimeError) and str(exc).startswith("E_PROJECTION_UNAVAILABLE"):
                    raise
                if partial and not (
                    isinstance(exc, GraphBudgetExceeded) or isinstance(exc, RuntimeError) and _iterator_invalidated(exc)
                ):
                    raise
                return GraphOutcome("failed", (), "E_GRAPH_BACKEND")

        handle = await native(run, kind="retrieval-graph")
        return await handle.result()
