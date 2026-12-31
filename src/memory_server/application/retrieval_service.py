"""Transport-free retrieval application services."""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, TypeVar

from memory_server.api.get_context import get_context
from memory_server.api.search import search
from memory_server.application.contracts import (
    ContextCommand,
    GraphSearchCommand,
    RetrievalPolicy,
    RouteCommand,
    SearchCommand,
    SemanticSearchCommand,
)
from memory_server.application.errors import UnknownDependencyError
from memory_server.application.graph_service import GraphOutcome, GraphService, retrieval_graph_budget
from memory_server.router.embedding_router import NativeSubmitter, SourceOutcome

logger = logging.getLogger(__name__)
_ContextOutcome = TypeVar("_ContextOutcome", SourceOutcome, GraphOutcome)

_MISSING_PROJECTION_MESSAGES = frozenset(
    {
        "E_PROJECTION_UNAVAILABLE: vector",
        "E_PROJECTION_UNAVAILABLE: embedder",
        "E_PROJECTION_UNAVAILABLE: graph_router",
        "E_PROJECTION_UNAVAILABLE: graph requires migration",
        "E_PROJECTION_UNAVAILABLE: graph is not bound",
        "E_PROJECTION_UNAVAILABLE: vector requires migration",
        "E_PROJECTION_UNAVAILABLE: vector is not bound",
        "E_PROJECTION_UNAVAILABLE: embedder is not bound",
        "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable",
        "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
    }
)


async def _context_outcome(work: Awaitable[_ContextOutcome]) -> _ContextOutcome | None:
    try:
        outcome = await work
    except UnknownDependencyError:
        return None
    except Exception as exc:
        code = getattr(exc, "code", None)
        if code in ("E_CAPABILITY_UNAVAILABLE", "E_PROJECTION_UNAVAILABLE") or (
            type(exc) is RuntimeError and code is None and str(exc) in _MISSING_PROJECTION_MESSAGES
        ):
            return None
        raise
    if outcome.state == "failed":
        logger.warning("%s", outcome.code)
    return outcome


class RetrievalService:
    """Application retrieval use cases over borrowed initialized dependencies."""

    def __init__(
        self,
        provider: Any,
        *,
        policy: RetrievalPolicy | None = None,
        get_embedding_router: Callable[[], Awaitable[Any]] | None = None,
        get_hybrid_router: Callable[[], Awaitable[Any]] | None = None,
        context_native: NativeSubmitter | None = None,
        context_graph: GraphService | None = None,
    ) -> None:
        self._provider = provider
        self._policy = policy if policy is not None else RetrievalPolicy.capture()
        self._get_embedding_router = get_embedding_router
        self._get_hybrid_router = get_hybrid_router
        self._context_native = context_native
        self._context_graph = context_graph

    @property
    def policy(self) -> RetrievalPolicy:
        return self._policy

    @staticmethod
    def _optional(value: str | None) -> str | None:
        return None if value == "" else value

    async def search(self, command: SearchCommand) -> dict:
        limit = self._policy.search_default_limit if command.limit is None else command.limit
        identity = command.caller_identity
        owner_scope = (
            identity.canonical if identity is not None and not command.all_owners else None
        )
        kwargs = dict(
            query=command.query,
            subject=self._optional(command.subject),
            predicate=self._optional(command.predicate),
            limit=limit,
            include_inactive=command.include_inactive,
            owner_scope=owner_scope,
            all_owners=command.all_owners,
        )
        if command.tags:
            kwargs["tags"] = list(command.tags)
        return await search(self._provider, **kwargs)

    async def get_context(self, command: ContextCommand) -> dict:
        max_results = self._policy.context_default_limit if command.max_results is None else command.max_results
        identity = command.caller_identity
        owner_scope = (
            identity.canonical if identity is not None and not command.all_owners else None
        )

        kwargs = dict(
            task=command.task,
            subject=self._optional(command.subject),
            max_results=max_results,
            include_inactive=command.include_inactive,
            overfetch_factor=self._policy.context_dedup_overfetch_factor,
            context_sources=(
                (lambda task, limit: self.context_sources(task, limit, owner_scope=owner_scope))
                if self._context_native is not None
                else None
            ),
            owner_scope=owner_scope,
            all_owners=command.all_owners,
        )
        if command.tags:
            kwargs["tags"] = list(command.tags)
        return await get_context(self._provider, **kwargs)

    async def context_sources(
        self, task: str, limit: int, *, owner_scope: str | None = None
    ) -> tuple[SourceOutcome | None, GraphOutcome | None]:
        native = self._context_native
        if native is None:
            return None, None
        semantic = await _context_outcome(
            self.gateway_semantic(
                SemanticSearchCommand(query=task, top_k=limit, score_threshold=None),
                native=native,
                owner_scope=owner_scope,
            )
        )
        graph = None
        if self._context_graph is not None:
            graph_kwargs: dict[str, Any] = {
                "native": native,
                "budget": retrieval_graph_budget(limit),
                "partial": True,
                "relation_limit": limit,
            }
            if owner_scope is not None:
                graph_kwargs["owner_scope"] = owner_scope
            graph = await _context_outcome(
                self._context_graph.query_bounded(GraphSearchCommand(query=task), **graph_kwargs)
            )
        return semantic, graph

    async def semantic_search(self, command: SemanticSearchCommand) -> dict:
        if self._get_embedding_router is None:
            raise UnknownDependencyError("embedding router")
        router = await self._get_embedding_router()
        top_k = self._policy.semantic_top_k if command.top_k is None else command.top_k
        score_threshold = (
            self._policy.semantic_score_threshold if command.score_threshold is None else command.score_threshold
        )

        return await router.route(
            query=command.query,
            top_k=top_k,
            score_threshold=score_threshold,
        )

    async def gateway_semantic_available(self) -> bool:
        if self._get_embedding_router is None:
            return False
        try:
            router = await self._get_embedding_router()
        except (ValueError, UnknownDependencyError):
            return False
        return router is not None

    async def gateway_semantic(
        self,
        command: SemanticSearchCommand,
        *,
        native: NativeSubmitter,
        owner_scope: str | None = None,
    ) -> SourceOutcome:
        if self._get_embedding_router is None:
            raise UnknownDependencyError("embedding router")
        try:
            router = await self._get_embedding_router()
        except ValueError:
            raise UnknownDependencyError("embedding router") from None
        if router is None:
            raise UnknownDependencyError("embedding router")
        return await router.search_outcome(
            command.query,
            top_k=self._policy.semantic_top_k if command.top_k is None else command.top_k,
            score_threshold=(
                self._policy.semantic_score_threshold if command.score_threshold is None else command.score_threshold
            ),
            native=native,
            owner_scope=owner_scope,
        )

    async def route(self, command: RouteCommand) -> dict:
        if self._get_hybrid_router is None:
            raise UnknownDependencyError("hybrid router")
        router = await self._get_hybrid_router()
        top_k = self._policy.semantic_top_k if command.top_k is None else command.top_k
        score_threshold = (
            self._policy.semantic_score_threshold if command.score_threshold is None else command.score_threshold
        )

        return await router.route(
            query=command.query,
            top_k=top_k,
            score_threshold=score_threshold,
        )
