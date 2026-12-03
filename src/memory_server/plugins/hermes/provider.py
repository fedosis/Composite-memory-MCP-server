"""HermesProvider — native MemoryProvider for CMMS.

Adapts CMMS (Composite Memory MCP Server) to the Hermes MemoryProvider ABC,
giving CMMS access to lifecycle hooks unavailable over MCP:
- prefetch: recall context before each turn
- sync_turn: persist turn observations asynchronously
- on_session_end / on_session_switch: session boundary hooks
- All 14 CMMS tools as native Hermes tool schemas

Uses a background event loop thread to bridge sync MemoryProvider ABC methods
with CMMS's async service layer (same pattern as Hindsight provider).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional

import prometheus_client
from storage.outbox import OutboxRepository

from memory_server.evaluation.metrics import metrics_registry
from memory_server.paths import (
    StorageLayout,
    StorageLayoutError,
    serialize_layout_redacted,
    validate_write_target,
)
from memory_server.plugins.hermes.config import HermesPluginConfig
from memory_server.plugins.hermes.llm_factory import (
    LLMExtractorFn,
    build_llm_extractor_from_cfg,
)
from memory_server.plugins.hermes.resolver import (
    ExtractorRuntimeConfig,
    resolve_extractor_settings,
)
from memory_server.plugins.hermes.writer import WriterBacklogError, WriterQueue
from memory_server.settings import get_settings
from memory_server.storage_lock import RuntimeStorageLock, open_directory_nofollow

if TYPE_CHECKING:
    from memory_server.application.retrieval_service import RetrievalService

logger = logging.getLogger(__name__)

_outbox_pending = prometheus_client.Gauge("cmms_outbox_pending", "Pending outbox entries", registry=metrics_registry)
_outbox_failed = prometheus_client.Gauge("cmms_outbox_failed", "Failed outbox entries", registry=metrics_registry)


async def _update_outbox_metrics(provider: "HermesProvider") -> None:
    async with await provider._provider._get_session() as session:
        repository = OutboxRepository(session)
        _outbox_pending.set(await repository.get_pending_count())
        _outbox_failed.set(await repository.get_failed_count())


PROJECTION_MIGRATION_HINT = "Run `memory-server migrate-profile-storage` to rebuild unavailable projections."


def _projection_error(exc: BaseException) -> str | None:
    """Return the stable public payload for a projection-unavailable failure."""
    message = str(exc)
    if not message.startswith("E_PROJECTION_UNAVAILABLE"):
        return None
    return json.dumps(
        {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": message,
            "hint": PROJECTION_MIGRATION_HINT,
        }
    )


# ---------------------------------------------------------------------------
# Default config
# ---------------------------------------------------------------------------

# Single source: the Settings default. Kept under the original name for
# any external import compatibility.
DEFAULT_DB_URL = get_settings().db_url


HermesRuntimeBridge = None
HermesRuntimeHooks = None
_hermes_runtime_config = None


def _get_loop():
    _bind_adapter_symbols()
    return _get_loop()


def _run_async(coro, timeout: float = 30.0):
    _bind_adapter_symbols()
    return _run_async(coro, timeout=timeout)


def _supports_background_outbox(db_url: str) -> bool:
    _bind_adapter_symbols()
    return _supports_background_outbox(db_url)


def _bind_adapter_symbols(
    _stub_get_loop=_get_loop,
    _stub_run_async=_run_async,
    _stub_supports=_supports_background_outbox,
) -> None:
    # Bind each name only while it is still this module's placeholder/stub so a
    # pre-initialize monkeypatch of a provider global survives initialize().
    import memory_server.transports.hermes as hermes_transport

    g = globals()
    if g["_get_loop"] is _stub_get_loop:
        g["_get_loop"] = hermes_transport._get_loop
    if g["_run_async"] is _stub_run_async:
        g["_run_async"] = hermes_transport._run_async
    if g["_supports_background_outbox"] is _stub_supports:
        g["_supports_background_outbox"] = hermes_transport._supports_background_outbox
    if g["_hermes_runtime_config"] is None:
        g["_hermes_runtime_config"] = hermes_transport._hermes_runtime_config
    if g["HermesRuntimeBridge"] is None:
        g["HermesRuntimeBridge"] = hermes_transport.HermesRuntimeBridge
    if g["HermesRuntimeHooks"] is None:
        g["HermesRuntimeHooks"] = hermes_transport.HermesRuntimeHooks


def _resolve_cmms_data_path(
    provider: "HermesProvider",
    relative_path: str,
    *,
    env_var: str | None = None,
) -> Path:
    """Deprecated lookup shim: only known frozen members, never a path join."""
    layout = provider._storage_layout
    if layout is None:
        raise RuntimeError("storage layout is not initialized")
    cfg = provider._config
    graph_names = {"data/graph.json", str(layout.graph_snapshot_path)}
    vector_names = {"data/lancedb", str(layout.vector.local_path)}
    if cfg is not None:
        graph_names.add(str(cfg.graph_snapshot_path))
        vector_names.add(str(cfg.lancedb_path))
    if env_var in {"MEMORY_SERVER_GRAPH_SNAPSHOT_PATH", "MEMORY_GRAPH_SNAPSHOT_PATH"} or relative_path in graph_names:
        return layout.graph_snapshot_path
    if relative_path in vector_names and layout.vector.local_path is not None:
        return layout.vector.local_path
    raise ValueError("unknown frozen storage member")


def _prepare_store_path(provider: "HermesProvider", path: Path) -> None:
    layout = provider._storage_layout
    if layout is None:
        raise RuntimeError("storage layout is not initialized")
    validate_write_target(layout, path)
    with open_directory_nofollow(path.parent, create=True):
        validate_write_target(layout, path)


async def _get_graph(provider: "HermesProvider"):
    """Return a snapshot-backed graph instance for Hermes audit/tools."""
    if provider._storage_layout is None:
        raise RuntimeError("storage layout is not initialized")
    if "graph" in provider._storage_layout.unavailable_projections:
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: graph requires migration")
    if provider._graph is None:
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: graph is not bound")
    return provider._graph


async def _get_vector_provider(provider: "HermesProvider"):
    """Resolve the active vector backend for Hermes audit/tools."""
    if provider._storage_layout is None:
        raise RuntimeError("storage layout is not initialized")
    if "vector" in provider._storage_layout.unavailable_projections:
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: vector requires migration")
    backend = provider._storage_layout.vector.backend

    if backend == "qdrant":
        if provider._qdrant is None:
            raise RuntimeError("E_PROJECTION_UNAVAILABLE: vector is not bound")
        return provider._qdrant
    if provider._lancedb is None:
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: vector is not bound")
    return provider._lancedb


async def _get_embedder(provider: "HermesProvider"):
    """Resolve the active embedding provider for Hermes tools/workers."""
    if provider._embedder is None:
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: embedder is not bound")
    return provider._embedder


def _serialize_route_result(result: dict[str, Any]) -> str:
    """Serialize route results, converting RankResult objects to plain dicts."""
    from memory_server.router.hybrid_router import serialize_route_result

    return serialize_route_result(result)


async def _build_auditor(provider: "HermesProvider"):
    """Assemble a MemoryAuditor over persisted CMMS state for Hermes tools."""
    from memory_server.evaluation.auditor import (
        MemoryAuditor,
        collect_persisted_audit_state,
    )
    from memory_server.evaluation.confidence import ConfidenceEngine
    from memory_server.evaluation.validator import Validator

    graph = await _get_graph(provider)
    vector_provider = await _get_vector_provider(provider)
    persisted = await collect_persisted_audit_state(
        sqlite=provider._provider,
        vector_provider=vector_provider,
    )
    return MemoryAuditor(
        validator=Validator(),
        confidence_engine=ConfidenceEngine(),
        graph=graph,
        sqlite=provider._provider,
        qdrant=vector_provider,
        receipt_ids=persisted["receipt_ids"],
        sqlite_counts=persisted["sqlite_counts"],
        vector_point_count=persisted["vector_point_count"],
        persisted_records=persisted["records"],
    )


# ---------------------------------------------------------------------------
# HermesProvider
# ---------------------------------------------------------------------------


class HermesProvider:
    """Native Hermes MemoryProvider for CMMS.

    Bridges the sync MemoryProvider ABC with CMMS's async service layer.
    Uses a background event loop thread for all async operations.

    Tool naming: CMMS tools are exposed WITHOUT the ``mcp_`` prefix
    (e.g. ``search``, ``remember``, ``get_context``).

    Lifecycle:
        1. initialize(session_id, **kwargs) — start engine, writer queue
        2. prefetch(query) — recall context for the upcoming turn
        3. sync_turn(...) — queue turn for async persistence
        4. get_tool_schemas() — return 14 native tool schemas
        5. handle_tool_call(name, args) — route to CMMS service
        6. on_session_switch() / on_session_end() — flush writer queue
        7. shutdown() — clean exit
    """

    name = "memory_server"

    def __init__(self):
        self._initialized = False
        self._bridge = None
        self._shut_down = False
        self._provider: Any | None = None  # SQLiteProvider
        self._qdrant: Any | None = None
        self._lancedb: Any | None = None
        self._embedder: Any | None = None
        self._graph: Any | None = None
        self._router: Any | None = None
        self._hybrid_router: Any | None = None
        self._writer: WriterQueue | None = None
        self._outbox_worker: Any | None = None
        self._outbox_task: asyncio.Task | None = None
        self._config: HermesPluginConfig | None = None
        self._storage_layout: StorageLayout | None = None
        self._root_lock: RuntimeStorageLock | None = None
        self._projection_degraded_reason: str | None = None
        # B3b: cached extraction state — THE one Settings instance (step 2),
        # the frozen resolver result (step 4), and the cached callable or None
        # (step 5; None = regex mode — a VALUE, never substituted). Invariant:
        # whenever self._provider is non-None, self._extractor_runtime is
        # non-None; self._llm_extractor may legitimately be None.
        self._settings: Any | None = None  # THE one Settings instance (step 2)
        self._extractor_runtime: ExtractorRuntimeConfig | None = None  # frozen resolver result (step 4)
        self._llm_extractor: LLMExtractorFn | None = None  # cached callable or None (step 5)
        self._outbox_stop_failed: bool = False  # fail-closed marker AND poison flag (§3)
        self._cleanup_failed: bool = False  # close-failure marker (§3.1/§3.4 — T15)
        self._hermes_home: str = ""
        self._session_id: str = ""
        self._context_cache: dict[str, Any] = {}
        # HERM-3/4: generation guard for the async prefetch/context pipeline.
        # Every queued load carries a token = (session, generation, seq):
        #   * generation is bumped on every session switch — a load started
        #     for the previous session can never publish into the new one;
        #   * seq is monotonic per provider — when a NEWER load has already
        #     published, an older in-flight load is dropped ("устаревший task
        #     не публикуется"), so a slow A never overwrites a fast B;
        #   * cache entries are tagged with the query+session they were
        #     computed for, so prefetch() never serves one query's context to
        #     another ("cache не выдаётся чужому запросу").
        self._prefetch_generation: int = 0
        self._prefetch_seq: int = 0
        self._prefetch_tasks: dict[int, Any] = {}  # seq -> asyncio.Task

    # ------------------------------------------------------------------
    # Core lifecycle
    # ------------------------------------------------------------------

    def is_available(self) -> bool:
        """Return True if CMMS dependencies are available.

        After Hermes v0.19, ``is_available()`` is called during discovery
        *before* ``initialize()``.  The method must return ``True`` when
        the CMMS package can be imported (dependencies are present) even
        if the provider hasn't been started yet, and ``False`` only when
        the dependency is genuinely missing or the provider was shut down.

        Does NOT perform DB or network I/O — only checks importability.
        """
        if self._outbox_stop_failed:  # T12 poison guard (NEW)
            return False
        if self._cleanup_failed:  # T15/T17 CLOSE_FAILED guard (NEW)
            return False
        runtime = getattr(getattr(self, "_bridge", None), "runtime", None)
        if runtime is not None and runtime.state == "FAILED":
            return False
        if self._initialized:
            return self._provider is not None
        if self._shut_down:
            return False
        try:
            import memory_server  # noqa: F401

            return True
        except ImportError:
            return False

    def initialize(self, session_id: str, **kwargs) -> None:
        """Initialize the CMMS provider, writer queue, and services.

        kwargs:
            hermes_home (str): The active HERMES_HOME directory path.
            platform (str): "cli", "telegram", "discord", etc.
            agent_context (str): "primary", "subagent", etc.
        """
        if self._initialized:
            logger.debug("HermesProvider already initialized for session %s", session_id)
            return
        if self._outbox_stop_failed:  # T11 poison guard
            raise RuntimeError("cannot re-initialize while outbox stop failed / live task retained")
        if self._cleanup_failed:  # T17 close-failed guard
            raise RuntimeError("cannot re-initialize while cleanup failed / resources retained")

        # Allow re-initialization after a previous shutdown / failed init.
        self._shut_down = False
        self._session_id = session_id
        self._hermes_home = kwargs.get("hermes_home", "")

        try:
            _bind_adapter_symbols()
            # STEP 1 — config. When MEMORY_SERVER_DB_URL is unset and
            # data["db_url"] is falsy, HermesPluginConfig.from_dict invokes the
            # config-module get_settings alias (config.py:96-99 internal
            # fallback) — a first-class participant in the identity proof.
            config_data = kwargs.get("config", {}) or {}
            self._config = HermesPluginConfig.from_dict(config_data)

            self._settings = get_settings()

            # Freeze one coherent layout before opening or creating any store.
            if self._config.storage_mode == "profile" and not self._hermes_home.strip():
                if self._config.db_url.strip().lower() in {"sqlite+aiosqlite://", "sqlite+aiosqlite:///:memory:"}:
                    self._config.storage_mode = "standalone"
                else:
                    raise StorageLayoutError("E_HERMES_HOME_REQUIRED", "hermes_home is required in profile mode")
            self._storage_layout = self._config.resolve_storage_layout(
                hermes_home=self._hermes_home, settings=self._settings
            )
            self._projection_degraded_reason = "; ".join(self._storage_layout.compatibility) or None
            self._root_lock = None
            if self._storage_layout.sqlite.local_path is not None:
                _prepare_store_path(self, self._storage_layout.sqlite.local_path)

            # SQLiteProvider(busy_timeout_ms=60000) BEFORE await initialize().
            db_url = self._storage_layout.sqlite.effective_url

            # STEP 4 — resolver EXACTLY once; frozen result cached.
            self._extractor_runtime = resolve_extractor_settings(self._config, self._settings)

            # STEP 5 — factory AT MOST once; callable or None cached.
            self._llm_extractor = build_llm_extractor_from_cfg(self._extractor_runtime, hermes_home=self._hermes_home)

            start_outbox = not self._storage_layout.unavailable_projections and _supports_background_outbox(db_url)
            config = _hermes_runtime_config(self._storage_layout, self._settings)
            hooks = HermesRuntimeHooks()
            hooks.bind_generation(self._bump_prefetch_generation)
            self._bridge = HermesRuntimeBridge(
                layout=self._storage_layout,
                settings=self._settings,
                config=config,
                hooks=hooks,
                profile_id=str(self._storage_layout.data_root),
                write_callback=self._handle_batch_write,
                flush_interval=self._config.writer.flush_interval,
                max_batch=self._config.writer.max_batch,
                start_outbox=start_outbox,
            )
            runtime = _run_async(self._bridge.start(), timeout=60.0)
            deps = runtime.dependencies
            self._provider = deps.sqlite
            self._graph = deps.graph
            self._embedder = deps.embedder
            vector = deps.vector
            if vector is not None and type(vector).__name__ == "LanceDBProvider":
                self._lancedb = vector
                self._qdrant = None
            else:
                self._qdrant = vector
                self._lancedb = None
            self._writer = self._bridge.writer
            self._outbox_worker = deps.outbox_worker
            self._outbox_task = self._bridge.worker_task
            self._initialized = True
            report = serialize_layout_redacted(self._storage_layout)
            logger.log(
                logging.WARNING
                if self._storage_layout.compatibility or self._storage_layout.mode == "shared"
                else logging.INFO,
                "cmms.storage_layout %s",
                report,
            )
        except Exception:
            logger.exception("HermesProvider: initialization failed — rolling back")
            try:
                if getattr(self, "_bridge", None) is not None:
                    report = _run_async(self._bridge.close(), timeout=30.0)
                    if report.lock_retained or report.retained_resources or report.code is not None:
                        self._cleanup_failed = True
                self._initialized = False
            except Exception:
                self._cleanup_failed = True
                self._initialized = False
            else:
                runtime = getattr(getattr(self, "_bridge", None), "runtime", None)
                if not self._cleanup_failed and (runtime is None or runtime.lock is None):
                    self._extractor_runtime = None
                    self._llm_extractor = None
                    self._settings = None
            raise

    def _require_provider(self):
        """Return the initialized SQLite provider or fail fast."""
        if self._outbox_stop_failed or self._cleanup_failed:
            raise RuntimeError(
                "HermesProvider cleanup failed (close-failed); resources retained — call shutdown() to retry"
            )
        runtime = getattr(getattr(self, "_bridge", None), "runtime", None)
        if runtime is not None and runtime.state == "FAILED":
            raise RuntimeError(
                "HermesProvider cleanup failed (close-failed); resources retained — call shutdown() to retry"
            )
        if self._provider is None:
            raise RuntimeError("HermesProvider is not initialized")
        return self._provider

    def shutdown(self) -> None:
        """Flush writer queue and close the database connection (reverse order)."""
        if self._shut_down:
            return
        logger.info("HermesProvider: shutting down")
        try:
            report = _run_async(self._bridge.close(), timeout=30.0) if getattr(self, "_bridge", None) else None
        except Exception:
            self._cleanup_failed = True
            self._outbox_stop_failed = True
            self._initialized = False
            raise
        runtime = getattr(getattr(self, "_bridge", None), "runtime", None)
        retained = report is not None and (
            report.lock_retained or report.retained_resources or (report.code not in {None, "E_RUNTIME_FLUSH_FAILED"})
        )
        if retained or (runtime is not None and runtime.state == "FAILED"):
            self._cleanup_failed = True
            self._outbox_stop_failed = True
            self._initialized = False
            raise RuntimeError("cleanup failed; resources retained (close-failed)")
        self._provider = self._writer = self._outbox_worker = self._outbox_task = None
        self._qdrant = self._lancedb = self._embedder = self._graph = None
        self._extractor_runtime = self._llm_extractor = self._settings = None
        self._cleanup_failed = False
        self._outbox_stop_failed = False
        self._shut_down = True
        self._initialized = False
        self._context_cache.clear()
        logger.info("HermesProvider: shutdown complete")

    # ------------------------------------------------------------------
    # System prompt / context injection
    # ------------------------------------------------------------------

    def system_prompt_block(self) -> str:
        """Return static instructions for the system prompt.

        Tells the model about CMMS capabilities.
        """
        return (
            "You have access to the Composite Memory MCP Server (CMMS) as a native "
            "memory provider. Use these tools to store and retrieve information "
            "across sessions: search, remember, learn, get_context, semantic_search, "
            "graph_search, route, audit, metrics, set_belief, get_belief, "
            "resolve_conflict, reflect.\n"
        )

    def _max_facts(self) -> int:
        """Return the configured max facts for context injection (default 5)."""
        if self._config is not None:
            return max(1, int(getattr(self._config, "max_facts", 5) or 5))
        return 5

    def queue_prefetch(self, query: str, *, session_id: str = "") -> None:
        """Queue a background context load for the NEXT turn.

        Non-blocking — schedules the async load on the background loop.
        The result is cached and returned by the next prefetch() call.

        Generation guard (HERM-3/4): the load captures the current
        (session, generation, seq) token. If the session switches or a newer
        load is queued before this one finishes, its result is dropped at
        publish time instead of polluting the context cache.
        """
        if not self._provider:
            return
        if self._cleanup_failed:  # CLOSE_FAILED fail-closed guard (NEW)
            return
        effective_session = session_id or self._session_id
        try:
            loop = _get_loop()
            seq = self._prefetch_seq
            self._prefetch_seq = seq + 1
            gen = self._prefetch_generation

            def _factory():
                return self._queue_prefetch_async(
                    query,
                    session=effective_session,
                    gen=gen,
                    seq=seq,
                    max_results=self._max_facts(),
                )

            def _schedule() -> None:
                task = self._bridge.spawn_prefetch(_factory)
                self._prefetch_tasks[seq] = task

            loop.call_soon_threadsafe(_schedule)
        except Exception:
            logger.exception("HermesProvider: queue_prefetch failed")

    def _bump_prefetch_generation(self) -> None:
        self._prefetch_generation += 1

    def _cancel_prefetch_tasks(self) -> None:
        """Cancel in-flight background prefetch loads (test/utility seam).

        DANGER: only safe for loads that are NOT parked inside an async
        SQLAlchemy call — cancelling there leaks the checked-out connection
        and hangs engine.dispose() at shutdown. Lifecycle paths
        (on_session_switch/shutdown) therefore use logical invalidation via
        the generation counter instead of this method. Thread-safe:
        ``asyncio.Task.cancel()`` only schedules cancellation on the owning
        loop.
        """
        tasks = list(self._prefetch_tasks.values())
        self._prefetch_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()

    def prefetch(self, query: str, *, session_id: str = "") -> str:
        """Recall relevant context for the upcoming turn.

        Returns cached context from the PREVIOUS queue_prefetch() call, but
        only when it was computed for the SAME query and session (HERM-3/4:
        cache is never handed to a different query). If the cached context
        does not match, triggers a synchronous load as fallback.
        Fast — never blocks on I/O when the cache hits.
        """
        if not self._provider:
            return ""
        if self._cleanup_failed:  # CLOSE_FAILED fail-closed guard (NEW)
            return ""

        effective_session = session_id or self._session_id

        # Return cached context only for the exact (query, session) it was
        # computed for — a stale entry from another query/session is never
        # served to this request.
        cached = self._context_cache.get("prefetch")
        if isinstance(cached, dict):
            entry_text = cached.get("text", "")
            if entry_text and cached.get("query") == query and cached.get("session") == effective_session:
                return entry_text

        # Fallback: sync load (first turn, no prior queue_prefetch, or the
        # cache belongs to a different query/session)
        try:
            result = _run_async(
                self._prefetch_async(query, max_results=self._max_facts()),
                timeout=10.0,
            )
            if result:
                return result
        except Exception:
            logger.exception("HermesProvider: prefetch failed")
            return ""

        return ""

    async def _queue_prefetch_async(
        self,
        query: str,
        *,
        session: str = "",
        gen: int | None = None,
        seq: int | None = None,
        max_results: int = 5,
    ) -> None:
        """Async prefetch that caches result in _context_cache.

        Generation-guarded publish (HERM-3/4):
          * a cancelled load never publishes;
          * a load whose (session, generation) is stale never publishes;
          * an older load never overwrites a newer load's cache entry.
        """
        if gen is None:
            gen = self._prefetch_generation
        if seq is None:
            seq = self._prefetch_seq

        try:
            result = await self._prefetch_async(query, max_results=max_results)
        except asyncio.CancelledError:
            logger.debug(
                "HermesProvider: prefetch load seq=%s cancelled — not publishing",
                seq,
            )
            return
        except Exception:
            logger.exception("HermesProvider: async prefetch failed for query %r", query)
            return
        if not result:
            return

        effective_session = session or self._session_id
        if gen != self._prefetch_generation:
            logger.debug(
                "HermesProvider: dropping stale prefetch (gen %s != %s)",
                gen,
                self._prefetch_generation,
            )
            return
        if effective_session != self._session_id:
            logger.debug(
                "HermesProvider: dropping prefetch for stale session %r (current %r)",
                effective_session,
                self._session_id,
            )
            return

        entry = self._context_cache.get("prefetch")
        if isinstance(entry, dict) and entry.get("session") == effective_session and entry.get("seq", -1) > seq:
            logger.debug(
                "HermesProvider: dropping superseded prefetch load seq=%s (newer seq=%s already published)",
                seq,
                entry.get("seq"),
            )
            return

        self._context_cache["prefetch"] = {
            "query": query,
            "session": effective_session,
            "seq": seq,
            "text": result,
        }

    def _context_retrieval(self) -> RetrievalService:
        from memory_server.application.contracts import RetrievalPolicy
        from memory_server.application.graph_service import GraphService
        from memory_server.application.retrieval_service import RetrievalService
        from memory_server.router.embedding_router import EmbeddingRouter
        from memory_server.router.graph_router import GraphRouter

        provider = self._require_provider()
        policy = RetrievalPolicy.capture(self._settings)
        if self._bridge is None:
            return RetrievalService(provider, policy=policy)
        config = self._config
        assert config is not None  # initialized alongside the bridge

        async def embedding_router():
            return EmbeddingRouter(
                vector_provider=await _get_vector_provider(self),
                embedder=await _get_embedder(self),
                collection=config.vector_collection,
            )

        async def graph_router():
            return GraphRouter(await _get_graph(self))

        return RetrievalService(
            provider,
            policy=policy,
            get_embedding_router=embedding_router,
            context_native=self._bridge.runtime.submit_native,
            context_graph=GraphService(graph_router),
        )

    async def _prefetch_async(self, query: str, max_results: int = 5) -> str:
        """Async prefetch implementation.

        Calls the borrowed context service and returns a formatted block.
        """
        from memory_server.application.contracts import ContextCommand
        from memory_server.application.retrieval_candidates import finite_number

        if not query:
            return ""

        context = await self._context_retrieval().get_context(
            ContextCommand(task=query, max_results=max_results),
        )

        if not context.get("facts") and not context.get("decisions"):
            return ""

        # Filter by minimum confidence
        min_confidence = 0.8

        def qualifies(row):
            confidence = row.get("confidence")
            return finite_number(confidence) and confidence >= min_confidence

        filtered_facts = [f for f in context.get("facts", []) if qualifies(f)]
        filtered_decisions = [d for d in context.get("decisions", []) if qualifies(d)]

        if not filtered_facts and not filtered_decisions:
            return ""

        # Format as a system prompt block
        lines: list[str] = []
        lines.append("--- Memory Context ---")
        for fact in filtered_facts:
            lines.append(
                f"  {fact.get('subject', '?')} {fact.get('predicate', '?')} "
                f"{fact.get('object', '?')}"
                f" (confidence: {fact['confidence']:.2f})"
            )
        if filtered_decisions:
            lines.append("  Decisions:")
            for dec in filtered_decisions:
                lines.append(f"    - {dec.get('context', '?')}: {dec.get('choice', '?')}")
        lines.append("--- End Memory Context ---")

        return "\n".join(lines)

    # ------------------------------------------------------------------
    # Turn sync (non-blocking)
    # ------------------------------------------------------------------

    def sync_turn(
        self,
        user_content: str,
        assistant_content: str,
        *,
        session_id: str = "",
        messages: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        """Queue a completed turn for async persistence.

        Does NOT block — the write happens via the WriterQueue background task.
        """
        if not self._writer or not self._provider:
            return

        turn_data = {
            "user_content": user_content,
            "assistant_content": assistant_content,
            "session_id": session_id or self._session_id,
            "timestamp": time.time(),
        }
        turn_messages = messages if messages is not None else turn_data

        _run_async(
            self._writer.add_turn(turn_messages, turn_id=session_id or self._session_id),
            timeout=5.0,
        )

        # Queue background prefetch for the next turn
        if user_content:
            self.queue_prefetch(user_content, session_id=session_id)

    # ------------------------------------------------------------------
    # Session hooks
    # ------------------------------------------------------------------

    def on_session_end(self, messages: List[Dict[str, Any]]) -> None:
        """Flush the writer queue when a session ends."""
        if not self._writer:
            return
        logger.info("HermesProvider: session ended — flushing writer queue")
        try:
            _run_async(self._writer.flush(), timeout=30.0)
        except Exception:
            logger.exception("HermesProvider: on_session_end flush failed")

    def on_session_switch(
        self,
        new_session_id: str,
        *,
        parent_session_id: str = "",
        reset: bool = False,
        rewound: bool = False,
        **kwargs,
    ) -> None:
        """Flush writer queue and clear per-session cache on session switch."""
        if not self._writer:
            return

        logger.info(
            "HermesProvider: session switch %s -> %s (reset=%s, rewound=%s)",
            self._session_id,
            new_session_id,
            reset,
            rewound,
        )

        # Flush pending writes
        try:
            _run_async(self._writer.flush(), timeout=30.0)
        except Exception:
            logger.exception("HermesProvider: on_session_switch flush failed")

        # HERM-3/4 session invalidation: bump the generation and drop the
        # session-bound cache entry. In-flight loads started for the previous
        # session see the bumped generation at publish time and are dropped.
        # NOTE: we intentionally do NOT hard-cancel those loads here — a load
        # may be parked inside an async SQLAlchemy call, and cancelling it
        # mid-await leaks the checked-out connection (engine.dispose() then
        # hangs at shutdown). Logical invalidation is safe and sufficient.
        self._prefetch_generation += 1
        self._context_cache.pop("prefetch", None)

        # Update session state
        self._session_id = new_session_id
        if reset:
            self._context_cache.clear()

    # ------------------------------------------------------------------
    # Tool surface
    # ------------------------------------------------------------------

    def get_tool_schemas(self) -> List[Dict[str, Any]]:
        """Return all 15 CMMS tools as native Hermes tool schemas.

        Each schema follows the OpenAI function calling format.
        Tools are exposed WITHOUT the ``mcp_`` prefix — they are
        first-class Hermes tools.
        """
        return [
            {
                "name": "invalidate",
                "description": "Retire a fact or belief, optionally naming its active successor",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "memory_id": {"type": "string"},
                        "memory_type": {"type": "string", "enum": ["fact", "belief"], "default": "fact"},
                        "reason": {"type": "string"},
                        "to_state": {
                            "type": "string",
                            "enum": ["discarded", "superseded", "stale"],
                            "default": "discarded",
                        },
                        "superseded_by": {"type": "string", "default": ""},
                        "expected_version": {"type": "string", "default": ""},
                    },
                    "required": ["memory_id", "reason"],
                },
            },
            {
                "name": "ping",
                "description": "Connectivity check — returns OK if CMMS is alive",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "required": [],
                },
            },
            {
                "name": "search",
                "description": "Search stored facts by keyword text with optional subject/predicate filters",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "include_inactive": {"type": "boolean", "default": False},
                        "query": {
                            "type": "string",
                            "description": "Free-text keyword to search across subject/predicate/object",
                        },
                        "subject": {
                            "type": "string",
                            "description": "Optional exact subject filter",
                        },
                        "predicate": {
                            "type": "string",
                            "description": "Optional exact predicate filter",
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Maximum number of results (default 50)",
                            "default": 50,
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "remember",
                "description": "Store a fact with provenance receipt. Writes to SQL and queues async indexing",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "subject": {
                            "type": "string",
                            "description": "The subject of the fact",
                        },
                        "predicate": {
                            "type": "string",
                            "description": "The predicate/relation",
                        },
                        "object": {
                            "type": "string",
                            "description": "The object of the fact",
                        },
                        "confidence": {
                            "type": "number",
                            "description": "Confidence score 0.0-1.0 (default 1.0)",
                            "default": 1.0,
                        },
                        "source": {
                            "type": "string",
                            "description": "Source identifier (default 'user')",
                            "default": "user",
                        },
                    },
                    "required": ["subject", "predicate", "object"],
                },
            },
            {
                "name": "get_context",
                "description": "Retrieve structured context about a task — facts and decisions relevant to the turn",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "task": {
                            "type": "string",
                            "description": "The task description or search query",
                        },
                        "subject": {
                            "type": "string",
                            "description": "Optional subject filter",
                        },
                        "max_results": {
                            "type": "integer",
                            "description": "Maximum number of facts to return (default 10)",
                            "default": 10,
                        },
                    },
                    "required": ["task"],
                },
            },
            {
                "name": "learn",
                "description": "Extract and store facts, decisions, skills, and optionally beliefs from text",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "text": {
                            "type": "string",
                            "description": "Natural language text to extract knowledge from",
                        },
                        "source": {
                            "type": "string",
                            "description": "Source identifier (default 'user')",
                            "default": "user",
                        },
                        "extract_beliefs": {
                            "type": "boolean",
                            "description": "If True, also extract and store beliefs",
                            "default": False,
                        },
                        "min_belief_confidence": {
                            "type": "number",
                            "description": "Minimum confidence to create a belief (default 0.6)",
                            "default": 0.6,
                        },
                    },
                    "required": ["text"],
                },
            },
            {
                "name": "semantic_search",
                "description": "Semantic search — embed a query and find similar facts by vector similarity",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "include_inactive": {"type": "boolean", "default": False},
                        "query": {
                            "type": "string",
                            "description": "Natural language query text",
                        },
                        "top_k": {
                            "type": "integer",
                            "description": "Maximum number of results (default 10)",
                            "default": 10,
                        },
                        "score_threshold": {
                            "type": "number",
                            "description": "Minimum similarity score 0.0-1.0 (default 0.0)",
                            "default": 0.0,
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "graph_search",
                "description": "Search the knowledge graph for entities/relations by node lookup, pathfinding, or text",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "Text to extract entity references from",
                        },
                        "entity_id": {
                            "type": "string",
                            "description": "Direct node ID lookup",
                        },
                        "source_id": {
                            "type": "string",
                            "description": "Source entity for pathfinding",
                        },
                        "target_id": {
                            "type": "string",
                            "description": "Target entity for pathfinding",
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "route",
                "description": "Route query through 4-stage router (rules->embeddings->graph->LLM) per ADR-005",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "include_inactive": {"type": "boolean", "default": False},
                        "query": {
                            "type": "string",
                            "description": "Natural language query text",
                        },
                        "top_k": {
                            "type": "integer",
                            "description": "Maximum semantic search results (default 10)",
                            "default": 10,
                        },
                        "score_threshold": {
                            "type": "number",
                            "description": "Minimum similarity score 0.0-1.0 (default 0.0)",
                            "default": 0.0,
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "audit",
                "description": "Run a memory audit for consistency, orphans, confidence distribution, and drift",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "audit_type": {
                            "type": "string",
                            "description": "One of 'full', 'consistency', 'orphans', or 'confidence'",
                            "default": "full",
                            "enum": ["full", "consistency", "orphans", "confidence"],
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "metrics",
                "description": "Return a Prometheus-formatted snapshot of observability metrics",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "required": [],
                },
            },
            {
                "name": "set_belief",
                "description": "Create/reinforce/supersede a belief with evidence. Matching beliefs get reinforced",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "proposition": {
                            "type": "string",
                            "description": "The belief proposition text",
                        },
                        "confidence": {
                            "type": "number",
                            "description": "Confidence score 0.0-1.0 (default 0.5)",
                            "default": 0.5,
                        },
                        "sources": {
                            "type": "string",
                            "description": "JSON array of evidence source dicts with source_type/source_id/weight",
                            "default": "[]",
                        },
                        "tags": {
                            "type": "string",
                            "description": "JSON array of tag strings",
                            "default": "[]",
                        },
                        "source": {
                            "type": "string",
                            "description": "Source identifier (default 'system')",
                            "default": "system",
                        },
                        "replace_belief_id": {
                            "type": "string",
                            "description": "If set, supersede the referenced belief and link this new one",
                        },
                    },
                    "required": ["proposition"],
                },
            },
            {
                "name": "get_belief",
                "description": "Search beliefs — filter by proposition, lifecycle, confidence, tags, source, creator",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "proposition": {
                            "type": "string",
                            "description": "Search proposition text (FTS5 full-text search)",
                        },
                        "lifecycle_state": {
                            "type": "string",
                            "description": "Filter by lifecycle state (default 'active')",
                            "default": "active",
                        },
                        "min_confidence": {
                            "type": "number",
                            "description": "Minimum confidence threshold 0.0-1.0",
                            "default": 0.0,
                        },
                        "tags": {
                            "type": "string",
                            "description": "JSON array of tag strings to filter by",
                        },
                        "source": {
                            "type": "string",
                            "description": "Filter by source identifier",
                        },
                        "creator": {
                            "type": "string",
                            "description": "Filter by creator identifier",
                        },
                        "source_id": {
                            "type": "string",
                            "description": "Filter by source_id in the belief's source_ids list",
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Maximum number of results (default 10, max 100)",
                            "default": 10,
                        },
                    },
                    "required": [],
                },
            },
            {
                "name": "resolve_conflict",
                "description": "Resolve a conflict between two beliefs (keep_a/b/merge/discard_both, or auto-resolve)",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "belief_a_id": {
                            "type": "string",
                            "description": "UUID of the first belief in the conflict",
                        },
                        "belief_b_id": {
                            "type": "string",
                            "description": "UUID of the second belief in the conflict",
                        },
                        "resolution": {
                            "type": "string",
                            "description": "Strategy: keep_a, keep_b, merge, discard_both",
                            "enum": ["keep_a", "keep_b", "merge", "discard_both"],
                        },
                        "new_proposition": {
                            "type": "string",
                            "description": "Proposition for a new merged belief (required for merge)",
                        },
                        "auto_resolve": {
                            "type": "boolean",
                            "description": "When True, auto-resolve by confidence threshold",
                            "default": False,
                        },
                    },
                    "required": ["belief_a_id", "belief_b_id", "resolution"],
                },
            },
            {
                "name": "reflect",
                "description": "Analyse belief store (overview, contradictions, decay, topics, audit, confidence)",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "mode": {
                            "type": "string",
                            "description": "Mode: overview, contradictions, decay, topics, audit, or confidence",
                            "default": "overview",
                            "enum": [
                                "overview",
                                "contradictions",
                                "decay",
                                "topics",
                                "evidence_audit",
                                "confidence",
                            ],
                        },
                        "topic": {
                            "type": "string",
                            "description": "Optional topic/tag filter",
                        },
                        "min_confidence": {
                            "type": "number",
                            "description": "Minimum confidence threshold 0.0-1.0",
                            "default": 0.0,
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Max beliefs to analyse (0 = all, default 50)",
                            "default": 50,
                        },
                    },
                    "required": [],
                },
            },
        ]

    def handle_tool_call(self, tool_name: str, args: Dict[str, Any], **kwargs) -> str:
        """Handle a tool call for one of CMMS's tools.

        Routes to the existing CMMS API function, bypassing the MCP transport layer.
        Returns a JSON string (the tool result).

        Raises ValueError for unknown tool names.
        """
        if not self._provider:
            return json.dumps({"error": "HermesProvider not initialized"})
        if self._cleanup_failed:  # CLOSE_FAILED fail-closed guard (NEW)
            return json.dumps({"error": "HermesProvider cleanup failed (close-failed); resources retained"})

        handler = self._get_tool_handler(tool_name)
        if handler is None:
            raise ValueError(f"Unknown CMMS tool: {tool_name}")

        try:

            async def _call():
                token = self._bridge.runtime.admit()
                try:
                    return await handler(**args)
                finally:
                    self._bridge.runtime.release_admitted(token)

            result = _run_async(_call(), timeout=60.0)
            return result if isinstance(result, str) else json.dumps(result)
        except Exception as exc:
            projection_error = _projection_error(exc)
            if projection_error is not None:
                return projection_error
            logger.exception("HermesProvider: tool call '%s' failed", tool_name)
            return json.dumps({"error": str(exc), "tool": tool_name})

    def _get_tool_handler(self, name: str):
        """Return the async handler function for a given tool name."""
        handlers = {
            "ping": self._handle_ping,
            "invalidate": self._handle_invalidate,
            "search": self._handle_search,
            "remember": self._handle_remember,
            "get_context": self._handle_get_context,
            "learn": self._handle_learn,
            "semantic_search": self._handle_semantic_search,
            "graph_search": self._handle_graph_search,
            "route": self._handle_route,
            "audit": self._handle_audit,
            "metrics": self._handle_metrics,
            "set_belief": self._handle_set_belief,
            "get_belief": self._handle_get_belief,
            "resolve_conflict": self._handle_resolve_conflict,
            "reflect": self._handle_reflect,
        }
        return handlers.get(name)

    # ------------------------------------------------------------------
    # Tool handlers (async — called via _run_async)
    # ------------------------------------------------------------------

    async def _handle_ping(self) -> str:
        return json.dumps({"status": "ok"})

    async def _handle_invalidate(
        self,
        memory_id: str,
        reason: str,
        memory_type: str = "fact",
        to_state: str = "discarded",
        superseded_by: str = "",
        expected_version: str = "",
    ) -> str:
        from memory_server.api.invalidate import invalidate

        result = await invalidate(
            self._require_provider(),
            memory_id,
            memory_type=memory_type,
            reason=reason,
            to_state=to_state,
            superseded_by=superseded_by,
            expected_version=expected_version or None,
            triggered_by="agent",
            graph=await _get_graph(self),
        )
        return json.dumps(result)

    async def _handle_search(
        self,
        query: str = "",
        subject: str = "",
        predicate: str = "",
        limit: int = get_settings().search_default_limit,
        include_inactive: bool = False,
    ) -> str:
        from memory_server.api.search import search as search_fn

        provider = self._require_provider()
        result = await search_fn(
            provider,
            query=query,
            subject=subject if subject else None,
            predicate=predicate if predicate else None,
            limit=limit,
            include_inactive=include_inactive,
        )
        return json.dumps(result)

    async def _handle_remember(
        self,
        subject: str,
        predicate: str,
        object: str,
        confidence: float = 1.0,
        source: str = "user",
    ) -> str:
        from memory_server.api.remember import remember as remember_fn

        provider = self._require_provider()
        result = await remember_fn(
            provider,
            subject=subject,
            predicate=predicate,
            object=object,
            confidence=confidence,
            source=source,
        )
        # Serialize Pydantic models
        fact = result["fact"]
        serialized = {
            "receipt": result["receipt"].model_dump(mode="json"),
            "fact": fact.model_dump(mode="json"),
        }
        return json.dumps(serialized)

    async def _handle_get_context(
        self,
        task: str,
        subject: str = "",
        max_results: int = get_settings().context_default_limit,
    ) -> str:
        from memory_server.application.contracts import ContextCommand

        result = await self._context_retrieval().get_context(
            ContextCommand(task=task, subject=subject or None, max_results=max_results),
        )
        return json.dumps(result)

    async def _handle_learn(
        self,
        text: str,
        source: str = "user",
        extract_beliefs: bool = False,
        min_belief_confidence: float = get_settings().min_belief_confidence,
    ) -> str:
        from memory_server.api.learn import learn as learn_fn

        provider = self._require_provider()
        result = await learn_fn(
            provider=provider,
            text=text,
            source=source,
            extract_beliefs=extract_beliefs,
            min_belief_confidence=min_belief_confidence,
        )
        return json.dumps(result)

    async def _handle_semantic_search(
        self,
        query: str = "",
        top_k: int = get_settings().semantic_top_k,
        score_threshold: float = get_settings().semantic_score_threshold,
        include_inactive: bool = False,
    ) -> str:
        from memory_server.router.embedding_router import EmbeddingRouter

        vector_provider = await _get_vector_provider(self)
        embedder = await _get_embedder(self)

        router = EmbeddingRouter(
            vector_provider=vector_provider,
            embedder=embedder,
        )
        results = await router.route(
            query=query,
            top_k=top_k,
            score_threshold=score_threshold,
        )
        from memory_server.api.retrieval_filter import load_retired, rebuild_semantic_payload

        retired = set() if include_inactive else await load_retired(self._require_provider())
        results = rebuild_semantic_payload(results, retired, include_inactive)
        return _serialize_route_result(results)

    async def _handle_graph_search(
        self,
        query: str = "",
        entity_id: str = "",
        source_id: str = "",
        target_id: str = "",
    ) -> str:
        from memory_server.router.graph_router import GraphRouter

        # HERM-3: use the shared snapshot-backed graph, never a private
        # memory-only SimpleGraph. A bespoke in-memory graph here made the
        # handler blind to persisted nodes AND cached itself into
        # provider._graph, so later _get_graph() callers (route/audit) would
        # see an empty graph instead of the snapshot.
        graph = await _get_graph(self)
        graph_router = GraphRouter(
            graph=graph,
            max_path_depth=get_settings().graph_max_path_depth,
        )

        nodes: list[dict] = []
        edges: list[dict] = []
        paths: list[list[dict]] = []

        if entity_id:
            node = graph.get_node(entity_id)
            if node is not None:
                nodes.append(
                    {
                        "id": node.id,
                        "name": node.name,
                        "type": node.type,
                        "attributes": node.attributes,
                    }
                )
                neighbors = graph.get_neighbors(entity_id)
                for neighbor_node, edge in neighbors:
                    nodes.append(
                        {
                            "id": neighbor_node.id,
                            "name": neighbor_node.name,
                            "type": neighbor_node.type,
                            "attributes": neighbor_node.attributes,
                        }
                    )
                    edges.append(
                        {
                            "source_id": edge.source_id,
                            "target_id": edge.target_id,
                            "relation": edge.relation,
                            "attributes": edge.attributes,
                        }
                    )
        elif source_id and target_id:
            found_paths = graph.find_path(
                source_id,
                target_id,
                max_depth=get_settings().graph_max_path_depth,
            )
            for p in found_paths:
                paths.append([{"id": n.id, "name": n.name, "type": n.type} for n in p])
        elif query:
            result = graph_router.query(query)
            nodes = result.get("entities", [])
            edges = result.get("relations", [])
            paths = result.get("paths", [])

        return json.dumps(
            {
                "nodes": nodes,
                "edges": edges,
                "paths": paths,
            }
        )

    async def _handle_route(
        self,
        query: str = "",
        top_k: int = get_settings().semantic_top_k,
        score_threshold: float = get_settings().semantic_score_threshold,
        include_inactive: bool = False,
    ) -> str:
        from memory_server.router.hybrid_router import HybridRouter

        vector_provider = await _get_vector_provider(self)
        embedder = await _get_embedder(self)
        graph = await _get_graph(self)

        router = HybridRouter(
            vector_provider=vector_provider,
            embedder=embedder,
            graph=graph,
            fts_provider=self._require_provider(),
        )
        result = await router.route(
            query=query,
            top_k=top_k,
            score_threshold=score_threshold,
        )
        from memory_server.api.retrieval_filter import (
            load_retired,
            rebuild_route_payload,
            rebuild_semantic_payload,
        )

        retired = set() if include_inactive else await load_retired(self._require_provider())
        result = rebuild_semantic_payload(result, retired, include_inactive)
        result = rebuild_route_payload(result, retired, include_inactive)
        return _serialize_route_result(result)

    async def _handle_audit(
        self,
        audit_type: str = "full",
    ) -> str:
        auditor = await _build_auditor(self)
        report = auditor.audit_report(audit_type=audit_type)
        return json.dumps(report)

    async def _handle_metrics(self) -> str:
        from memory_server.evaluation.metrics import generate_latest

        await _update_outbox_metrics(self)
        return generate_latest().decode("utf-8")

    async def _handle_set_belief(
        self,
        proposition: str,
        confidence: float = 0.5,
        sources: str = "[]",
        tags: str = "[]",
        source: str = "system",
        replace_belief_id: str = "",
    ) -> str:
        import json as _json
        from datetime import datetime, timezone

        from storage.outbox import OutboxRepository
        from storage.repositories import BeliefRepository, EvidenceRepository, ReceiptRepository

        from memory_server.models.belief import Belief
        from memory_server.models.evidence import Evidence
        from memory_server.models.receipt import MemoryReceipt
        from memory_server.services.ingestion_service import reinforce_belief_item
        from memory_server.services.lifecycle_service import (
            LifecycleService,
            LifecycleTransitionRequest,
        )

        parsed_sources = _json.loads(sources) if sources else []
        parsed_tags = _json.loads(tags) if tags else []
        superseded = None

        async with await self._provider._get_session() as session:
            try:
                reinforced = None
                if not replace_belief_id:
                    reinforced = await reinforce_belief_item(
                        session,
                        proposition=proposition,
                        new_confidence=confidence,
                        source=source,
                        parsed_sources=parsed_sources,
                        parsed_tags=parsed_tags,
                    )
                if reinforced is not None:
                    belief, receipt = reinforced
                    await session.commit()
                    return json.dumps(
                        {
                            "belief": belief.model_dump(mode="json"),
                            "receipt": receipt.model_dump(mode="json"),
                            "superseded": None,
                            "reinforced": True,
                        }
                    )

                belief_repo = BeliefRepository(session)
                evidence_repo = EvidenceRepository(session)
                receipt_repo = ReceiptRepository(session)
                outbox_repo = OutboxRepository(session)
                belief = Belief(
                    proposition=proposition,
                    confidence=confidence,
                    source=source,
                    tags=parsed_tags,
                    creator=source,
                )
                if replace_belief_id:
                    old_belief = await belief_repo.get_by_id(replace_belief_id)
                    if old_belief is not None:
                        superseded = old_belief.model_dump(mode="json")
                        result = await LifecycleService(self._provider).transition_in_session(
                            session,
                            LifecycleTransitionRequest(
                                memory_id=replace_belief_id,
                                memory_type="belief",
                                to_state="superseded",
                                reason=f"Superseded by {belief.id}",
                                triggered_by=source,
                                expected_version=old_belief.version,
                            ),
                            graph=None,
                        )
                        # Keep the response's snapshot tied to the CAS transition.
                        superseded = result.memory.model_dump(mode="json")
                await belief_repo.create(belief)
                for item in parsed_sources:
                    await evidence_repo.create(
                        Evidence(
                            belief_id=belief.id,
                            source_type=item.get("source_type", "observation"),
                            source_id=item.get("source_id", ""),
                            weight=item.get("weight", 0.5),
                            contributor=source,
                        )
                    )
                receipt = MemoryReceipt(
                    id=belief.id,
                    memory_type="belief",
                    source=source,
                    created_by=source,
                    timestamp=datetime.now(timezone.utc),
                    confidence=confidence,
                )
                await receipt_repo.create(receipt)
                await outbox_repo.add_entry(
                    record_type="belief",
                    record_id=belief.id,
                    operation="index_belief",
                    payload={
                        "proposition": proposition,
                        "tags": parsed_tags,
                        "confidence": confidence,
                        "source": source,
                    },
                )
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

        return json.dumps(
            {
                "belief": belief.model_dump(mode="json"),
                "receipt": receipt.model_dump(mode="json"),
                "superseded": superseded,
            }
        )

    async def _handle_get_belief(
        self,
        proposition: str = "",
        lifecycle_state: str = "active",
        min_confidence: float = 0.0,
        tags: str = "",
        source: str = "",
        creator: str = "",
        source_id: str = "",
        limit: int = get_settings().belief_search_limit,
    ) -> str:
        import json as _json

        parsed_tags = _json.loads(tags) if tags else None

        results = await self._provider.search_beliefs(
            proposition=proposition or None,
            lifecycle_state=lifecycle_state or None,
            min_confidence=min_confidence if min_confidence > 0 else None,
            tags=parsed_tags,
            source=source or None,
            creator=creator or None,
            limit=min(limit, 100),
        )

        if source_id:
            results = [b for b in results if source_id in b.source_ids]

        serialized = {
            "total": len(results),
            "beliefs": [b.model_dump(mode="json") for b in results],
            "query": {
                "proposition": proposition,
                "lifecycle_state": lifecycle_state,
                "min_confidence": min_confidence,
                "tags": parsed_tags,
                "source": source,
                "creator": creator,
                "source_id": source_id,
                "limit": limit,
            },
        }

        return json.dumps(serialized)

    async def _handle_resolve_conflict(
        self,
        belief_a_id: str,
        belief_b_id: str,
        resolution: str,
        new_proposition: str = "",
        auto_resolve: bool = False,
    ) -> str:
        import uuid
        from datetime import datetime, timezone

        from storage.outbox import OutboxRepository
        from storage.repositories import BeliefRepository, EvidenceRepository, ReceiptRepository

        from memory_server.models.belief import Belief
        from memory_server.models.evidence import Evidence
        from memory_server.models.receipt import MemoryReceipt
        from memory_server.services.lifecycle_service import (
            LifecycleService,
            LifecycleTransitionRequest,
        )

        events: list[dict[str, str]] = []
        merged = None
        lifecycle_service = LifecycleService(self._provider)

        async with await self._provider._get_session() as session:
            belief_repo = BeliefRepository(session)
            evidence_repo = EvidenceRepository(session)
            receipt_repo = ReceiptRepository(session)
            outbox_repo = OutboxRepository(session)
            try:
                belief_a = await belief_repo.get_by_id(belief_a_id)
                belief_b = await belief_repo.get_by_id(belief_b_id)
                if belief_a is None or belief_b is None:
                    raise ValueError("Both belief_a and belief_b must exist in the store")

                if auto_resolve:
                    confidence_diff = abs(belief_a.confidence - belief_b.confidence)
                    if confidence_diff > 0.5:
                        if belief_a.confidence < belief_b.confidence:
                            lower_id = belief_a_id
                            lower_conf = belief_a.confidence
                            higher_conf = belief_b.confidence
                            expected_version = belief_a.version
                        else:
                            lower_id = belief_b_id
                            lower_conf = belief_b.confidence
                            higher_conf = belief_a.confidence
                            expected_version = belief_b.version

                        transition_requests = [
                            LifecycleTransitionRequest(
                                memory_id=lower_id,
                                memory_type="belief",
                                to_state="superseded",
                                reason=(f"Auto-resolved — confidence gap ({higher_conf:.2f} vs {lower_conf:.2f})"),
                                triggered_by="system",
                                expected_version=expected_version,
                            )
                        ]
                    else:
                        transition_requests = [
                            LifecycleTransitionRequest(
                                memory_id=belief_a_id,
                                memory_type="belief",
                                to_state="contradicted",
                                reason=("Auto-resolved — needs manual review (confidences too close or both low)"),
                                triggered_by="system",
                                expected_version=belief_a.version,
                            ),
                            LifecycleTransitionRequest(
                                memory_id=belief_b_id,
                                memory_type="belief",
                                to_state="contradicted",
                                reason=("Auto-resolved — needs manual review (confidences too close or both low)"),
                                triggered_by="system",
                                expected_version=belief_b.version,
                            ),
                        ]

                    results = await lifecycle_service.transition_many_in_session(
                        session,
                        transition_requests,
                        graph=None,
                    )
                    events = [
                        {
                            "belief_id": result.event["memory_id"],
                            "from_state": result.from_state,
                            "to_state": result.to_state,
                            "reason": result.event["reason"],
                        }
                        for result in results
                    ]

                elif resolution == "keep_a":
                    results = await lifecycle_service.transition_many_in_session(
                        session,
                        [
                            LifecycleTransitionRequest(
                                memory_id=belief_b_id,
                                memory_type="belief",
                                to_state="discarded",
                                reason=(f"Discarded in favor of {belief_a_id} via conflict resolution"),
                                triggered_by="system",
                                expected_version=belief_b.version,
                            )
                        ],
                        graph=None,
                    )
                    events = [
                        {
                            "belief_id": result.event["memory_id"],
                            "from_state": result.from_state,
                            "to_state": result.to_state,
                            "reason": result.event["reason"],
                        }
                        for result in results
                    ]
                elif resolution == "keep_b":
                    results = await lifecycle_service.transition_many_in_session(
                        session,
                        [
                            LifecycleTransitionRequest(
                                memory_id=belief_a_id,
                                memory_type="belief",
                                to_state="discarded",
                                reason=(f"Discarded in favor of {belief_b_id} via conflict resolution"),
                                triggered_by="system",
                                expected_version=belief_a.version,
                            )
                        ],
                        graph=None,
                    )
                    events = [
                        {
                            "belief_id": result.event["memory_id"],
                            "from_state": result.from_state,
                            "to_state": result.to_state,
                            "reason": result.event["reason"],
                        }
                        for result in results
                    ]
                elif resolution == "merge":
                    if not new_proposition:
                        raise ValueError("new_proposition is required when resolution='merge'")

                    merged = Belief(
                        proposition=new_proposition,
                        confidence=min(1.0, (belief_a.confidence + belief_b.confidence) / 2),
                        source="conflict_resolution",
                        creator="system",
                        tags=list(set(belief_a.tags + belief_b.tags)),
                        source_ids=list(set(belief_a.source_ids + belief_b.source_ids)),
                    )

                    copied_evidence = []
                    for orig_id in (belief_a_id, belief_b_id):
                        ev_rows = await evidence_repo.get_by_belief_id(orig_id)
                        for ev in ev_rows:
                            copied_evidence.append(
                                Evidence(
                                    belief_id=merged.id,
                                    source_type=ev.source_type,
                                    source_id=ev.source_id,
                                    weight=ev.weight,
                                    contributor=ev.contributor,
                                )
                            )

                    merged = await belief_repo.create(merged)
                    for ev in copied_evidence:
                        await evidence_repo.create(ev)

                    merged_receipt = MemoryReceipt(
                        id=merged.id,
                        memory_type="belief",
                        source="conflict_resolution",
                        created_by="system",
                        timestamp=datetime.now(timezone.utc),
                        confidence=merged.confidence,
                    )
                    await receipt_repo.create(merged_receipt)
                    await outbox_repo.add_entry(
                        record_type="belief",
                        record_id=merged.id,
                        operation="index_belief",
                        payload={
                            "proposition": merged.proposition,
                            "tags": merged.tags,
                            "confidence": merged.confidence,
                            "source": "conflict_resolution",
                        },
                    )

                    results = await lifecycle_service.transition_many_in_session(
                        session,
                        [
                            LifecycleTransitionRequest(
                                memory_id=belief_a_id,
                                memory_type="belief",
                                to_state="superseded",
                                reason=f"Merged into {merged.id} via conflict resolution",
                                triggered_by="system",
                                expected_version=belief_a.version,
                            ),
                            LifecycleTransitionRequest(
                                memory_id=belief_b_id,
                                memory_type="belief",
                                to_state="superseded",
                                reason=f"Merged into {merged.id} via conflict resolution",
                                triggered_by="system",
                                expected_version=belief_b.version,
                            ),
                        ],
                        graph=None,
                    )
                    events = [
                        {
                            "belief_id": result.event["memory_id"],
                            "from_state": result.from_state,
                            "to_state": result.to_state,
                            "reason": result.event["reason"],
                        }
                        for result in results
                    ]
                elif resolution == "discard_both":
                    results = await lifecycle_service.transition_many_in_session(
                        session,
                        [
                            LifecycleTransitionRequest(
                                memory_id=belief_a_id,
                                memory_type="belief",
                                to_state="discarded",
                                reason="Discarded via conflict resolution",
                                triggered_by="system",
                                expected_version=belief_a.version,
                            ),
                            LifecycleTransitionRequest(
                                memory_id=belief_b_id,
                                memory_type="belief",
                                to_state="discarded",
                                reason="Discarded via conflict resolution",
                                triggered_by="system",
                                expected_version=belief_b.version,
                            ),
                        ],
                        graph=None,
                    )
                    events = [
                        {
                            "belief_id": result.event["memory_id"],
                            "from_state": result.from_state,
                            "to_state": result.to_state,
                            "reason": result.event["reason"],
                        }
                        for result in results
                    ]
                else:
                    raise ValueError(
                        f"Unknown resolution: {resolution}. Must be one of: keep_a, keep_b, merge, discard_both"
                    )

                receipt = MemoryReceipt(
                    id=str(uuid.uuid4()),
                    memory_type="belief",
                    source="conflict_resolution",
                    created_by="system",
                    timestamp=datetime.now(timezone.utc),
                )
                await receipt_repo.create(receipt)
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

        return json.dumps(
            {
                "belief_a": (await self._provider.get_belief(belief_a_id)).model_dump(mode="json"),
                "belief_b": (await self._provider.get_belief(belief_b_id)).model_dump(mode="json"),
                "resolution": resolution,
                **({"auto_resolved": True} if auto_resolve else {}),
                "created": merged.model_dump(mode="json") if resolution == "merge" and merged else None,
                "events": events,
                "receipt": receipt.model_dump(mode="json"),
            }
        )

    async def _handle_reflect(
        self,
        mode: str = "overview",
        topic: str = "",
        min_confidence: float = get_settings().reflect_min_confidence,
        limit: int = get_settings().reflect_limit,
    ) -> str:
        from memory_server.api.reflect import ReflectEngine

        valid_modes = {
            "overview",
            "contradictions",
            "decay",
            "topics",
            "evidence_audit",
            "confidence",
        }
        if mode not in valid_modes:
            return json.dumps(
                {
                    "error": f"Invalid mode '{mode}'. Must be one of: {', '.join(sorted(valid_modes))}",
                }
            )

        engine = ReflectEngine(self._provider)
        topic_param = topic if topic else None

        method_map = {
            "overview": engine.overview,
            "contradictions": engine.contradictions,
            "decay": engine.decay_analysis,
            "topics": engine.topics,
            "evidence_audit": engine.evidence_audit,
            "confidence": engine.confidence_histogram,
        }

        method = method_map[mode]
        result = await method(
            topic=topic_param,
            min_confidence=min_confidence,
            limit=limit,
        )
        return json.dumps(result)

    # ------------------------------------------------------------------
    # Native backend seam (T3)
    # ------------------------------------------------------------------

    async def recall_context_async(self, query: str, *, session_id: str, max_results: int = 5) -> str:
        """Recall context for the native service without touching the cache."""
        if self._provider is None:
            return ""
        return await self._prefetch_async(query, max_results=max_results)

    async def enqueue_observation_async(
        self,
        messages: Any,
        *,
        session_id: str,
        live_limit: int,
        terminal_limit: int,
    ) -> None:
        """Enqueue one turn, gated on the writer's pending-snapshot backlog."""
        snap = self._writer.pending_snapshot()
        if snap.live_pending >= live_limit:
            raise WriterBacklogError("E_BACKLOG", detail_code="live_limit")
        if snap.terminal_failed >= terminal_limit:
            raise WriterBacklogError("E_BACKLOG", detail_code="terminal_limit")
        await self._writer.add_turn(messages, turn_id=session_id or "unknown")

    async def flush_observations_async(self) -> dict[str, int]:
        """Flush and settle the writer, returning scalar report fields."""
        await self._writer.flush()
        report = await self._writer.settle()
        return {
            "flushed": report.flushed,
            "failed": report.failed,
            "requeued": report.requeued,
            "unsettled": report.unsettled,
        }

    async def execute_tool_async(self, tool_name: str, args: Mapping[str, Any]) -> str:
        """Execute one CMMS tool on the owner loop, mirroring handle_tool_call."""
        handler = self._get_tool_handler(tool_name)
        if handler is None:
            raise ValueError(f"Unknown CMMS tool: {tool_name}")
        from memory_server.evaluation.metrics import get_collector

        collector = get_collector()
        try:
            with collector.tool_call(tool_name, transport="native_owner") as ctx:
                try:
                    token = self._bridge.runtime.admit()
                    try:
                        if tool_name == "metrics":
                            snapshot = self._writer.pending_snapshot() if self._writer is not None else None
                            collector.update_native_writer_snapshot(snapshot)
                        result = await handler(**dict(args))
                    finally:
                        self._bridge.runtime.release_admitted(token)
                    if isinstance(result, str):
                        serialized = result
                        candidate = result.lstrip()
                        if candidate.startswith("{"):
                            try:
                                parsed = json.loads(candidate)
                            except json.JSONDecodeError:
                                parsed = None
                            if isinstance(parsed, dict) and parsed.get("error") is not None:
                                ctx["status"] = "error"
                    else:
                        if isinstance(result, dict) and result.get("error") is not None:
                            ctx["status"] = "error"
                        serialized = json.dumps(result)
                    return serialized
                except Exception as exc:
                    ctx["status"] = "error"
                    projection_error = _projection_error(exc)
                    if projection_error is not None:
                        return projection_error
                    logger.exception("HermesProvider: native tool call '%s' failed", tool_name)
                    return json.dumps({"error": str(exc), "tool": tool_name})
        except BaseException:
            raise

    # ------------------------------------------------------------------
    # Writer queue batch handler
    # ------------------------------------------------------------------

    async def _handle_batch_write(self, batch: list[tuple[object, str | None]]):
        """Process a batch of turn observations.

        Called by WriterQueue during periodic or explicit flushes.
        Each item is a (messages, turn_id) tuple.
        """
        outcomes: list[tuple[tuple[object, str | None], bool, str | None]] = []
        if not self._provider:
            logger.warning("HermesProvider: cannot write batch — not initialized")
            error = "HermesProvider not initialized"
            return [((messages, turn_id), False, error) for messages, turn_id in batch]

        provider = self._require_provider()
        runtime = getattr(getattr(self, "_bridge", None), "runtime", None)
        token = runtime.admit() if runtime is not None else None
        try:
            for messages, turn_id in batch:
                error_text: str | None = None
                ok = False
                try:
                    # Extract text from the turn for CMMS ingestion
                    text_content = self._extract_turn_text(messages)
                    if text_content:
                        from memory_server.api.learn import learn as learn_fn

                        await learn_fn(
                            provider=provider,
                            text=text_content,
                            source=f"hermes_turn_{turn_id or 'unknown'}",
                            extract_beliefs=False,
                            # NEW — four explicit kwargs, read ONLY from cached init
                            # state; the provider performs NO truncation, validation,
                            # filtering, retry, or fallback (SPEC line 21).
                            llm_extractor=self._llm_extractor,
                            llm_timeout_seconds=self._extractor_runtime.llm_timeout_seconds,
                            llm_max_input_chars=self._extractor_runtime.llm_max_input_chars,
                            llm_confidence_gate=self._extractor_runtime.llm_confidence_gate,
                            native_submitter=(runtime.submit_native if runtime is not None else None),
                        )
                    ok = True
                except Exception as exc:
                    error_text = f"{type(exc).__name__}: {exc}"
                    logger.exception(
                        "HermesProvider: failed to write turn %s in batch",
                        turn_id,
                    )
                outcomes.append(((messages, turn_id), ok, error_text))
            return outcomes
        finally:
            if runtime is not None:
                runtime.release_admitted(token)

    @staticmethod
    def _extract_turn_text(messages: list | dict) -> str:
        """Extract conversational text from turn messages for ingestion.

        List items without ``role`` are accepted only when they use the legacy
        ``user_content``/``assistant_content`` shape handled by the dict branch;
        content-only roleless message items are excluded as ambiguous.
        """
        if isinstance(messages, dict):
            return messages.get("user_content", "") + "\n" + messages.get("assistant_content", "")

        if isinstance(messages, list):
            parts = []
            for msg in messages:
                if isinstance(msg, dict):
                    role = msg.get("role")
                    if role is None:
                        if "user_content" in msg or "assistant_content" in msg:
                            parts.append(msg.get("user_content", ""))
                            parts.append(msg.get("assistant_content", ""))
                        continue
                    if role not in {"user", "assistant"}:
                        continue
                    content = msg.get("content", "")
                    if isinstance(content, list):
                        for block in content:
                            if isinstance(block, dict) and block.get("type") == "text":
                                parts.append(block.get("text", ""))
                    elif isinstance(content, str):
                        parts.append(content)
            return "\n".join(parts)

        return str(messages)
