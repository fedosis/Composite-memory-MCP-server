"""Heavy load and stress test for the Composite Memory MCP Server.

Scenarios (all in one session):
1. VOLUME: 1000 facts via remember() — latency, search verification, memory
2. LEARN THROUGHPUT: 100 learn() calls — extraction rate
3. SEARCH STRESS: 500 search() calls — sustained load
4. MIXED WORKLOAD: 1000 iterations across all 9 tools — per-tool latency
5. DATA INTEGRITY: SQLite / Qdrant / graph consistency after load
"""

import asyncio
import json
import os
import statistics
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_DNS, uuid4, uuid5

import pytest
from sqlalchemy import select
from storage.outbox import OutboxEntryORM

from memory_server.providers.embedding_provider import SentenceTransformerEmbeddingProvider
from memory_server.providers.graph_provider import SimpleGraph
from memory_server.providers.qdrant_provider import QdrantProvider
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.settings import Settings
from memory_server.transports import mcp_stdio
from tests.synthetic_storage_env import assert_not_live

pytestmark = pytest.mark.asyncio

# ─── helpers ────────────────────────────────────────────────────────────


async def _call_tool(name: str, args: dict) -> dict:
    """Call an MCP tool and parse the JSON result."""
    content_list, _ = await mcp_stdio.mcp.call_tool(name, args)
    return json.loads(content_list[0].text)


@asynccontextmanager
async def _load_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[mcp_stdio.MCPComposition, float, Callable[[], dict]]]:
    model_value = os.environ.get("CMMS_TEST_EMBEDDING_MODEL")
    assert model_value, "LOAD requires CMMS_TEST_EMBEDDING_MODEL with the approved local model"
    model = Path(model_value).resolve()
    assert model.is_dir() and (model / "modules.json").is_file(), "Invalid local embedding model directory"
    assert all(os.environ.get(key) == "1" for key in ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE"))
    assert mcp_stdio._active_composition is None, "LOAD cannot borrow an existing MCP owner"

    root = tmp_path.resolve(strict=True) / "load"
    data = root / "data"
    db = data / "memory.db"
    snapshot = data / "graph.json"
    for path in (root, db, snapshot, data / "lancedb"):
        assert_not_live(path)
    root.mkdir()
    data.mkdir()
    db_url = f"sqlite+aiosqlite:///{db}"

    with monkeypatch.context() as patch:
        for key, value in {
            "DATA_ROOT": root,
            "DB_URL": db_url,
            "GRAPH_SNAPSHOT_PATH": snapshot,
            "LANCEDB_PATH": data / "lancedb",
            "VECTOR_BACKEND": "qdrant",
            "QDRANT_LOCATION": ":memory:",
            "EMBEDDING_PROVIDER": "sentence-transformers",
            "EMBEDDING_MODEL": model,
            "EMBEDDING_DEVICE": "cpu",
        }.items():
            patch.setenv(f"MEMORY_SERVER_{key}", str(value))
        settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]
        assert settings.db_url == db_url and settings.graph_snapshot_path == snapshot
        assert settings.vector_backend == "qdrant" and settings.qdrant_location == ":memory:"
        assert settings.embedding_provider == "sentence-transformers"
        assert settings.embedding_model == str(model) and settings.embedding_device == "cpu"
        assert settings.extraction_mode == "regex" and settings.llm_model is None
        patch.setattr(mcp_stdio, "get_settings", lambda: settings)

        composition = primary = None
        cold_start = time.perf_counter()
        try:
            async with mcp_stdio.lifespan(mcp_stdio.mcp):
                try:
                    composition = mcp_stdio._runtime_or_raise()
                    layout, runtime = composition.layout, composition.runtime
                    assert composition.settings is settings and layout.data_root == root
                    assert layout.sqlite.local_path == db and layout.graph_snapshot_path == snapshot
                    assert layout.vector.kind == "memory" and layout.vector.qdrant_location == ":memory:"
                    assert layout.compatibility == ("ephemeral-projection:vector",)
                    assert not layout.unavailable_projections
                    assert runtime.layout is layout and composition.factory.runtime is runtime
                    assert layout.root_lock_path.is_relative_to(root)
                    assert runtime.started and composition.app is not None
                    assert runtime.lock is not None and runtime.lock.root == root
                    assert runtime.lock._fh is not None
                    assert composition.worker_task is not None and not composition.worker_task.done()

                    await _call_tool("ping", {})
                    first_ping_ms = (time.perf_counter() - cold_start) * 1000

                    deps = runtime.dependencies
                    assert isinstance(deps.sqlite, SQLiteProvider)
                    assert isinstance(deps.vector, QdrantProvider)
                    assert isinstance(deps.graph, SimpleGraph)
                    assert isinstance(deps.embedder, SentenceTransformerEmbeddingProvider)
                    assert await mcp_stdio._get_provider() is deps.sqlite
                    assert (await mcp_stdio._get_router())._vector_provider is deps.vector
                    graph_router = await mcp_stdio._get_graph_router()
                    assert graph_router.graph is deps.graph
                    worker = deps.outbox_worker
                    assert worker._engine is deps.sqlite.engine and worker._qdrant is deps.vector
                    assert worker._embedder is deps.embedder and worker._graph_router is graph_router
                    assert deps.embedder._model_name == str(model) and deps.embedder._device == "cpu"
                    first_use = _watch_first_model_use(patch, deps.embedder, cold_start)
                    yield composition, first_ping_ms, first_use
                except BaseException as exc:
                    primary = exc
                    raise
        except BaseException as exc:
            if primary is not None and exc is not primary:
                primary.add_note(f"MCP lifespan also failed while closing ({type(exc).__name__})")
                raise primary from None
            primary = exc
            raise
        finally:
            try:
                assert mcp_stdio._active_composition is None, "MCP owner slot was not cleared"
                if composition is not None:
                    runtime = composition.runtime
                    report = runtime._report
                    assert report is not None, "No actual runtime shutdown report"
                    assert report.code is None and report.unsettled == 0, "Runtime shutdown did not settle"
                    assert not (report.lock_retained or report.retained_resources or report.errors)
                    assert runtime.state == "CLOSED" and runtime.lock is None
                    assert composition.worker_task is not None and composition.worker_task.done()
                    assert _owned_work_is_idle(runtime), "Owned work survived MCP close"
                    print("  MCP shutdown: CLOSED, unsettled=0, no retained resources or lock")
            except AssertionError as exc:
                if primary is None:
                    raise
                primary.add_note(f"MCP shutdown verification failed: {exc}")


def _watch_first_model_use(patch, embedder, cold_start):
    assert embedder._model is None, "First-use timing requires a cold model"
    loop_thread = threading.current_thread()
    lock = threading.Lock()
    first = {}

    def observe(kind, method):
        def forward(value):
            if kind == "batch" and not value:
                return method(value)
            with lock:
                entry = time.perf_counter()
                is_first = not first
                if is_first:
                    first.update(
                        kind=kind, entry=entry, on_loop=threading.current_thread() is loop_thread,
                    )
                elif "end" not in first and "next_entry" not in first:
                    first["next_entry"] = entry
            result = method(value)
            if is_first:
                finished = time.perf_counter()
                with lock:
                    first["end"] = finished
            return result

        return forward

    embed = observe("single", embedder.embed)
    embed_batch = observe("batch", embedder.embed_batch)
    patch.setattr(embedder, "embed", lambda text: embed(text))
    patch.setattr(embedder, "embed_batch", lambda texts: embed_batch(texts))

    def timing():
        with lock:
            assert "end" in first, "The first real model call did not complete successfully"
            return {
                "kind": first["kind"],
                "on_loop": first["on_loop"],
                "overlap": first.get("next_entry", first["end"]) < first["end"],
                "entry_ms": (first["entry"] - cold_start) * 1000,
                "duration_ms": (first["end"] - first["entry"]) * 1000,
                "completed_ms": (first["end"] - cold_start) * 1000,
            }

    return timing


def _owned_work_is_idle(runtime, worker_task=None):
    _, tasks, natives = runtime.owned_snapshot()
    return (
        all(
            (worker_task is not None and record.task is worker_task and record.state == "ATTACHED")
            or (
                record.state not in {"RESERVED", "ATTACHED", "ATTACH_UNKNOWN"}
                and (record.task is None or record.task.done())
            )
            for record in tasks
        )
        and all(
            record.state == "TERMINATED"
            and (record.thread is None or not record.thread.is_alive())
            and all(
                future is None or future.done()
                for future in (record.reaper, record.native_future, record.async_result)
            )
            for record in natives
        )
        and all(future.done() for pair in runtime._executors.items() for future in pair)
        and all(task.done() for task in runtime._admitted)
    )


async def _join_read(read, deadline):
    """Keep the read owned by this case until it exits, even on timeout/cancel."""
    task = asyncio.create_task(read)
    try:
        async with asyncio.timeout_at(deadline):
            result = await asyncio.shield(task)
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError("LOAD read exceeded its deadline")
            return result
    except BaseException as primary:
        # A Qdrant read may be using to_thread. Never close its owner underneath
        # it. The parent test unit's wall limit bounds this failure-path join.
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except BaseException:
                break
        try:
            task.result()
        except BaseException as secondary:
            if secondary is not primary:
                primary.add_note(f"In-flight LOAD read also failed ({type(secondary).__name__})")
        raise


async def _outbox_census(provider):
    entry = OutboxEntryORM
    async with provider._session_factory() as session:
        rows = await session.execute(
            select(entry.id, entry.status, entry.record_type, entry.record_id, entry.operation)
            .order_by(entry.id)
        )
        census = tuple(tuple(row) for row in rows)
    assert all(
        status in {"pending", "processing", "completed", "failed"}
        for _, status, _, _, _ in census
    ), "Unknown committed outbox status"
    return census


def _idle_epoch(composition):
    runtime = composition.runtime
    worker = runtime.dependencies.outbox_worker
    worker_task = composition.worker_task
    assert mcp_stdio._runtime_or_raise() is composition and worker_task is not None
    assert not worker_task.done(), "Outbox worker exited before settlement"
    epoch, tasks, _ = runtime.owned_snapshot()
    assert any(record.task is worker_task and record.state == "ATTACHED" for record in tasks)
    if (
        worker._active_claim is not None or worker._retained_claims or worker._claim_lock.locked()
        or (worker._compact_task is not None and not worker._compact_task.done())
        or not _owned_work_is_idle(runtime, worker_task)
    ):
        return None
    return epoch


async def _wait_for_settlement(composition):
    """Observe committed idle state; let the production worker do all claiming."""
    provider = composition.runtime.dependencies.sqlite
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 60.0
    try:
        async with asyncio.timeout_at(deadline):
            while loop.time() < deadline:
                before = _idle_epoch(composition)
                if before is not None:
                    census = await _join_read(_outbox_census(provider), deadline)
                    if before == _idle_epoch(composition) and all(
                        status in {"completed", "failed"} for _, status, _, _, _ in census
                    ):
                        return census, before
                await asyncio.sleep(0.01)
    except TimeoutError as exc:
        raise TimeoutError("Outbox did not reach committed settlement within 60 seconds") from exc
    raise TimeoutError("Outbox did not reach committed settlement within 60 seconds")


def _get_vmrss_kb() -> int:
    """Return current VmRSS in KB from /proc/self/status."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except FileNotFoundError:
        return 0
    return 0


def _percentile(sorted_data: list[float], p: float) -> float:
    """Compute the p-th percentile of a sorted list."""
    if not sorted_data:
        return 0.0
    k = (len(sorted_data) - 1) * (p / 100.0)
    f = int(k)
    c = k - f
    if f + 1 < len(sorted_data):
        return sorted_data[f] * (1 - c) + sorted_data[f + 1] * c
    return sorted_data[-1]


# ─── Scenario 1: Volume — 1000 facts ────────────────────────────────────


async def _scenario_volume() -> dict:
    """Store 1000 unique facts, measure latency, verify retrieval."""
    report = {}
    n = 1000
    batch_size = 50

    facts = []
    for i in range(n):
        facts.append({
            "subject": f"subject_{i}",
            "predicate": "has_property",
            "object": f"object_{i}",
            "confidence": 1.0,
            "source": "loadtest",
        })

    latencies = []
    stored_ids = []
    stored_subject_obj = []

    t0 = time.perf_counter()

    # Store in batches
    for batch_start in range(0, n, batch_size):
        batch = facts[batch_start:batch_start + batch_size]
        for fact in batch:
            t_start = time.perf_counter()
            result = await _call_tool("remember", fact)
            latencies.append((time.perf_counter() - t_start) * 1000)
            stored_ids.append(result["fact"]["id"])
            stored_subject_obj.append((fact["subject"], fact["object"]))

    total_time = time.perf_counter() - t0
    sorted_lat = sorted(latencies)

    report["total_time_s"] = round(total_time, 2)
    report["total_facts"] = len(stored_ids)
    report["avg_latency_ms"] = round(statistics.mean(latencies), 2)
    report["p50_ms"] = round(_percentile(sorted_lat, 50), 2)
    report["p95_ms"] = round(_percentile(sorted_lat, 95), 2)
    report["p99_ms"] = round(_percentile(sorted_lat, 99), 2)

    print(f"\n  [volume] {n} facts stored in {total_time:.2f}s")
    print(f"    avg={report['avg_latency_ms']:.1f}ms p50={report['p50_ms']:.1f}ms "
          f"p95={report['p95_ms']:.1f}ms p99={report['p99_ms']:.1f}ms")

    # Verify 10 random facts via search
    import random
    random.seed(42)
    search_indices = random.sample(range(n), 10)
    search_hits = 0
    for idx in search_indices:
        subj, obj = stored_subject_obj[idx]
        result = await _call_tool("search", {"query": subj, "limit": 10})
        found = any(r.get("subject") == subj for r in result.get("results", []))
        if found:
            search_hits += 1
    report["search_verification_rate"] = round(search_hits / 10, 2)
    print(f"    search verification: {search_hits}/10 found")

    # Verify semantic_search for a known pattern
    semantic_pivot = random.randint(0, n - 1)
    sem_subj = f"subject_{semantic_pivot}"
    sem_result = await _call_tool("semantic_search", {
        "query": sem_subj,
        "top_k": 10,
    })
    sem_found = False
    if "semantic_results" in sem_result:
        sem_found = any(
            p.get("payload", {}).get("subject") == sem_subj
            for p in sem_result["semantic_results"]
        )
    report["semantic_found"] = sem_found
    print(f"    semantic_search for '{sem_subj}': {'FOUND' if sem_found else 'NOT FOUND'}")

    return report


# ─── Scenario 2: Learn throughput — 100 calls ────────────────────────────


async def _scenario_learn() -> dict:
    """Call learn() 100 times with synthetic text, measure extraction rate."""
    n = 100
    total_injected = 0
    total_extracted = 0
    latencies = []

    t0 = time.perf_counter()

    for i in range(n):
        # Build a text snippet with 3 "X is Y" facts and 1 decision
        prefix = f"project_{i}_{uuid4().hex[:6]}"
        snippet = (
            f"{prefix}_alpha is feature_{i}_a. "
            f"{prefix}_beta is feature_{i}_b. "
            f"{prefix}_gamma is feature_{i}_c. "
            f"Decision: I chose {prefix}_option because it scales better."
        )
        total_injected += 3  # 3 facts per snippet

        t_start = time.perf_counter()
        result = await _call_tool("learn", {"text": snippet, "source": "loadtest"})
        latencies.append((time.perf_counter() - t_start) * 1000)

        extracted = result.get("facts", [])
        total_extracted += len(extracted)

    total_time = time.perf_counter() - t0
    sorted_lat = sorted(latencies)

    report = {
        "total_time_s": round(total_time, 2),
        "learn_calls": n,
        "total_injected_facts": total_injected,
        "total_extracted_facts": total_extracted,
        "extraction_rate_pct": round(total_extracted / total_injected * 100, 1),
        "extraction_facts_per_sec": round(total_extracted / total_time, 1),
        "avg_latency_ms": round(statistics.mean(latencies), 2),
        "p50_ms": round(_percentile(sorted_lat, 50), 2),
        "p95_ms": round(_percentile(sorted_lat, 95), 2),
    }

    print(f"\n  [learn] {n} calls in {total_time:.2f}s")
    print(f"    extracted {total_extracted}/{total_injected} facts "
          f"({report['extraction_rate_pct']}%) at {report['extraction_facts_per_sec']}/s")
    print(f"    avg={report['avg_latency_ms']:.1f}ms p50={report['p50_ms']:.1f}ms "
          f"p95={report['p95_ms']:.1f}ms")

    assert total_extracted >= total_injected * 0.70, (
        f"Extraction rate too low: {total_extracted}/{total_injected} "
        f"({report['extraction_rate_pct']}%)"
    )

    return report


# ─── Scenario 3: Search stress — 500 calls ──────────────────────────────


async def _scenario_search_stress() -> dict:
    """500 search() calls with random queries, mix of hit/partial/no-match."""
    n = 500
    queries = []
    expected_hits = []

    # Queries: 40% exact-match, 30% partial-match, 30% no-match
    for i in range(n):
        if i < 200:
            # Exact match: existing subject
            idx = i % 1000
            queries.append({"query": f"subject_{idx}", "limit": 5})
            expected_hits.append(True)
        elif i < 350:
            # Partial match
            queries.append({"query": "loadtest", "limit": 5})
            expected_hits.append(True)
        else:
            # No-match
            queries.append({"query": f"xyznonexistent_{uuid4().hex}", "limit": 5})
            expected_hits.append(False)

    latencies = []
    errors = 0
    zero_results = 0

    t0 = time.perf_counter()

    for i in range(n):
        t_start = time.perf_counter()
        try:
            result = await _call_tool("search", queries[i])
            latencies.append((time.perf_counter() - t_start) * 1000)
            total = result.get("total", 0)
            if total == 0:
                zero_results += 1
        except Exception:
            errors += 1
            latencies.append(0)

    total_time = time.perf_counter() - t0
    sorted_lat = sorted([lat for lat in latencies if lat > 0])

    report = {
        "total_calls": n,
        "total_time_s": round(total_time, 2),
        "throughput_calls_per_sec": round(n / total_time, 1),
        "p50_ms": round(_percentile(sorted_lat, 50), 2),
        "p95_ms": round(_percentile(sorted_lat, 95), 2),
        "p99_ms": round(_percentile(sorted_lat, 99), 2),
        "errors": errors,
        "error_rate_pct": round(errors / n * 100, 2),
        "zero_result_count": zero_results,
        "zero_result_rate_pct": round(zero_results / n * 100, 2),
    }

    print(f"\n  [search-stress] {n} calls in {total_time:.2f}s "
          f"({report['throughput_calls_per_sec']}/s)")
    print(f"    p50={report['p50_ms']:.1f}ms p95={report['p95_ms']:.1f}ms "
          f"p99={report['p99_ms']:.1f}ms")
    print(f"    errors={errors} ({report['error_rate_pct']}%), "
          f"zero-results={zero_results} ({report['zero_result_rate_pct']}%)")

    assert errors == 0, f"Search stress had {errors} errors!"
    return report


# ─── Scenario 4: Mixed workload — 9 tools ───────────────────────────────


async def _scenario_mixed_workload() -> dict:
    """Rotate through all 9 tools for 1000 iterations, measure per-tool latency."""
    max_iterations = 1000
    max_duration = 600  # 10 minutes in seconds

    # Tool distribution: remember=20%, search=20%, semantic_search=10%,
    # learn=10%, graph_search=10%, route=10%, get_context=10%, audit=5%, ping=5%
    tool_weights = [
        ("remember", 0.20),
        ("search", 0.20),
        ("semantic_search", 0.10),
        ("learn", 0.10),
        ("graph_search", 0.10),
        ("route", 0.10),
        ("get_context", 0.10),
        ("audit", 0.05),
        ("ping", 0.05),
    ]

    # Build a cyclic schedule
    schedule = []
    for tool_name, weight in tool_weights:
        count = int(weight * max_iterations)
        schedule.extend([tool_name] * count)
    # Fill remaining slots with ping
    while len(schedule) < max_iterations:
        schedule.append("ping")

    import random
    random.seed(42)
    random.shuffle(schedule)

    # Per-tool stats
    per_tool: dict[str, list[float]] = {}
    per_tool_errors: dict[str, int] = {}
    for t, _ in tool_weights:
        per_tool[t] = []
        per_tool_errors[t] = 0

    fact_counter = [0, 2000]  # continue from where volume left off

    def _next_fact_pair():
        fact_counter[0] += 1
        return f"mixed_subj_{fact_counter[0]}", f"mixed_obj_{fact_counter[0]}"

    iterations_done = 0
    t_start = time.perf_counter()

    for idx, tool_name in enumerate(schedule):
        if time.perf_counter() - t_start >= max_duration:
            iterations_done = idx
            break
        iterations_done = idx + 1

        args = {}
        if tool_name == "remember":
            s, o = _next_fact_pair()
            args = {"subject": s, "predicate": "is", "object": o,
                    "confidence": 1.0, "source": "mixed"}
        elif tool_name == "search":
            args = {"query": f"subject_{random.randint(0, 1999)}", "limit": 5}
        elif tool_name == "semantic_search":
            args = {"query": f"test query {random.randint(0, 100)}", "top_k": 5}
        elif tool_name == "learn":
            args = {"text": f"mixed_{idx} is test-fact-{idx}.", "source": "mixed"}
        elif tool_name == "graph_search":
            args = {"query": f"subject_{random.randint(0, 1999)}"}
        elif tool_name == "route":
            args = {"query": f"route query {random.randint(0, 100)}"}
        elif tool_name == "get_context":
            args = {"task": f"subject_{random.randint(0, 1999)}"}
        elif tool_name == "audit":
            args = {"audit_type": "full"}
        elif tool_name == "ping":
            args = {}

        t0 = time.perf_counter()
        try:
            await _call_tool(tool_name, args)
            per_tool[tool_name].append((time.perf_counter() - t0) * 1000)
        except Exception:
            per_tool_errors[tool_name] += 1
            per_tool[tool_name].append((time.perf_counter() - t0) * 1000)

    total_time = time.perf_counter() - t_start

    # Build report
    report = {
        "iterations": iterations_done,
        "total_time_s": round(total_time, 2),
        "throughput_calls_per_sec": round(iterations_done / total_time, 1),
        "per_tool": {},
    }

    print(f"\n  [mixed] {iterations_done} iterations in {total_time:.2f}s "
          f"({report['throughput_calls_per_sec']}/s)")

    for tool_name, _ in tool_weights:
        lats = per_tool.get(tool_name, [])
        errs = per_tool_errors.get(tool_name, 0)
        if lats:
            sorted_l = sorted(lats)
            t_report = {
                "calls": len(lats),
                "p50_ms": round(_percentile(sorted_l, 50), 2),
                "p95_ms": round(_percentile(sorted_l, 95), 2),
                "errors": errs,
                "error_rate_pct": round(errs / len(lats) * 100, 2),
            }
        else:
            t_report = {"calls": 0, "p50_ms": 0, "p95_ms": 0,
                        "errors": errs, "error_rate_pct": 0}
        report["per_tool"][tool_name] = t_report
        print(f"    {tool_name:20s}: calls={t_report['calls']:4d}  "
              f"p50={t_report['p50_ms']:8.1f}ms  p95={t_report['p95_ms']:8.1f}ms  "
              f"errors={t_report['errors']}")

    return report


# ─── Scenario 5: Data integrity after load ──────────────────────────────


async def _scenario_data_integrity(composition, census) -> dict:
    """Count SQLite facts, graph nodes, Qdrant points — verify consistency."""
    provider = await mcp_stdio._get_provider()
    router = await mcp_stdio._get_router()
    graph_router = await mcp_stdio._get_graph_router()
    graph = graph_router.graph
    deps = composition.runtime.dependencies
    assert provider is deps.sqlite and graph is deps.graph

    # SQLite fact count
    sqlite_facts = await provider.search_facts(text=None, limit=100000)
    sqlite_count = len(sqlite_facts)
    assert sqlite_count < 100000, "SQLite integrity read reached its limit"
    print(f"\n  [integrity] SQLite facts: {sqlite_count}")

    # Graph node count
    graph_nodes = graph.get_all_nodes()
    graph_count = len(graph_nodes)
    print(f"    Graph nodes: {graph_count}")

    # Vector store point count via scroll
    vector_prov = router._vector_provider
    assert vector_prov is deps.vector
    qdrant_points = await vector_prov.scroll(limit=100000)
    qdrant_count = len(qdrant_points)
    assert qdrant_count == await vector_prov.count_points(), "Qdrant integrity scroll was incomplete"
    point_types = {point["id"]: point["payload"].get("memory_type") for point in qdrant_points}
    assert len(point_types) == qdrant_count, "Duplicate Qdrant point IDs"

    # Qdrant includes indexed beliefs and facts outside the active SQLite filter.
    # Failed indexing is terminal but does not prove a vector was written.
    active_facts = {str(uuid5(NAMESPACE_DNS, f"fact:{fact.id}")) for fact in sqlite_facts}
    assert len(active_facts) == sqlite_count, "Duplicate SQLite fact IDs"
    known_types = dict.fromkeys(active_facts, "fact")
    failed = set()
    completed = set()
    for _, status, kind, record_id, operation in census:
        if kind in {"fact", "belief"} and operation == f"index_{kind}":
            point_id = str(uuid5(NAMESPACE_DNS, f"{kind}:{record_id}"))
            known_types[point_id] = kind
            (completed if status == "completed" else failed).add(point_id)
    assert all(
        point_id in known_types and known_types[point_id] == kind
        for point_id, kind in point_types.items()
    ), "Unexpected Qdrant point identity or memory type"
    missing_facts = active_facts - point_types.keys()
    if not missing_facts.issubset(failed - completed):
        raise AssertionError("Unexplained missing active fact vectors")
    completed_beliefs = {point_id for point_id in completed if known_types[point_id] == "belief"}
    if not completed_beliefs.issubset(point_types):
        raise AssertionError("Missing completed belief vectors")
    print(f"    Vector store points: {qdrant_count}")

    # Consistency check
    sqlite_qdrant_ok = sqlite_count == qdrant_count
    discrepancies = []

    if not sqlite_qdrant_ok:
        discrepancies.append(
            f"SQLite count ({sqlite_count}) != Qdrant count ({qdrant_count})"
        )

    report = {
        "sqlite_facts": sqlite_count,
        "graph_nodes": graph_count,
        "qdrant_points": qdrant_count,
        "sqlite_eq_qdrant": sqlite_qdrant_ok,
        "discrepancies": discrepancies,
        "vector_beliefs": sum(kind == "belief" for kind in point_types.values()),
        "vector_facts_outside_active_filter": sum(
            kind == "fact" and point_id not in active_facts for point_id, kind in point_types.items()
        ),
        "active_facts_missing_after_failed_index": len(missing_facts),
    }

    print(f"    SQLite == Qdrant: {sqlite_qdrant_ok}")
    if discrepancies:
        for d in discrepancies:
            print(f"    DISCREPANCY: {d}")

    return report


# ─── Memory measurement helper ──────────────────────────────────────────


async def _measure_memory() -> dict:
    """Get current memory usage."""
    return {"vmrss_kb": _get_vmrss_kb()}


# ═══════════════════════════════════════════════════════════════════════
# Main test — runs all 5 scenarios sequentially
# ═══════════════════════════════════════════════════════════════════════


class TestLoadTest:
    """Full load test suite — all scenarios in sequence."""

    async def test_full_loadtest(self, tmp_path, monkeypatch):
        """Run all 5 load test scenarios sequentially and report results."""
        print("\n" + "=" * 72)
        print("  COMPOSITE MEMORY MCP SERVER — LOAD TEST")
        print("=" * 72)
        print("\n--- Warmup (cold composition + first ping) ---")

        async with _load_owner(tmp_path, monkeypatch) as (composition, first_ping_ms, first_use):
            results, summary = await self._run_scenarios(composition, first_ping_ms, first_use)

        TestLoadTest.summary = summary
        TestLoadTest.results = results

    async def _run_scenarios(self, composition, first_ping_ms, first_use):
        print(f"  Cold composition to first ping: {first_ping_ms:.1f}ms")
        results: dict[str, Any] = {"first_ping_ms": first_ping_ms}

        mem_before = await _measure_memory()
        print(f"  VmRSS before: {mem_before['vmrss_kb']} KB")

        # ── Scenario 1: Volume ──
        print("\n" + "-" * 72)
        print("  SCENARIO 1: VOLUME — 1000 facts via remember()")
        print("-" * 72)
        mem_vol_before = await _measure_memory()
        results["volume"] = await _scenario_volume()
        mem_vol_after = await _measure_memory()
        vol_delta = mem_vol_after["vmrss_kb"] - mem_vol_before["vmrss_kb"]
        print(f"  VmRSS delta after volume: {vol_delta:+d} KB")

        # ── Scenario 2: Learn throughput ──
        print("\n" + "-" * 72)
        print("  SCENARIO 2: LEARN THROUGHPUT — 100 learn() calls")
        print("-" * 72)
        mem_learn_before = await _measure_memory()
        results["learn"] = await _scenario_learn()
        mem_learn_after = await _measure_memory()
        learn_delta = mem_learn_after["vmrss_kb"] - mem_learn_before["vmrss_kb"]
        print(f"  VmRSS delta after learn: {learn_delta:+d} KB")

        # ── Scenario 3: Search stress ──
        print("\n" + "-" * 72)
        print("  SCENARIO 3: SEARCH STRESS — 500 search() calls")
        print("-" * 72)
        mem_search_before = await _measure_memory()
        results["search_stress"] = await _scenario_search_stress()
        mem_search_after = await _measure_memory()
        search_delta = mem_search_after["vmrss_kb"] - mem_search_before["vmrss_kb"]
        print(f"  VmRSS delta after search-stress: {search_delta:+d} KB")

        # ── Scenario 4: Mixed workload ──
        print("\n" + "-" * 72)
        print("  SCENARIO 4: MIXED WORKLOAD — 1000 iterations across 9 tools")
        print("-" * 72)
        mem_mixed_before = await _measure_memory()
        results["mixed"] = await _scenario_mixed_workload()
        mem_mixed_after = await _measure_memory()
        mixed_delta = mem_mixed_after["vmrss_kb"] - mem_mixed_before["vmrss_kb"]
        print(f"  VmRSS delta after mixed: {mixed_delta:+d} KB")

        # ── Memory summary ──
        mem_after = await _measure_memory()
        total_delta = mem_after["vmrss_kb"] - mem_before["vmrss_kb"]
        results["memory"] = {
            "vmrss_before_kb": mem_before["vmrss_kb"],
            "vmrss_after_kb": mem_after["vmrss_kb"],
            "vmrss_delta_kb": total_delta,
            "volume_delta_kb": vol_delta,
            "learn_delta_kb": learn_delta,
            "search_delta_kb": search_delta,
            "mixed_delta_kb": mixed_delta,
        }
        print(f"\n  Total VmRSS delta: {total_delta:+d} KB "
              f"({mem_before['vmrss_kb']} -> {mem_after['vmrss_kb']})")

        # ── Scenario 5: Data integrity ──
        print("\n" + "-" * 72)
        print("  SCENARIO 5: DATA INTEGRITY AFTER LOAD")
        print("-" * 72)
        census, epoch = await _wait_for_settlement(composition)
        statuses = [status for _, status, _, _, _ in census]
        results["outbox"] = {status: statuses.count(status) for status in ("completed", "failed")}
        print(
            "  Outbox settled before integrity check: "
            f"completed={results['outbox']['completed']} failed={results['outbox']['failed']}"
        )

        async def read_integrity():
            provider = composition.runtime.dependencies.sqlite
            assert _idle_epoch(composition) == epoch, "Ownership changed before integrity read"
            if await _outbox_census(provider) != census:
                raise AssertionError("Outbox changed before integrity read")
            assert _idle_epoch(composition) == epoch, "Work started before integrity read"
            report = await _scenario_data_integrity(composition, census)
            assert _idle_epoch(composition) == epoch, "Work ran during integrity read"
            if await _outbox_census(provider) != census:
                raise AssertionError("Outbox changed during integrity read")
            assert _idle_epoch(composition) == epoch, "Ownership changed during integrity read"
            return report

        results["integrity"] = await _join_read(read_integrity(), asyncio.get_running_loop().time() + 60.0)
        results["first_model_use"] = first_use()
        print(f"  First real model call: {results['first_model_use']}")

        # ── Final summary ──
        print("\n" + "=" * 72)
        print("  LOAD TEST COMPLETE — SUMMARY")
        print("=" * 72)

        summary_parts = []

        # Volume
        v = results["volume"]
        summary_parts.append(
            f"Volume: {v['total_facts']} facts in {v['total_time_s']}s "
            f"(avg {v['avg_latency_ms']}ms, p50 {v['p50_ms']}ms, "
            f"p95 {v['p95_ms']}ms, p99 {v['p99_ms']}ms)"
        )

        # Learn
        learn = results["learn"]
        summary_parts.append(
            f"Learn: {learn['learn_calls']} calls in {learn['total_time_s']}s, "
            f"{learn['total_extracted_facts']}/{learn['total_injected_facts']} facts "
            f"({learn['extraction_rate_pct']}%) at {learn['extraction_facts_per_sec']}/s"
        )

        # Search stress
        ss = results["search_stress"]
        summary_parts.append(
            f"Search-stress: {ss['total_calls']} calls in {ss['total_time_s']}s "
            f"({ss['throughput_calls_per_sec']}/s), p50 {ss['p50_ms']}ms, "
            f"p95 {ss['p95_ms']}ms, p99 {ss['p99_ms']}ms, "
            f"errors {ss['error_rate_pct']}%"
        )

        # Mixed
        mx = results["mixed"]
        summary_parts.append(
            f"Mixed: {mx['iterations']} iterations in {mx['total_time_s']}s "
            f"({mx['throughput_calls_per_sec']}/s)"
        )
        # Per-tool in mixed
        for tname, trep in mx["per_tool"].items():
            summary_parts.append(
                f"  {tname}: {trep['calls']} calls, p50 {trep['p50_ms']}ms, "
                f"p95 {trep['p95_ms']}ms, errors {trep['error_rate_pct']}%"
            )

        # Memory
        mem = results["memory"]
        summary_parts.append(
            f"Memory: {mem['vmrss_before_kb']} -> {mem['vmrss_after_kb']} KB "
            f"(Δ {mem['vmrss_delta_kb']:+d} KB)"
        )

        # Integrity
        ig = results["integrity"]
        summary_parts.append(
            f"Integrity: SQLite {ig['sqlite_facts']}, "
            f"Graph {ig['graph_nodes']} nodes, "
            f"Qdrant {ig['qdrant_points']} points, "
            f"SQLite==Qdrant: {ig['sqlite_eq_qdrant']}"
        )
        if ig["discrepancies"]:
            summary_parts.append(f"  DISCREPANCIES: {'; '.join(ig['discrepancies'])}")

        summary_text = " | ".join(summary_parts)
        print(f"\n  Load test complete — {summary_text}")

        # No crash assertions
        assert v["search_verification_rate"] >= 0.9, (
            f"Search verification rate too low: {v['search_verification_rate']}"
        )
        assert ss["errors"] == 0, (
            f"Search stress had {ss['errors']} errors!"
        )
        assert ig["sqlite_eq_qdrant"] or abs(ig["sqlite_facts"] - ig["qdrant_points"]) < 100, (
            f"Data integrity violation: SQLite {ig['sqlite_facts']} != Qdrant {ig['qdrant_points']}"
        )

        return results, summary_text
