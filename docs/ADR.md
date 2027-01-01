# Architecture Decision Records

# Composite Memory MCP Server

Version: 0.1 Draft

------------------------------------------------------------------------

# ADR-001: Independent MCP Memory Server instead of embedded agent memory

## Status

Accepted

## Context

Agent-specific memory systems create dependency on a particular agent
implementation, limit interoperability, and make long-term evolution
difficult.

Options:

1.  Implement memory inside Hermes.
2.  Implement an independent MCP memory service.

## Decision

Create an independent Composite Memory MCP Server.

Architecture:

    Hermes
    OpenClaw
    Claude Code

          |
          MCP

          |

    Memory Server

## Reasons

-   memory becomes an independent resource;
-   multiple agents can share the same knowledge base;
-   internal storage can evolve without changing clients;
-   enables a unified personal knowledge graph.

## Consequences

Advantages: - portability; - extensibility; - agent independence.

Disadvantages: - additional service; - more complex API design.

------------------------------------------------------------------------

# ADR-002: Composite Memory instead of single Vector RAG

## Status

Accepted

## Context

A vector database answers mainly:

"What is semantically similar?"

It does not efficiently represent: - dependencies; - causality; -
decisions; - procedures.

## Decision

Use specialized memory backends:

    Facts       SQLite/PostgreSQL

    Semantic    LanceDB/Qdrant

    Graph       SimpleGraph now; Neo4j/Graphiti future/optional

    Skills      Git

## Reasons

Different memory types require different storage models.

Examples:

"Server IP?" → SQL

"Previous Caddy problems?" → Vector search

"Which services depend on proxy network?" → Graph

"How to deploy service?" → Skill repository

------------------------------------------------------------------------

# ADR-003: Python as primary implementation language

## Status

Accepted

## Decision

Use Python 3.11+.

## Reasons

Python provides:

-   MCP SDK;
-   Pydantic;
-   strongest AI ecosystem;
-   LLM integration;
-   embedding libraries.

The project is mainly orchestration, not high-performance computing.

## Consequences

Advantages: - rapid development; - easy AI integration.

Disadvantage: - lower raw performance.

------------------------------------------------------------------------

# ADR-004: MCP as external contract

## Status

Accepted

## Decision

All agents communicate with memory only through MCP.

No direct access to internal databases.

## Reasons

Allows:

-   backend replacement;
-   multiple agents;
-   stable interface.

------------------------------------------------------------------------

# ADR-005: Hybrid memory routing

## Status

Accepted

## Context

Pure LLM routing: - expensive; - slow; - unpredictable.

Pure rules: - do not scale.

## Decision

Use layered routing:

    Query

     |
    Rules

     |
    Embedding Router

     |
    Graph Lookup

     |
    LLM fallback

## Responsibilities

Rules: exact deterministic routing.

Embeddings: semantic similarity.

Graph: relations and dependencies.

LLM: complex reasoning.

------------------------------------------------------------------------

# ADR-006: Entity / Fact / Decision / Skill memory model

## Status

Accepted

## Decision

Use four primary knowledge entities.

## Entity

Represents an object.

Examples: - server; - software; - vehicle; - project.

## Fact

Verified statement.

Structure:

    Subject
    Predicate
    Object

Example:

    Docker -> runs_on -> OMV8

## Decision

Represents a chosen solution and its reasoning.

Example:

    Choice:
    Use Caddy

    Reason:
    Better Docker integration

## Skill

Represents procedural knowledge.

Contains: - purpose; - steps; - constraints; - validation.

------------------------------------------------------------------------

# ADR-007: Separate Learn and Store operations

## Status

Accepted

## Context

Direct agent writes can corrupt memory.

## Decision

Use:

    learn()

    Extractor

    Validation

    store()

## Reasons

Learn: understands and classifies knowledge.

Store: persists validated objects.

------------------------------------------------------------------------

# ADR-008: Provenance and Memory Receipt are mandatory

## Status

Accepted

## Decision

Every memory object must contain:

-   source;
-   creator;
-   timestamp;
-   confidence;
-   verification status;
-   history.

## Reasons

Required for:

-   trust;
-   conflict resolution;
-   auditing.

------------------------------------------------------------------------

# ADR-009: Git as procedural memory backend

## Status

Accepted

## Context

Skills require:

-   versioning;
-   history;
-   rollback.

## Decision

Store skills in Git.

Example:

    skills/

    docker-deployment/
        v1
        v2
        tests

## Reasons

Git naturally provides:

-   version control;
-   diff;
-   rollback.

------------------------------------------------------------------------

# ADR-010: Incremental implementation strategy

## Status

Accepted

## v0.1a

Implement:

-   MCP API;
-   Pydantic models;
-   SQLite backend;
-   search;
-   remember;
-   get_context.

## v0.2

Add:

-   embeddings;
-   Qdrant;
-   semantic router.

## v0.3

Add:

-   learn();
-   LLM extractors.

## v0.4

Add:

-   graph database;
-   entity relations.

## v0.5+

Add:

-   confidence engine;
-   validation;
-   decay;
-   memory auditor.

------------------------------------------------------------------------

# ADR-011: Belief Model — propositional knowledge with lifecycle

## Status

Accepted (v0.7)

## Context

The original memory model (facts, decisions, skills) captures structured
knowledge but lacks a way to represent abstract, propositional knowledge
with quantifiable confidence — "what the agent should believe" rather
than "what the agent observed."

Beliefs differ from facts:
- Facts are structured (subject-predicate-object) and verifiable.
- Beliefs are unstructured propositions that may be true with some
  confidence, derived from multiple sources of evidence.

## Decision

Introduce a Belief entity as a first-class memory type alongside facts,
decisions, and skills.

### Data Model

```
Belief
├── id (UUID)
├── proposition (str)         — Free-text belief statement
├── confidence (float 0-1)    — How sure the agent is
├── source (str)              — Origin identifier ("learn", "system", etc.)
├── creator (str)             — Who created it
├── tags (list[str])          — Categorical labels
├── source_ids (list[str])    — Evidence source references
├── lifecycle_state (str)     — active | superseded | contradicted | discarded | stale | archived | forgotten
├── version (int)             — Monotonic version for supersede chain
├── reinforced_at (datetime)  — Last reinforcement timestamp
└── created_at / updated_at   — Timestamps
```

### Lifecycle Integration

Beliefs share the same lifecycle engine as facts (DecayEngine, Validator)
with belief-specific transitions:

| From | To | Condition |
|------|----|-----------|
| active | superseded | Replaced by a higher-confidence belief |
| active | contradicted | Conflicting belief with similar confidence |
| active | stale | TTL exceeded (180 days for beliefs) |
| superseded | stale | TTL exceeded |
| contradicted | stale | TTL exceeded |
| superseded | discarded | Manual cleanup |
| contradicted | discarded | Manual cleanup |
| discarded | archived | TTL expired |
| stale | archived | TTL expired |
| archived | forgotten | TTL expired |

### Evidence / Outbox

Beliefs use the same `Evidence` model and outbox pattern as facts:
- Evidence entries link beliefs to their source facts (source_type, source_id, weight).
- Outbox entries enable async indexing into vector and graph stores.
- `create_in_transaction()` atomically writes belief + evidence + receipt + outbox.

## Consequences

Advantages:
- Agents can express abstract, uncertain knowledge alongside structured facts.
- Evidence provenance enables auditability and conflict resolution.
- Shared lifecycle infrastructure reduces maintenance burden.
- Outbox pattern ensures reliable async indexing.

Disadvantages:
- Additional storage for belief tables and evidence joins.
- Conflict detection is heuristic (keyword-based, not LLM) in v0.7;
  full semantic contradiction detection deferred to v0.8+.

------------------------------------------------------------------------

# ADR-012: Reflection — belief store analysis tools

## Status

Accepted (v0.7)

## Context

Agents accumulate beliefs over time, but without introspection tools
they cannot answer questions like:
- "What do I currently believe?"
- "Which beliefs conflict?"
- "Which beliefs are decaying?"
- "Is my evidence sufficient?"

## Decision

Implement the `reflect()` MCP tool with 6 analysis modes, backed by the
`ReflectEngine` class.

### Reflect Modes

| Mode | Function | Output |
|------|----------|--------|
| `overview` | `overview()` | Total count, lifecycle distribution, confidence buckets, conflict stats, decaying-next-7d estimate, oldest/newest age |
| `contradictions` | `contradictions()` | List of contradictory belief pairs with overlap scores |
| `decay` | `decay_analysis()` | Stale-now/7d counts, archived-7d, forgotten-7d, by-tag stale breakdown |
| `topics` | `topics()` | Tag clusters with count, avg confidence, stale count |
| `evidence_audit` | `evidence_audit()` | With/without evidence counts, avg per belief, by source type, zero-weight entries |
| `confidence` | `confidence_histogram()` | Sorted belief list with evidence counts, 5-bucket histogram |

### Contradiction Detection

Three detection methods (heuristic, v0.7):

1. **Keyword match** — ≥2 overlapping tokens + opposite sentiment
   (stopwords filtered, sentiment pairs like better/worse, like/dislike).
2. **Confidence-weighted** — detection_score ≥ 0.3 AND confidence diff > 0.4.
3. **Source overlap** — ≥2 shared evidence source_ids + opposite sentiment.

### Design Decisions

- All modes load beliefs from the provider via `search_beliefs()` — no
  separate aggregation tables (performance acceptable for <10K beliefs).
- Contradiction detection uses O(n²) pairwise scan with a guard at 447
  beliefs (~100K pairs) — a warning is logged beyond this threshold.
- Histogram uses 5 fixed buckets (0.0-0.3, 0.3-0.5, 0.5-0.7, 0.7-0.9, 0.9-1.0).
- Decay analysis uses belief TTL of 180 days, stale threshold at 70% (126 days).
- All modes accept optional `topic`, `min_confidence`, and `limit` filters.

## Consequences

Advantages:
- Agents gain full introspection into their belief state.
- Contradiction detection enables proactive conflict resolution.
- Decay analysis provides early warning for knowledge that needs refreshing.
- Evidence audit reveals knowledge-quality gaps.
- All modes return empty-store gracefully (no crashes on fresh databases).

Disadvantages:
- O(n²) contradiction scan does not scale to tens of thousands of beliefs.
- Keyword-based contradiction detection has false positives/negatives.
- Decay analysis is snapshot-based, not event-driven — requires periodic
  polling via reflect().

------------------------------------------------------------------------

# ADR-013: Hermes MemoryProvider Integration — Dual Access Path

## Status

Accepted (v0.8)

## Context

CMMS was designed as an MCP-only memory service per ADR-004 (all agents communicate with memory only through MCP). This works for external agents (Claude Code, OpenClaw) but imposes severe limitations within Hermes:

- **No auto-recall**: Hermes calls `prefetch()` before every turn to inject context; MCP-only servers cannot participate
- **No auto-retain**: Hermes calls `sync_turn()` after every turn; MCP-only servers miss ongoing conversations
- **No session hooks**: CMMS cannot flush writer queues on session end/switch
- **Tool isolation**: CMMS tools appear under `mcp_*` namespace

Hermes already has a solved pattern: the native `MemoryProvider` ABC. Three providers (builtin, Honcho, Hindsight) implement it.

## Decision

CMMS supports **two access paths**:

### Path 1: MCP (for external agents) — ADR-004 preserved
- MCP transport at `src/memory_server/transports/mcp_stdio.py`
- All 18 tools available over stdio MCP (an optional loopback HTTP gateway is a separate surface, not a remote MCP endpoint)
- JSON Schema 2020-12 contract validation (`contracts/`)

### Path 2: Hermes MemoryProvider (v0.8)
- Native `MemoryProvider` plugin at `plugins/hermes/provider.py`
- The 15 native CMMS tools as first-class Hermes tools (no `mcp_` prefix; `add_relation`, `tag`, and `conflicts` are MCP-only, 18 MCP tools total)
- Lifecycle: `initialize`, `prefetch`, `queue_prefetch`, `sync_turn`, `on_session_end`, `on_session_switch`, `shutdown`
- Background writer queue for non-blocking writes
- Single storage engine shared between both paths

### Architecture

```
External Agents              Hermes Agent
     |                            |
     MCP                     MemoryProvider
     |                            |
     v                            v
server.py                  plugins/hermes/provider.py
     |                            |
     +------ CMMS Service Layer --+
                    |
           Storage (SQLite/Qdrant/Graph)
```

### Contract Mapping

| Hermes Method | CMMS Service | Description |
|--------------|--------------|-------------|
| `initialize(session_id, **kwargs)` | Connect + start writer queue | kwargs: `hermes_home`, `platform`, `agent_context` |
| `system_prompt_block()` | Static provider info | Memory usage tips |
| `prefetch(query)` | `get_context()` | Fast cached recall |
| `queue_prefetch(query)` | Queue next-turn context load | Background |
| `sync_turn(user, asst, *, messages)` | `learn()` via writer queue | Async batch |
| `get_tool_schemas()` | All 15 native CMMS tools (18 MCP tools total) | No `mcp_` prefix |
| `handle_tool_call(name, args, **kwargs)` | Route to service layer | In-process |
| `on_session_end(messages)` | Flush writer queue | Cleanup |
| `on_session_switch(new_id, *, ...)` | Flush + update cache | Rotation |
| `shutdown()` | Flush, stop, close | Clean exit |

### Security Boundary
- MemoryProvider is **in-process** (same process, same permissions)
- No new network-accessible endpoints
- MCP contract unchanged for external agents
- Profile isolation via `hermes_home` in initialize kwargs

## Reasons
- Eliminates gap between "memory provider" and "MCP memory server" within Hermes
- No data duplication — single storage engine
- External agents continue using MCP unchanged
- Pattern proven by Hindsight provider in production

## Consequences

Advantages:
- Hermes gains auto-recall, auto-retain, session hooks
- All 15 native CMMS tools become first-class Hermes tools (18 CMMS tools are advertised over MCP)
- No MCP transport overhead for Hermes-to-CMMS calls

Disadvantages:
- Two code paths to maintain (MCP + MemoryProvider)
- Risk of divergence between paths
- Sync ABC methods need background thread bridge for async CMMS operations

------------------------------------------------------------------------

# ADR-014: Ternary Relation Model — contradiction|entailment|neutral

## Status

Accepted (v0.9)

## Context

ADR-011 and ADR-012 established a belief store with keyword-based binary
contradiction detection using three heuristics (keyword match,
confidence-weighted, source overlap). This has two major flaws:

1. **False positives**: "Docker is better than Podman" vs "Podman is worse
   than Docker" is detected as a contradiction, but the second proposition
   is logically *entailed* by the first (they express the same sentiment).
2. **Binary only**: The system cannot distinguish between logical
   contradiction (A = ¬A), entailment (A ⇒ B), and unrelated propositions.
   All non-contradictions are treated identically.

Additionally, there is no **context gate** — beliefs from different
conversational contexts are compared without accounting for context
differences, producing spurious contradictions.

Curiosity worker findings:
- CUR-CMMS-LLM-CONFLICT-001: current binary detection produces false positives
- CUR-CMMS-RELATION-001: ternary relation model needed with same_context gate

### Prior Art

The Natural Language Inference (NLI) literature defines the standard
three-way classification used by all major NLI datasets (SNLI, MNLI,
ANLI): contradiction, entailment, and neutral. This card adopts the same
taxonomy for belief relations.

## Decision

Replace the binary `detect_contradictions()` function with a ternary
`RelationClassifier` that outputs one of:

| Relation | Meaning | Example |
|----------|---------|---------|
| `contradiction` | Two beliefs cannot both be true | "Docker is better than Podman" vs "Docker is worse than Podman" |
| `entailment` | One belief logically implies the other | "Docker is better than Podman" vs "Podman is worse than Docker" |
| `neutral` | No logical relation or different context | "Docker is great" vs "Caddy is a web server" |

### same_context Gate

The classifier accepts `context_a` and `context_b` parameters. When
contexts differ (different tags, source domains, or explicit context
strings), the classifier applies the **same_context gate**:

- If `context_a` and `context_b` are explicitly provided and differ, the
  gate is `same_context: false`.
  - With `strict_same_context=true` (default): relation → `neutral`
    regardless of semantic content.
  - With `strict_same_context=false`: relation is computed normally but
    `confidence` is reduced by a context-divergence penalty.
- If contexts are not provided or match, `same_context: true` and
  classification proceeds normally.

### Classification Algorithm (v0.9 — heuristic)

No LLM is used yet (deferred to v1.0). The heuristic algorithm:

1. **Tokenize** both propositions (lowercase, remove stopwords).
2. **Compute overlap** — Jaccard similarity of keyword tokens.
3. **Detect sentiment direction** — check OPPOSITE_SENTIMENT pairs
   (better/worse, like/dislike, good/bad, etc.).
4. **Detect shared sentiment** — check if both use the same direction
   words (both positive or both negative about the same topic).
5. **Classify**:
   - If overlap ≥ 2 AND opposite sentiment → `contradiction`
   - If overlap ≥ 2 AND same sentiment (both positive words OR both
     negative words on the same topic) → `entailment`
   - If overlap ≥ 1 AND neutral words → borderline (confidence < 0.5)
   - Else → `neutral`
6. **Apply same_context gate** — adjust relation/confidence based on
   context match.

### Integration

- `ReflectEngine.contradictions()` is preserved for backward compatibility
  but internally delegates to `RelationClassifier` filtering for
  `contradiction` relations.
- New `ReflectEngine.relations()` mode returns the full ternary output.
- `detect_contradictions()` is replaced by `RelationClassifier.classify_pair()`
  and `RelationClassifier.find_relations()`.
- The `detect_contradictions` module is maintained as a thin wrapper
  until v1.0 removal.

### Schema Changes

- `mode=relations` added to reflect input enum.
- Output schema includes `relation`, `confidence`, and `same_context` fields.
- Backward-compatible: `mode=contradictions` continues to work.

## Reasons

- Ternary classification matches the NLI standard and enables richer
  belief analysis.
- Entailment detection fixes the false positive Docker/Podman case.
- same_context gate prevents spurious cross-context contradictions.
- Heuristic approach is fast (no LLM calls), suitable for v0.9.
- Backward compatibility avoids breaking existing consumers.

## Consequences

Advantages:
- Correct classification of entailment (fixes false positives).
- Context isolation prevents cross-context noise.
- Richer introspection: agents can ask "which beliefs support which".
- Same API contract — existing callers unchanged.

Disadvantages:
- Heuristic entailment detection is less accurate than LLM-based
  (deferred to v1.0).
- Additional computation for same_context comparison.
- Tests need rewriting for the new classification.

------------------------------------------------------------------------

------------------------------------------------------------------------

# ADR-015: LanceDB Vector Store as primary local-first vector backend

## Status

Accepted (v0.10)

## Context

Since v0.2 the project has used Qdrant as the vector database backend for
semantic search. Qdrant works well in server-mode (Docker container) and
in-memory mode for testing, but has several limitations:

1. **Server dependency** — in production Qdrant requires a running Docker
   container or a cloud instance, adding operational complexity.
2. **Startup latency** — the Docker container must be healthy before the
   memory server can serve semantic search.
3. **Resource footprint** — Qdrant's gRPC/REST server adds memory and CPU
   overhead even with a single collection.
4. **No embedded mode on disk** — Qdrant's `:memory:` mode is ephemeral;
   there is no local file-based persistent mode without running a server.

Benchmark CUR-CMMS-VECTORSTORE-BENCH-001 (5K records) identified LanceDB
as the best local-first vector storage option:
- Zero external dependencies (no Docker, no server process).
- Embedded mode: data stored as Arrow tables on local disk.
- Fast cosine search with IVF-PQ index support.
- Native Lance columnar format for efficient storage.
- Python-native API with integrated filtering.
- ~5× lower memory than Qdrant for the same dataset.
- Comparable search latency for <10K vector datasets.

## Decision

Replace Qdrant as the default vector store with LanceDB. Qdrant is
retained as an **optional server-mode backend** for deployments that
prefer a dedicated vector database server.

### Architecture

```
Memory Server
├── SQLiteProvider (always: facts, beliefs, outbox)
├── LanceDBProvider (default: vector search)    ← NEW
├── QdrantProvider (optional: server-mode)       ← preserved
├── SimpleGraph (in-memory graph)
└── EmbeddingProvider (sentence-transformers / mock / OpenAI)
```

### Provider Interface

LanceDBProvider implements the same async interface as QdrantProvider:

| Method | QdrantProvider | LanceDBProvider |
|--------|---------------|-----------------|
| `create_collection()` | ✅ | ✅ |
| `delete_collection()` | ✅ | ✅ |
| `list_collections()` | ✅ | ✅ |
| `upsert()` | ✅ | ✅ |
| `upsert_batch()` | ✅ | ✅ |
| `search()` | ✅ | ✅ |
| `scroll()` | ✅ | ✅ |
| `delete()` | ✅ | ✅ |
| `close()` | ✅ | ✅ |

### Embedding Dependencies

Only `numpy` and `lancedb` are required. No torch or sentence-transformers
are needed for basic vector operations — embeddings are provided by the
existing EmbeddingProvider abstraction.

### Configuration

```python
LanceDBProvider(
    db_path="data/lancedb",      # Path to LanceDB database directory
    table="memories",            # Table name
    metric="cosine",             # Distance metric (cosine | l2 | dot)
    vector_size=384,             # Vector dimensionality
)
```

### Migration Path

No automatic data migration from Qdrant to LanceDB. Users running
production Qdrant can continue using QdrantProvider by setting
`MEMORY_VECTOR_BACKEND=qdrant`. The LanceDBProvider starts with an
empty table.

## Reasons

- **Simpler deployment** — no Docker dependency for vector search.
- **Lower resource usage** — ~5× less memory than Qdrant for <10K vectors.
- **Persistent by default** — data survives server restarts.
- **Same API contract** — LanceDBProvider implements the same interface as
  QdrantProvider, so all existing consumers (router, outbox worker) work
  unchanged.
- **Qdrant preserved** — users who prefer a dedicated vector server can
  still use it.

## Consequences

Advantages:
- Zero operational overhead for local vector search.
- Data persists automatically in LanceDB directory.
- All existing integrations work without code changes to consumers.
- Smaller Docker image (no Qdrant client dependency in base install).

Disadvantages:
- Qdrant users must keep using the `[qdrant]` optional dependency.
- LanceDB is younger (first stable 0.1.0 in 2024) with a smaller ecosystem.
- Large-scale deployments (>100K vectors) may still prefer Qdrant's
  distributed server mode.

------------------------------------------------------------------------

# General architectural principles

Composite Memory MCP Server must be:

-   independent from agents;
-   independent from specific LLMs;
-   extensible;
-   auditable;
-   capable of knowledge evolution.

# ADR-016: Profile-owned coherent CMMS storage roots

Formerly misnumbered as a second ADR-014. ADR-014 remains the ternary
relation model.

Status: Accepted. SQLite remains authoritative; vector and graph stores are
rebuildable projections. Native profile mode resolves all local stores under
one profile root and never uses the installation checkout for data placement.
Sharing is explicit and requires a shared mode plus absolute root. Migration
rebuilds from profile SQL, never imports mixed legacy projections, and is
backup-backed, dry-run-first, resumable, and rollback-capable.

A.6 bounded divergence carried forward: rebuild creates the "decides" edge
whenever BOTH endpoints exist in the eligible corpus, which can include edges
the runtime incremental path would have dropped; runtime/outbox semantics are
unchanged.

------------------------------------------------------------------------

# ADR-017: Transport-independent runtime ownership

## Status

Accepted. Merged and released in `v0.12.0` (2026-11-12); package metadata and
the default branch `cmms-upgrade-v0.12.0` reflect it. Original wording recorded
the pre-merge state on `refactor/runtime-architecture`.

Grounded in `docs/plans/CMMS_Runtime_Architecture_Refactor_Plan.md` §78
and the implemented source (`runtime/runtime.py`, `runtime_factory.py`,
`runtime_manager.py`, `transports/mcp_stdio.py`, `transports/hermes.py`,
`plugins/hermes/provider.py`).

## Context

MCP stdio and the optional in-process Hermes MemoryProvider previously
constructed storage, outbox workers, and shutdown paths independently.
That made it possible for adapters to own parallel writers, diverge on
lifecycle, or drop in-flight work on close.

§78 of the runtime architecture plan records the intended decision:
transports access memory through `CMMSRuntime` and application services
so writers, storage, and semantics are not transport-specific.

## Decision

All transports access memory through `CMMSRuntime` plus application
services. `CMMSRuntime` is the lifecycle and resource owner.

Adapters use composition (`MCPComposition`, `HermesRuntimeBridge`) and
`RuntimeFactory` / `RuntimeManager`; they do not create parallel storage
owners, a second outbox worker, or a second root-lock owner.

Hermes remains optional and in-process. `HermesRuntimeBridge` adapts the
native provider to the runtime. Native extraction is forwarded to the
runtime `submit_native`; queued writer work and owned tasks are tracked
by the runtime.

On shutdown the runtime stops admission, settles and flushes writer
custody, and waits for live native work. Live native work is not
forgotten or cancelled in order to release the root lock. If work is
still live or custody did not settle, shutdown fails closed and retains
the storage lock.

Public MCP tool contracts and network transport scope are unchanged:
MCP stdio remains the external transport; there is no remote HTTP/SSE
endpoint. SQLite remains canonical; vector and graph stores remain
secondary projections.

MCP and Hermes are separate compositions. They do not share one runtime
object instance.

## Reasons

Prevent duplicate writers, storage divergence, and transport-specific
semantics.

## Consequences

Advantages:

- HTTP Gateway and a multi-profile daemon become straightforward later
  without giving transports direct storage ownership.
- Resource ownership and shutdown are easier to reason about.
- Testing can target the runtime without a transport.

Disadvantages:

- Additional abstraction layer.
- Temporary refactor complexity.

This ADR does not add public hooks, config, or network transports.
