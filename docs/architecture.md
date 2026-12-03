# Composite Memory MCP Server — Architecture Overview

> **Current status:** latest published GitHub release is `v0.12.0`
> (2026-11-12), default branch `cmms-upgrade-v0.12.0`. PyPI, the official MCP
> Registry, Smithery, and Glama are not published. v0.12.0 merges the
> transport-independent runtime/factory/application layer, the optional
> in-process Hermes native provider, and the gateway series (S01–S20).
> `CMMSRuntime` owns lifecycle and resources; MCP stdio and the in-process
> `[hermes]` path are adapters. A separate native-proxy service is also
> implemented: it owns its runtime and exposes AF_UNIX to a stdlib-only Hermes
> client (see [native proxy](native-proxy.md)); it is not in-process. An optional **loopback-only** HTTP shell is
> available as `memory-server daemon` (requires the `gateway` extra); there is
> no remote/public HTTP/SSE deployment. Neo4j is not wired into the v0.12
> runtime.

```mermaid
flowchart TB
    subgraph Clients["AI Agents / MCP Clients"]
        HC["Hermes Agent"]
        CC["Claude Code"]
        OC["OpenClaw"]
    end

    subgraph CMMS["Composite Memory MCP Server"]
        direction TB

        MCP["MCP Interface\n(stdio transport)"]
        HERMES["Optional Hermes native provider\n(in-process; not a network transport)"]

        subgraph RuntimeLayer["Transport-independent runtime"]
            RF["RuntimeFactory / RuntimeManager"]
            RT["CMMSRuntime\n(lifecycle + resource owner)"]
            APP["Application services"]
        end

        subgraph Tools["MCP Tools (16; native 15)"]
            PING["ping 🔊"]
            REM["remember 💾"]
            SRCH["search 🔍"]
            SEM["semantic_search 🧠"]
            LEARN["learn 📖"]
            CTX["get_context 📋"]
            GRPH["graph_search 🕸️"]
            ROUTE["route 🧭"]
            AUDIT["audit 📊"]
            METRICS["metrics 📈"]
            BELIEF["set_belief / get_belief"]
            CONFLICT["resolve_conflict"]
            REFLECT["reflect"]
        end

        subgraph Router["Hybrid Router (ADR-005)"]
            direction LR
            R1["① RulesEngine\nexact match"]
            R2["② SemanticRouter\nembeddings → LanceDB default / Qdrant optional"]
            R3["③ GraphRouter\nentity relations"]
            R4["④ LLM fallback\n(placeholder)"]
        end

        subgraph Providers["Storage Backends"]
            SQL["SQLite\n(Facts, Decisions,\nSkills, Receipts)"]
            VECTOR["LanceDB default /\nQdrant optional\n(Vectors, Semantic Search)"]
            GRAPH["SimpleGraph\n(in-memory Python dict+set,\nEntity Relations)"]
        end

        subgraph Extractors["Knowledge Extractors (v0.3)"]
            FE["FactExtractor\nSPO triples"]
            DE["DecisionExtractor\ncontext + choice"]
            SE["SkillExtractor\nsteps + constraints"]
        end

        subgraph Eval["Evaluation Engine (v0.5+)"]
            CONF["ConfidenceEngine\nsource + age +\ncorroboration"]
            VAL["Validator\ncandidate→validated\n→trusted→archived"]
            DECAY["DecayEngine\nper-type TTL\nexponential decay"]
            AUD["MemoryAuditor\nconsistency +\norphans + stats"]
        end

        subgraph AutoIndex["Outbox Indexing Bridge (v0.11)"]
            AI_REM["remember() →\nSQLite + outbox"]
            AI_LEARN["learn() →\nSQLite + outbox"]
            AI_DECAY["decay/archive →\nSQLite lifecycle state"]
        end
    end

    Clients -->|MCP stdio| MCP
    HC -.->|in-process MemoryProvider| HERMES
    subgraph HermesProcess["Hermes process — native-proxy mode"]
        NATIVECLIENT["memory_server_proxy client\n(stdlib-only)"]
    end
    subgraph NativeOwnerProcess["Separate CMMS owner process"]
        NATIVESERVICE["native-serve\n(HermesProvider + owned runtime)"]
    end
    HC -.->|MemoryProvider calls| NATIVECLIENT
    NATIVECLIENT -->|AF_UNIX: hello / op / close per call| NATIVESERVICE
    MCP --> RF
    HERMES --> RF
    RF --> RT
    RT --> APP
    APP --> Tools
    
    REM --> SQL
    REM --> AI_REM
    AI_REM --> VECTOR
    AI_REM --> GRAPH
    
    SRCH --> SQL
    SEM --> R2
    LEARN --> Extractors
    LEARN --> AI_LEARN
    AI_LEARN --> VECTOR
    AI_LEARN --> GRAPH
    CTX --> SQL
    CTX --> GRAPH
    GRPH --> GRAPH
    ROUTE --> Router
    
    R1 --> SQL
    R2 --> VECTOR
    R3 --> GRAPH
    R4 -->|"not configured"| ROUTE
    
    Extractors --> SQL
    Extractors --> Eval
    Eval --> SQL
    Eval --> DECAY
    DECAY --> AI_DECAY
```

## Runtime and transports (v0.12.0)

`CMMSRuntime` owns lifecycle, the storage lock, and resources. Adapters reach
it through `RuntimeFactory` (Hermes also uses `RuntimeManager`). MCP stdio is
the default external transport. The Hermes native provider is an optional
in-process integration, not a network transport. Separately, native proxy uses
a stdlib-only AF_UNIX client and a `native-serve` process that owns the runtime;
it is a local IPC path, not an all-in-process composition (details: [native-proxy.md](native-proxy.md)). An optional loopback-only
HTTP shell (`memory-server daemon`, `gateway` extra) serves the profile routes
from a local registry and does not replace MCP stdio. MCP and Hermes are
separate compositions; a process does not hold two runtime owners for one root.

## Data Model (ADR-006)

```
Entity       → {id, type, name, attributes}
Fact         → {subject, predicate, object, confidence, source}
Decision     → {context, choice, rejected_alternatives, reason, source}
Skill        → {name, version, purpose, steps, constraints, validation}
MemoryReceipt→ {id, memory_type, source, created_by, timestamp, confidence,
                verification_status, history}
```

## Verification Lifecycle (current compatibility view)

```
candidate ──→ validated ──→ active ──→ stale ──→ archived ──→ forgotten
  (new)    (conf≥0.7)  (conf≥0.85   (decayed)     (cold)       (index removal)
                         + corr≥2)
```

Backward compatibility maps older terminology: `trusted` is now `active`, and
`deprecated` is now `stale`.

## Routing Priority (ADR-005)

```
Query → RulesEngine → SemanticRouter → GraphRouter → LLM fallback
         (exact)      (embeddings)     (relations)    (future)
```

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.11+ |
| Transport | MCP SDK (stdio) |
| CLI | Typer |
| Data models | Pydantic v2 |
| Facts storage | SQLAlchemy async + aiosqlite |
| Vector search | LanceDB by default; Qdrant optional via `MEMORY_VECTOR_BACKEND=qdrant` |
| Embeddings | sentence-transformers (all-MiniLM-L6-v2) |
| Graph | `SimpleGraph` in-memory Python dict+set engine; Neo4j not wired in v0.11 runtime |
| Testing | pytest + pytest-asyncio |
| Linting | ruff |
