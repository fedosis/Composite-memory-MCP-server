# Composite Memory MCP Server (CMMS)

Composite Memory MCP Server (CMMS) is a beta local-first memory service for AI
agents. It exposes an MCP stdio server plus an optional Hermes native
MemoryProvider integration, with structured storage for facts, beliefs,
provenance receipts, audit data, optional vector retrieval, and graph lookup.

CMMS is meant for agents that need more than a generic vector-only memory layer:
explicit facts remain queryable in SQLite, receipts preserve provenance, vector
and graph retrieval are separate optional layers, and v0.12.0 merges the
transport-independent runtime ownership plus the optional HTTP gateway line.

[![Hermes Native Provider](https://img.shields.io/badge/Hermes-Native_MemoryProvider-blueviolet)](docs/INTEGRATION.md)
[![version](https://img.shields.io/badge/version-0.12.0-blue)]()
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue)]()

## Publication status

Current source of truth: this GitHub repository, default branch
`cmms-upgrade-v0.12.0`; latest GitHub release `v0.12.0` (2026-11-12).

1. **GitHub** — published source and release artifacts (`v0.12.0`).
2. **PyPI** — not published; install from source until publication is verified.
3. **Official MCP Registry** — not published; `server.json` is conservative
   metadata for a future submission, not a registry listing.
4. **Smithery / Glama** — not published; `docs/DIRECTORY_SUBMISSIONS.md` is
   draft copy only.

### What v0.12.0 contains

- **Transport-independent runtime ownership** — `CMMSRuntime` is the single
  lifecycle and resource owner (root lock, storage, outbox, maintenance). MCP
  stdio (`MCPComposition` + `RuntimeFactory`) and the in-process Hermes bridge
  (`HermesRuntimeBridge` + `RuntimeManager`) are adapters, not parallel owners.
- **Optional loopback HTTP gateway** — `memory-server daemon` serves the
  six-route HTTP shell from a local JSON profile registry, with local control
  tokens (`memory-server token`). It is loopback-only and requires the
  `gateway` extra; MCP stdio remains the default external transport.
- **Lifecycle retrieval** — `invalidate`, `include_inactive`, and
  `superseded_by` are available on both the MCP and the native Hermes surface.
- **Owner maintenance substrate** — EX-owned snapshot/rebuild with a durable
  journal, pre-provider recovery, custody fencing, and fail-closed publication.


## Lifecycle retirement and retrieval

Native Hermes and MCP expose `invalidate` for facts and beliefs. Supply a
non-blank `reason`; `to_state` is `discarded` (default), `superseded`, or `stale`.
`superseded` requires `superseded_by`, a distinct active successor of the same
memory type in this store. Optional string `expected_version` provides CAS.
Native defaults to `memory_type="fact"` and actor `agent`; MCP requires
`memory_type` and uses actor `system`. Responses contain exactly `memory`,
`event`, `propagated`, and nullable `superseded_by`.

New successor links and their revisions commit atomically with the lifecycle
transition and share its real event identity. Existing canonical successor links
are preserved without synthesized history. `superseded_by` is private: it does
not expand public relation creation or S09 relation reads. Incompatible occupied
revision schemas fail closed; this change does not rebuild tables.

`search`, `semantic_search`, and `route` default to active-only retrieval on both
surfaces. Pass `include_inactive=true` to opt in to retired memories. Vector
filtering drops only positively known retired IDs, retaining graph and unknown
IDs. Keyword search adds `superseded_by` only to facts with canonical links.

Transport package exports `mcp` and `run` load stdio lazily; the native import
path does not require MCP. Requesting either export still requires the stdio
optional dependencies. This is not a claim of MCP 2 stdio compatibility.

## First-run install

### Prerequisites

- **Python 3.11+**
- **SQLite** (bundled with Python)
- Optional: LanceDB/Qdrant extras for vector search; graph lookup uses the current SimpleGraph layer

### Install

```bash
# Clone the repository
git clone https://github.com/fedosis/Composite-memory-MCP-server.git
cd Composite-memory-MCP-server

# Create and activate a virtual environment
python3.11 -m venv .venv
source .venv/bin/activate

# Install the base package (SQLite facts and keyword search)
pip install .

# Add the default semantic-search stack (CPU embeddings + LanceDB)
python -m pip install --index-url https://download.pytorch.org/whl/cpu \
  --extra-index-url https://pypi.org/simple \
  -e ".[sentence,lancedb]"

# Or install all extras (development/test environment)
pip install -e ".[dev]"
```

The base install deliberately does not include the optional embedding model or
vector database. `semantic_search` and secondary fact indexing require the
`sentence` extra plus a vector backend (`lancedb` by default, or `qdrant`).

### Run the server

```bash
# Start the MCP server (stdio transport) — default external surface
memory-server serve

# Optional: loopback HTTP gateway (needs the gateway extra)
memory-server daemon --help
memory-server token --help

# Inspect the effective storage layout without opening stores
memory-server doctor
```

### Use the tools

The server exposes MCP tools over stdio. For a local MCP client, point the
server command at the virtualenv executable:

```json
{
  "mcpServers": {
    "memory-server": {
      "command": "/absolute/path/to/memory-server/.venv/bin/memory-server",
      "args": ["serve"]
    }
  }
}
```

For a quick local smoke check, run `memory-server --help`. To exercise the MCP
tools, connect through an MCP-compatible client and call the `ping` tool.

### What you can do

| Tool | Purpose |
|------|---------|
| `ping` | Health check / connectivity test |
| `remember` | Store a fact with provenance (supports `evidence.derived_from` chain + `claim_type`) |
| `search` | Keyword search over stored facts (active-only by default) |
| `semantic_search` | Vector similarity search (LanceDB default; Qdrant optional) |
| `get_context` | Retrieve context for a task (active-only by default) |
| `learn` | Extract knowledge from natural language |
| `graph_search` | Entity lookup + pathfinding through the current SimpleGraph layer (supports `relation_type` filter) |
| `add_relation` | Create typed inter-claim relation: `supports` / `contradicts` / `derives` |
| `invalidate` | Discard a fact/belief + demote derived dependents (lifecycle transition) |
| `route` | 4-stage hybrid router |
| `audit` | Memory health report |
| `metrics` | Prometheus metrics |
| `set_belief` / `get_belief` | Belief store management |
| `resolve_conflict` | Resolve belief conflicts |
| `reflect` | 6-mode belief store analysis |
| `tag` | Manage canonical tags: resolve, create, rename, add alias |
| `conflicts` | List caller-profile pending conflicts or mark one resolved |

### Claim stacks (provenance chains + typed relations + lifecycle)

CMMS treats memory as atomic **claims**, not opaque essays. Each fact can carry
an evidence trail with a provenance chain, relations to other claims, and an
active lifecycle so stale knowledge can be discarded without archaeology.

- **Provenance chain** — `remember(metadata={"evidence": {"derived_from": [fact_id, ...], "claim_type": "fact|authority|state"}})` records *why* a claim exists. `derived_from` links a fact to its parents; `claim_type` selects the invalidation class.
- **Typed relations** — `add_relation(source_id, target_id, "supports"|"contradicts"|"derives")` connects claims. Relations are **canonically stored in SQLite** (`claim_relations` table); the in-memory graph is a projection/cache for fast traversal.
- **Active lifecycle** — facts and beliefs transition `candidate → validated → active → stale → archived → forgotten` (plus belief states `superseded/contradicted/discarded`) through an atomic `LifecycleService` that writes `lifecycle_events`, bumps `version`, and checks `expected_version` for race safety.
- **Point discard + propagation** — `invalidate(memory_id, memory_type, reason)` discards a claim and **demotes derived dependents** (confidence × 0.8, floor 0.1) instead of cascading deletion.
- **Live knowledge** — `search`, `get_context`, and belief search return **active-only** by default; pass `include_inactive=True` to see archived/discarded items.

### Run tests and lint

```bash
./scripts/run-tests.sh
ruff check src/
```

---

## Hermes Integration

CMMS can optionally run as a native Hermes MemoryProvider plugin. Hermes is not
a base runtime dependency of the MCP stdio server. The implemented integration
enables lifecycle hooks such as auto-recall, auto-retain, and session-boundary
flushing. It is an in-process Hermes path, not a remote MCP transport.

Install into the *same Python environment that runs the Hermes Gateway* (the
plugin is imported in-process; installing only into an unrelated CMMS virtual
environment will not expose its dependencies to Hermes). For the default
LanceDB backend and local sentence-transformer embeddings:

```bash
python -m pip install --index-url https://download.pytorch.org/whl/cpu \
  --extra-index-url https://pypi.org/simple \
  -e ".[hermes,sentence,lancedb]"
memory-server install-hermes-plugin
```

To register the plugin for a specific profile instead:

```bash
memory-server install-hermes-plugin --hermes-home ~/.hermes/profiles/coder
```

The CPU PyTorch index avoids pulling CUDA libraries on CPU-only installations.
For Qdrant, use `.[hermes,sentence,qdrant]` instead of `.[hermes,sentence,lancedb]`.
For GPU embeddings, replace the CPU PyTorch index with the matching index from
the official PyTorch selector. After installing or updating this **in-process**
provider, run `hermes gateway restart` from an interactive shell and verify its
provider status. This requirement does not apply to a compatible backend-only
update of the separate native service. For that route, see
[Native proxy deployment](docs/native-proxy.md). See the [Hermes Integration
Guide](docs/INTEGRATION.md) for runtime selection and v0.19 compatibility notes.

## Dev Setup

```bash
# Clone and enter
git clone https://github.com/fedosis/Composite-memory-MCP-server.git
cd Composite-memory-MCP-server

# Create venv and install
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Run tests
pytest tests/ -x -q

# Lint
ruff check src/

# CLI
memory-server --help
```

## Docs

- [Agent Discovery](docs/AGENT_DISCOVERY.md) — concise MCP/client/directory metadata, capabilities, transports, and limitations
- [Directory Submission Text](docs/DIRECTORY_SUBMISSIONS.md) — Smithery/Glama-ready draft copy; no external publication performed
- [ADR](docs/ADR.md) — Architecture Decision Records
- [Changelog](CHANGELOG.md) — Release notes and known limitations
- [Integration Guide](docs/INTEGRATION.md) — Hermes MemoryProvider plugin
- [Agent Spec](docs/agent-spec.md) — Implementation specification
- [Technical Design](docs/technical-design.md) — Tech stack + roadmap
- [Architecture](docs/architecture.md) — Mermaid architecture diagram
- [Usage](docs/USAGE.md) — Full usage reference
- [Metrics & Benchmarking](docs/metrics.md) — Metrics and benchmark framework
- [LongMemEval Harness](docs/longmemeval-harness.md) — v0.11 raw/source/canonical retrieval scoring
- [Comparative Analysis](docs/comparative-metrics.md) — Comparative analysis with ChromaDB/SQLite
- [Drift Matrix](docs/drift-matrix.md) — Contract audit
- [Development Plans](docs/plans/) — runtime architecture refactor shipped in v0.12.0; HTTP gateway shell available as the optional loopback `daemon`; Neural Studio remains a proposal
- [Contracts](contracts/) — JSON Schema 2020-12 tool contracts

## Development and deployment checkouts

Use a separate development checkout (for example `~/memory-server-dev`) for
source changes, project-owned skills, tests, commits and pushes. Keep the
operational checkout (for example `~/memory-server`) for authorized deployment
only. Before editing, verify the Git root, branch and working-tree changes;
transfer only the task's named files and preserve unrelated local artifacts.
Installing a skill into an agent profile is separate from changing its source.

## Agent usage skill (bundled)

The portable [memory-server skill](src/memory_server/skills/memory-server/SKILL.md)
ships in this repository and in the Python wheel/sdist. It covers recall before
writing, atomic facts versus extraction and beliefs, provenance, correction,
readback verification, and unavailable/uncertain outcomes. It is an instruction
asset, not a provider installer: it does not enable CMMS or change a data store.

Install/update it using the Python environment where CMMS is installed. Set the
**target profile explicitly** (use `~/.hermes` for the default profile):

```bash
export HERMES_HOME="$HOME/.hermes/profiles/example"
python - <<'PY_SKILL'
import os
import shutil
from importlib.resources import files
from pathlib import Path

home = Path(os.environ["HERMES_HOME"]).expanduser()
if not (home / "config.yaml").is_file():
    raise SystemExit("Set HERMES_HOME to an existing Hermes profile")
source = files("memory_server").joinpath("skills", "memory-server")
target = home / "skills" / "memory-server"
shutil.copytree(str(source), target, dirs_exist_ok=True)
print(target / "SKILL.md")
PY_SKILL
```

This updates the bundled files at `skills/memory-server/`. Load it with
`skill_view(name="memory-server")`. For automatic loading add `memory-server` to
that profile's existing `skills.auto_load` list in `config.yaml`, preserving the
other entries; start a fresh session to load the updated instructions. Repeat for
each profile that uses CMMS. Provider activation is separate: see
[Hermes integration](docs/INTEGRATION.md) or
[native proxy deployment](docs/native-proxy.md).

## API Reference

The MCP stdio surface exposes eighteen tools (`add_relation`, `invalidate`,
`tag`, and `conflicts` included); the native Hermes provider exposes fifteen of
them, without `add_relation`, `tag`, and `conflicts`:

| # | Tool | v0.7 | Description |
|---|------|------|-------------|
| 1 | `ping` | — | Health check |
| 2 | `search` | — | Keyword search over facts |
| 3 | `remember` | — | Store a fact with provenance |
| 4 | `get_context` | — | Retrieve context for a task |
| 5 | `semantic_search` | — | Vector similarity search |
| 6 | `learn` | ✓ | Extract knowledge; optionally extract beliefs |
| 7 | `graph_search` | — | Entity lookup + pathfinding |
| 8 | `add_relation` | — | Typed `supports`/`contradicts`/`derives` relation (MCP only) |
| 9 | `invalidate` | — | Discard a fact/belief and demote derived dependents |
| 10 | `route` | — | 4-stage hybrid router |
| 11 | `audit` | — | Memory health report |
| 12 | `metrics` | — | Prometheus metrics |
| 13 | `set_belief` | ✓ | Create, reinforce, or supersede a belief |
| 14 | `get_belief` | ✓ | Search beliefs with filters |
| 15 | `resolve_conflict` | ✓ | Resolve belief conflicts (manual + auto) |
| 16 | `reflect` | ✓ | 6-mode belief store analysis |
| 17 | `tag` | — | Canonical tags: resolve, create, rename, add alias |
| 18 | `conflicts` | — | List caller-profile pending conflicts or mark resolved |

### v0.7 New Features

- **Belief Model** — Propositional knowledge with confidence, evidence provenance,
  tags, lifecycle states (active, superseded, contradicted, discarded), and
  version tracking.
- **Reflection** — The `reflect()` tool provides 6 analysis modes: overview,
  contradictions, decay, topics, evidence_audit, and confidence histogram.
- **Learn-to-Belief** — `learn(extract_beliefs=True)` automatically extracts
  beliefs from natural language text with evidence linked to extracted facts.
- **Conflict Resolution** — `resolve_conflict()` supports manual resolution
  (keep_a, keep_b, merge, discard_both) and auto-resolution via confidence
  threshold rules.
- **Reinforcement** — `set_belief()` automatically reinforces existing beliefs
  with the same proposition via weighted average confidence.
- **Evidence Audit** — `reflect(mode="evidence_audit")` reports evidence quality
  across all beliefs, detecting beliefs with missing or zero-weight evidence.
- **Decay Analysis** — `reflect(mode="decay")` forecasts lifecycle transitions
  (stale, archived, forgotten) within the next 7 days using belief-specific TTL.

### ping

Health check — verifies the server is running and responsive.

**Arguments:** None

**Response:**
```json
{"status": "ok"}
```

### search

Search for stored facts by query text, subject, predicate, or object.

**Arguments:**
| Parameter  | Type   | Required | Description |
|-----------|--------|----------|-------------|
| `query`   | string | yes      | Text to search across all fact fields |
| `subject` | string | no       | Filter by subject |
| `predicate` | string | no    | Filter by predicate |
| `object`  | string | no       | Filter by object |
| `source`  | string | no       | Filter by source |
| `limit`   | int    | no       | Max results (default: 10) |

**Response:**
```json
{
  "total": 2,
  "results": [
    {"id": "uuid", "subject": "Docker", "predicate": "runs_on", "object": "OMV8", "confidence": 1.0, "source": "test", "created_at": "2025-01-01T00:00:00Z", "updated_at": "2025-01-01T00:00:00Z"}
  ],
  "query": "Docker"
}
```

### remember

Store a new fact in the memory server.

**Arguments:**
| Parameter    | Type   | Required | Description |
|-------------|--------|----------|-------------|
| `subject`   | string | yes      | Subject entity |
| `predicate` | string | yes      | Relation/predicate |
| `object`    | string | yes      | Object entity |
| `confidence` | float | no       | Confidence score 0.0–1.0 (default: 0.5) |
| `source`    | string | no       | Source identifier (default: "manual") |
| `tags`      | list   | no       | Optional tags |

**Response:**
```json
{
  "receipt": {
    "id": "uuid",
    "memory_type": "fact",
    "confidence": 1.0,
    "source": "test",
    "verification_status": "candidate",
    "timestamp": "2025-01-01T00:00:00Z"
  },
  "fact": {
    "id": "uuid",
    "subject": "Docker",
    "predicate": "runs_on",
    "object": "OMV8",
    "confidence": 1.0,
    "source": "test",
    "created_at": "2025-01-01T00:00:00Z",
    "updated_at": "2025-01-01T00:00:00Z"
  }
}
```

### get_context

Retrieve relevant context facts for a given task or subject.

**Arguments:**
| Parameter    | Type   | Required | Description |
|-------------|--------|----------|-------------|
| `task`      | string | yes      | Task description or subject to find context for |
| `subject`   | string | no       | Optional subject filter |
| `max_results` | int  | no       | Max results (default: 10) |

**Response:**
```json
{
  "total": 2,
  "facts": [
    {"id": "uuid", "subject": "Caddy", "predicate": "uses", "object": "Port 443", "confidence": 1.0, "source": "test", "created_at": "2025-01-01T00:00:00Z", "updated_at": "2025-01-01T00:00:00Z"}
  ],
  "task": "Caddy"
}
```

### semantic_search

Semantic search — embed a query, find similar facts via vector similarity, and return ranked results with similarity scores.

Per ADR-005, routing rules (keyword-based exact matches) are evaluated **before** the embedding search. If a rule matches, the result indicates which route should handle the query (e.g., `"route": "sql"`). Otherwise, semantically ranked results are returned.

**Arguments:**
| Parameter        | Type   | Required | Default | Description |
|-----------------|--------|----------|---------|-------------|
| `query`         | string | yes      | —       | Natural language query text |
| `top_k`         | int    | no       | 10      | Maximum number of results |
| `score_threshold` | float | no      | 0.0     | Minimum similarity score 0.0–1.0 |

**Response (rule match):**
```json
{
  "rule_match": {
    "route": "sql",
    "rule_name": "ip_address_query",
    "matched_keyword": "ip of"
  }
}
```

**Response (semantic results):**
```json
{
  "semantic_results": [
    {
      "id": "uuid",
      "score": 0.92,
      "payload": {
        "subject": "Docker",
        "predicate": "runs_on",
        "object": "OMV8",
        "content": "Docker runs on OMV8"
      }
    }
  ],
  "total": 1
}
```

### learn

Extract and store facts, decisions, and skills from natural language text. Runs all three extractors (FactExtractor, DecisionExtractor, SkillExtractor) on the input text, stores extracted items in the memory database, and returns structured results with receipts per item type.

**Arguments:**
| Parameter | Type   | Required | Default | Description |
|-----------|--------|----------|---------|-------------|
| `text`    | string | yes      | —       | Natural language text to extract knowledge from |
| `source`  | string | no       | "user"  | Source identifier for provenance tracking |

**Response:**
```json
{
  "facts": [
    {
      "receipt": {"id": "uuid", "memory_type": "fact", "source": "user", "confidence": 0.5, "verification_status": "candidate"},
      "item": {"id": "uuid", "subject": "Docker", "predicate": "is", "object": "container", "confidence": 0.5, "source": "user"}
    }
  ],
  "decisions": [
    {
      "receipt": {"id": "uuid", "memory_type": "decision", "source": "user", "confidence": 0.5, "verification_status": "candidate"},
      "item": {"id": "uuid", "context": "", "choice": "use Caddy", "reason": "it is simpler", "source": "user"}
    }
  ],
  "skills": [
    {
      "receipt": {"id": "uuid", "memory_type": "skill", "source": "user", "confidence": 0.5, "verification_status": "candidate"},
      "item": {"id": "uuid", "purpose": "deploy docker", "steps": ["pull image", "run container"], "success_rate": 0.5}
    }
  ],
  "receipts": [
    {"id": "uuid", "memory_type": "fact", "source": "user", "verification_status": "candidate"},
    {"id": "uuid", "memory_type": "decision", "source": "user", "verification_status": "candidate"}
  ]
}
```

### graph_search

Search the knowledge graph for entities, relations, and paths between entities.

Supports three search modes depending on which parameters are provided:

**Mode 1 — Query (entity lookup):** Pass a `query` string. The server extracts entity references from
the query and returns matching entities plus their neighbors and the relations between them.

**Mode 2 — Direct node lookup:** Pass an `entity_id` to look up a specific graph node by its ID
and get its neighbors and edges.

**Mode 3 — Pathfinding:** Pass `source_id` and `target_id` to find paths between two entities
in the graph (max depth 4).

**Arguments:**
| Parameter   | Type   | Required | Description |
|-------------|--------|----------|-------------|
| `query`     | string | no       | Text to extract entity references from |
| `entity_id` | string | no       | Direct node ID lookup |
| `source_id` | string | no       | Source entity for pathfinding |
| `target_id` | string | no       | Target entity for pathfinding |

**Response:**
```json
{
  "nodes": [
    {"id": "docker", "name": "Docker", "type": "entity", "attributes": {}},
    {"id": "omv8", "name": "OMV8", "type": "entity", "attributes": {}}
  ],
  "edges": [
    {"source_id": "docker", "target_id": "omv8", "relation": "runs_on", "attributes": {}}
  ],
  "paths": []
}
```

**Pathfinding response:**
```json
{
  "nodes": [],
  "edges": [],
  "paths": [
    [
      {"id": "serveralpha", "name": "ServerAlpha", "type": "entity"},
      {"id": "webapp", "name": "WebApp", "type": "entity"},
      {"id": "postgresql", "name": "PostgreSQL", "type": "entity"}
    ]
  ]
}
```

### route

Route a query through the 4-stage hybrid router (rules → embeddings → graph → LLM fallback).

Per ADR-005, each stage is evaluated in priority order:
1. **Rules:** Keyword-based exact match rules.
2. **Semantic:** Embedding similarity search via the configured vector backend.
3. **Graph:** Entity relation lookup in the knowledge graph.
4. **LLM fallback:** Placeholder for future LLM-based routing.

Returns the result from the highest-priority stage that produces meaningful output.

**Arguments:**
| Parameter        | Type   | Required | Default | Description |
|------------------|--------|----------|---------|-------------|
| `query`          | string | yes      | —       | Natural language query text |
| `top_k`          | int    | no       | 10      | Maximum semantic search results |
| `score_threshold` | float | no       | 0.0     | Minimum similarity score 0.0–1.0 |

**Response (rule match — stage 1):**
```json
{
  "stage": 1,
  "route": "rules",
  "rule_match": {
    "route": "sql",
    "rule_name": "ip_address_query",
    "matched_keyword": "ip of"
  }
}
```

**Response (semantic — stage 2):**
```json
{
  "stage": 2,
  "route": "semantic",
  "semantic_results": [
    {"id": "uuid", "score": 0.92, "payload": {"subject": "Docker", "predicate": "runs_on", "object": "OMV8"}}
  ],
  "total": 1
}
```

**Response (graph — stage 3):**
```json
{
  "stage": 3,
  "route": "graph",
  "graph_result": {
    "entities": [{"id": "docker", "name": "Docker", "type": "entity"}],
    "relations": [{"source_id": "docker", "target_id": "omv8", "relation": "runs_on"}],
    "paths": []
  }
}
```

**Response (LLM fallback — stage 4):**
```json
{
  "stage": 4,
  "route": "llm_fallback",
  "message": "LLM fallback not configured"
}
```

### audit

Run a structured memory audit covering consistency, orphan detection, confidence analysis, lifecycle validation, and index drift detection.

Supports focused sub-audits via the `audit_type` parameter, or a comprehensive `"full"` report.

**Arguments:**
| Parameter    | Type   | Required | Default | Description |
|-------------|--------|----------|---------|-------------|
| `audit_type` | string | no       | "full"  | One of `"full"`, `"consistency"`, `"orphans"`, `"confidence"` |

**Audit checks (full mode):**

| # | Check | Description |
|---|-------|-------------|
| 1 | **Orphan records** | Items in the validator store with no corresponding `MemoryReceipt` |
| 2 | **Missing receipts** | Validator entries referencing receipts that don't exist |
| 3 | **Lifecycle violations** | Items in an invalid lifecycle state or that skipped a required transition |
| 4 | **Confidence issues** | Confidence scores that conflict with current lifecycle state |
| 5 | **SQL/vector drift** | Consistency gaps between SQLite fact storage and the vector index |
| 6 | **SQL/graph drift** | Consistency gaps between SQLite fact storage and the knowledge graph |

When `audit_type` is set to a specific sub-audit (`"consistency"`, `"orphans"`, or `"confidence"`), only the corresponding analysis is returned:

- **consistency** — Checks for deprecated facts with active receipts, zero-confidence facts not marked stale/archived/forgotten, and stale facts with full confidence.
- **orphans** — Scans the graph for nodes with no incoming edges (unlinked facts).
- **confidence** — Analyzes the confidence score distribution, bucket counts, and lists low-confidence items (< 0.3).

**Response:**
```json
{
  "audit_type": "full",
  "warnings": [],
  "errors": [
    "Found 2 items without MemoryReceipt: fact_001, fact_002"
  ],
  "stats": {
    "confidence": {
      "total": 150,
      "buckets": {"0.0-0.3": 5, "0.3-0.5": 20, "0.5-0.7": 45, "0.7-0.85": 50, "0.85-1.0": 30},
      "low_confidence": ["fact_001", "fact_002"]
    },
    "sql_vector_drift": {"drift_pct": 0.0, "sql_count": 150, "vector_count": 150},
    "sql_graph_drift": {"drift_pct": 2.0, "sql_count": 150, "graph_count": 147}
  }
}
```

### metrics

Return a Prometheus-formatted snapshot of all observability metrics. Compatible with any Prometheus scraper or `curl | grep` workflows.

**Arguments:** None

**Response:** Plaintext Prometheus exposition format:
```
# HELP tool_calls_total Total MCP tool calls
# TYPE tool_calls_total counter
tool_calls_total{tool="search",status="success"} 42.0
tool_calls_total{tool="remember",status="success"} 17.0
# HELP search_latency_ms Search latency in ms
# TYPE search_latency_ms histogram
search_latency_ms_bucket{le="1.0"} 0.0
search_latency_ms_bucket{le="5.0"} 5.0
...
```

## Stack

Python 3.11+, MCP SDK, Pydantic, SQLAlchemy, LanceDB/Qdrant vector providers,
SimpleGraph, GitPython, Prometheus Client, OpenTelemetry

## Storage

The server uses a multi-tier storage architecture with SQLite/FTS5 as the primary durable and keyword-search store, backed by optional vector indexes (LanceDB by default for semantic search, Qdrant optional via `MEMORY_VECTOR_BACKEND=qdrant`), a canonical `claim_relations` table for typed inter-claim relations, and the in-memory SimpleGraph graph layer (persisted to a JSON snapshot, `MEMORY_GRAPH_SNAPSHOT_PATH`, default `data/graph.json`) as a fast traversal projection. Neo4j is declared only as a future/optional graph dependency and is not wired into the v0.11 runtime.

### SQLite with WAL Mode

The primary fact store uses SQLite in **WAL (Write-Ahead Logging)** mode for concurrent read performance during background indexing operations:

```sql
PRAGMA journal_mode=WAL;
```

WAL mode allows simultaneous reads while a single writer is active, which is critical for the outbox pattern and background indexing without blocking the MCP tool handler.

### Alembic Migrations

The only supported entrypoint is `alembic.ini` (`alembic/env.py`). It loads
both revision directories and exposes exactly one head, `0014`. The revision
path continues from the `0005` bridge through `0006` read indexes and `0007`
relation read indexes, then `0008` owner identity, `0009` owner fact dedup,
`0010` owner decision dedup, `0011` canonical tags, `0012` pending conflicts,
`0013` fact/decision tags, and `0014` admin audit. The old `migrations/env.py`
fails with instructions to use the official configuration; old revision files
and identifiers remain available.

**PR-3 is not permission to upgrade production.** The historical decision and
fact dedup migrations still delete duplicate rows and owned records. PR-4 must
address that destructive behavior. Test only disposable databases or a verified
SQLite backup; never run `stamp head` to bypass schema work.

Installed-revision transition map (all finish at `0014`):

| Installed revision | Work remaining through the official entrypoint |
|---|---|
| empty/unversioned compatible runtime schema | `70e6afc8d15d`, both branches below, B2, bridge, `0006`, `0007`–`0014` |
| `70e6afc8d15d` | `5d4e3c2b1a0f → 6a7b8c9d0e1f` and `0001 → 0002 → 0003 → 0004`, then B2/bridge, `0006`, `0007`–`0014` |
| `0001` | `0002 → 0003 → 0004`, missing outbox/decision branch, B2/bridge, `0006`, `0007`–`0014` |
| `0002` | `0003 → 0004`, missing outbox/decision branch, B2/bridge, `0006`, `0007`–`0014` |
| `0003` | `0004`, missing outbox/decision branch, B2/bridge, `0006`, `0007`–`0014` |
| `0004` | missing outbox/decision branch, B2/bridge, `0006`, `0007`–`0014` |
| `5d4e3c2b1a0f` | `6a7b8c9d0e1f`, missing `0001–0004`, B2/bridge, `0006`, `0007`–`0014` |
| `6a7b8c9d0e1f` | missing `0001–0004`, B2/bridge, `0006`, `0007`–`0014` |
| `b2f3a4c5d6e7` (B2) | additive `0005` reconciliation, then `0006`, `0007`–`0014` |
| `0005` | `0006`, `0007`–`0014` |
| `0006` | `0007`–`0014` |
| `0007` | `0008 → 0009 → 0010 → 0011 → 0012 → 0013 → 0014` |
| `0008` | `0009 → 0010 → 0011 → 0012 → 0013 → 0014` |
| `0009` | `0010 → 0011 → 0012 → 0013 → 0014` |
| `0010` | `0011 → 0012 → 0013 → 0014` |
| `0011` | `0012 → 0013 → 0014` |
| `0012` | `0013 → 0014` |
| `0013` | `0014` |

`0001` is now a compatibility checkpoint following the explicit historical
initial DDL (`70e6afc8d15d`), not an import of today's ORM. B2 follows `0004`
and depends on `6a7b8c9d0e1f`; `0005` merges those tracks. Thus claim relations
exist before B2. Existing ORM-created tables and already-canonical dedup schemas
are recognized rather than recreated or destructively deduplicated again.
The bridge does not rewrite application rows; incompatible existing schemas
are not silently stamped. Online inspection is required; offline `--sql` is
not an installed-database migration procedure.

To inspect the graph without opening a database (use the repository virtualenv interpreter):

```bash
.venv/bin/python -B -m alembic -c alembic.ini heads
```

For a disposable copy, create a separate ini with absolute `script_location`,
`version_locations`, `prepend_sys_path`, and `sqlalchemy.url` pointing at that
copy. Then run `.venv/bin/python -B -m alembic -c /tmp/copy.ini upgrade head`
from a temporary directory with a clean environment. Do not use the default
relative database URL for installed databases.

The CI gate runs `test_pr3_migration_graph.py`, `test_migration_fact_dedup.py`,
and `TestMigration` on disposable databases. Frozen schemas cover all eight
historical revisions; tests compare original row values, schema, FK/integrity,
FTS contents, idempotence and runtime-created tables. The optional backup test
requires `B5_COPY_SOURCE=/tmp/b5-source.db` and otherwise skips without reading
live data. A real installed-data copy must additionally pass an independent
before/after data comparison; synthetic fixture success is not that proof.

Downgrade across `0005`, B2 or decision dedup is explicitly **irreversible** and
raises before changing schema/version. Restore a verified backup instead;
deleted dedup data cannot be recovered by a reverse DDL operation.

### FTS5 Full-Text Search

The `facts_fts` virtual table provides fast keyword search across fact content:

```sql
CREATE VIRTUAL TABLE facts_fts USING fts5(
  subject, predicate, object, content='facts', content_rowid='id'
);
```

FTS5 enables the `search` tool's full-text capabilities with ranking, prefix queries, and snippet generation.

### Outbox Pattern for Reliable Indexing

Facts are written to the SQLite store first, then queued through an **outbox pattern** for background indexing. In v0.12.0 the server keeps the SQLite write durable even if optional vector indexing or in-memory SimpleGraph indexing is unavailable:

1. Fact is inserted into SQLite (single write transaction)
2. An outbox record is created in a dedicated table or queue
3. A background worker picks up outbox entries and indexes available secondary paths (Qdrant only when that provider/embedder has been initialized in the worker path, plus SimpleGraph relations)
4. On success, the outbox record is marked as processed
5. On failure, the outbox record is retried — the fact is never lost

This ensures that even if vector or graph indexing fails, the fact data is durably stored and can be re-indexed on the next retry.

## Lifecycle

Every fact and extracted memory item passes through a 6-stage lifecycle.
The lifecycle determines how a fact moves from raw ingestion to trusted knowledge and eventual retirement.

### Lifecycle States (v0.6)

| State        | Description |
|-------------|-------------|
| `candidate` | Initial state after ingestion via `remember()` or `learn()`. Low confidence (0.5 default). |
| `validated` | Confidence >= 0.7 — fact has passed an internal quality check. |
| `active`    | Confidence >= 0.85 AND corroboration >= 2 sources. High-reliability knowledge. |
| `stale`     | Confidence has decayed below threshold — fact may be outdated. |
| `archived`  | Stale fact moved to cold storage. Retained for audit but excluded from active queries. |
| `forgotten` | Permanently removed from indexes. Only receipt/provenance metadata preserved. |

### Lifecycle Flow

```
candidate → validated → active → stale → archived → forgotten
```

Transitions are **forward-only** — once promoted, an item can only move forward through the lifecycle. Backward compatibility maps the v0.5 states `"trusted"` → `"active"` and `"deprecated"` → `"stale"`.

### Confidence Scoring

Confidence scores (0.0–1.0) are computed heuristically from:

- **Source reliability**: `verified` (0.9), `admin` (0.85), `inferred` (0.7),
  `extracted` (0.6), `unknown` (0.3)
- **Age decay**: Exponential decay over TTL (default 90 days), minimum 0.3
- **Corroboration boost**: +0.05 for 2 sources, +0.10 for 3+
- **Conflict penalty**: -0.10 for 1 conflict, -0.20 for 2+

### Decay Engine

The `DecayEngine` applies time-based decay to all stored facts:
- TTL-based confidence reduction (default 90 days)
- Archive threshold: facts below 0.3 confidence are flagged for archiving
- Runs on-demand at audit time, not as a background process

### Auto-Indexing

When a fact is stored via `remember()` or `learn()`, the server automatically:

1. **Embeds** the fact text using SentenceTransformer (`all-MiniLM-L6-v2`) when an embedder is initialized
2. **Upserts** the embedding into the initialized outbox vector path (currently Qdrant when available; `semantic_search` itself uses LanceDB by default or Qdrant if configured)
3. **Syncs** to the in-memory SimpleGraph knowledge graph (creates entity nodes + relation edges)

This is best-effort — failures during auto-indexing never crash the caller.

## Observability

The server exposes structured observability through Prometheus metrics and OpenTelemetry instrumentation.

### Prometheus Metrics

A dedicated `/metrics` tool returns Prometheus-formatted output on demand. The `MetricsCollector` singleton tracks key performance indicators across all tool operations.

**Key metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `tool_calls_total` | Counter | `tool`, `status` | Total MCP tool calls by name and success/error status |
| `tool_error_total` | Counter | `tool` | Total errors per tool |
| `search_latency_ms` | Histogram | — | Search latency buckets (1–500 ms) |
| `semantic_search_latency_ms` | Histogram | — | Semantic search latency buckets (10–1000 ms) |
| `remember_latency_ms` | Histogram | — | Remember latency buckets (5–500 ms) |
| `derived_index_drift` | Gauge | — | SQL/vector index drift count (updated on each audit) |
| `reindex_repair_total` | Counter | — | Reindex repairs triggered |
| `sqlite_busy_events_total` | Counter | — | SQLite WAL busy events |

### OpenTelemetry Hooks

Every tool call is wrapped with OpenTelemetry tracing:

```python
tracer = trace.get_tracer(__name__)
```

Spans are created per tool invocation, capturing duration and status. The `tool_call()` context manager on `MetricsCollector` automatically records:
- Start time and duration
- Success/error status
- Exception propagation for error counting

## Development

### Makefile Targets

| Target      | Description |
|------------|-------------|
| `make install` | Install package with dev dependencies (`pip install -e ".[dev]"`) |
| `make test`    | Run unit tests (`pytest tests/ -q`) |
| `make lint`    | Run Ruff linter (`ruff check src/`) |
| `make all`     | Run lint + test sequentially |
| `make migrate` | Apply Alembic migrations (`alembic upgrade head`) |
| `make build`   | Build Python package (`python3 -m build`) |

### CI/CD

GitHub Actions (`.github/workflows/ci.yml`) runs on push/PR to `main`:

| Job | What it runs |
|-----|-------------|
| **lint** | `ruff check src/` |
| **unit-tests** | `pytest tests/ -q` |
| **integration-tests** | `pytest tests/ -q -k "integration or e2e or benchmark"` |
| **contract-tests** | JSON Schema validation + `pytest tests/ -q -k "schema or contract"` |
| **migration-tests** | Frozen legacy revisions, empty/runtime schemas, data/FK/FTS integrity, explicit irreversible downgrade |

## Roadmap

| Phase | Milestone |
|-------|-----------|
| v0.1a | MCP API + SQLite provider + get_context/search/remember |
| v0.2  | Qdrant + embeddings + semantic router |
| v0.3  | LLM extractors + learn() |
| v0.4  | Graph DB + entity relations |
| v0.5  | Confidence engine + validation + decay + auditor + auto-indexing |
| v0.6  | 6-state lifecycle, audit tool, metrics/observability, outbox indexing, storage docs, CI/CD |

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

## Authors

See [AUTHORS.md](AUTHORS.md) for contributor and attribution information.

## Storage isolation

Native Hermes profiles own their SQLite, vector, graph, and lock paths below
`HERMES_HOME` by default. See [the integration guide](docs/INTEGRATION.md) and
[usage migration procedure](docs/USAGE.md).

### Migration safety warning

SQLite is authoritative; vector and graph stores are rebuildable projections.
Native profile/shared/standalone paths are explicit, and remote Qdrant
namespace ambiguity fails closed. An escaping projection symlink is inspected
without following it: startup is degraded-safe and recall is unavailable until
migration. Apply is never run with WAL/SHM/journal sidecars; only a normal
external shutdown may clear them. Never manually checkpoint, delete, or copy
those sidecars. Stop every mixed-version runtime and independently verify it
stopped before attestation. Dry-run `lock_availability: unknown` and unknown
schema/cost are blockers, not approvals. Migration preserves source and legacy
artifacts, uses no-write-through backup/quarantine/rollback, and the operator
edits configuration only after verified data. See [the exact CLI contract](docs/USAGE.md).
