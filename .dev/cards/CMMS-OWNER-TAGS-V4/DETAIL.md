# CMMS-OWNER-TAGS-V4A — S2 DETAIL (review candidate)

**Subject/authority.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `2ab05784e4d366443f80ad9633fdc54987c162dc`, tree `f196833bff2130901ad08200fc7e481bfe639fac` (V3A docs review over product commit `51d67a22`; V2C `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`; BASE `79bc779`). Frozen card inputs (SHA-256, verified): `SPEC.md` `5198afeb9b80cb86f8f3b539c4779da968644cbdc01e129edd70a1806804ebd6`; `PLAN.md` `45c6855f35174e17c1d2149acdc447eef79d3089724d6b16cdf1e4cbcd5e8ddc`; `ORCHESTRATION_PLAN.md` `fa13395ea4587a79816eb4d3a747ebc431593be91eb9459e6ed8f7acd82fa987`. PLAN independently APPROVED (`opencode-go / glm-5.3`). This file is **DETAIL only, not IMPL approval**: freeze exact bytes, independent DETAIL review, then implement. No product/test/contract/migration writes or commits in this stage. Card dir is untracked; only `.dev/cards/CMMS-OWNER-TAGS-V4/DETAIL.md` is authored here.

**Route after DETAIL APPROVE:** every product/test writer = `opencode-go / deepseek-v4.1-flash`; independent DETAIL/code reviewer = `opencode-go / glm-5.3`; verify observed provider/model before gated review; never substitute silently. **Budget/caps: 11 editable paths, ≤700 net product+test LOC incl. contract JSON deltas, ≤6 active-work hours**; waits/reviews excluded. **Migration: none; head stays `0011`** (`src/memory_server/profile_migration.py:374`). No dependency additions, no live CMMS, no push/deploy/commit, no production migration. Parent V4 is **not** complete on V4A PASS (V4B deferred).

## Verified base findings, reviewer folds, and exact line cites (checked at subject)

- **Identity plumbing (source verified).** `src/memory_server/transports/mcp_stdio.py`: `_request_identity` `:489`; `_DirectMCP.call_tool` set/reset `:501-512`; getters `_get_router/_get_graph_router/_get_hybrid_router` `:564-589`. `semantic_search_tool` `:780-810`; `graph_search_tool` `:813-856`; `route_tool` `:912-948` — all three currently ignore `_request_identity`. `search_tool` reads it at `:629`; `get_context_tool` forwards at `:669`; `get_belief_tool` computes owner scope at `:1189`.
- **Failure envelope pinned by `tests/test_provider_wiring.py:1762-1768` (reviewer fold a).** Reuse verbatim `_projection_error` (`mcp_stdio.py:363-373`): `json.dumps({"error": "E_PROJECTION_UNAVAILABLE", "message": message, "hint": PROJECTION_MIGRATION_HINT})`, `PROJECTION_MIGRATION_HINT` `:360`, mapped by `_stable_projection_errors` `:376-389`. All three tools already carry `@_stable_projection_errors`. No new error code/envelope. Message never contains caller identity or SQL.
- **Router guard surfaces.** `EmbeddingRouter.route` `src/memory_server/router/embedding_router.py:82-87` (rule check then `self.search`); `search` `:130-135` (embed at `:150`, provider at `:157`); `search_outcome` `:181-184` (native submit at `:186`). `HybridRouter.route` `src/memory_server/router/hybrid_router.py:237-242` (`_search_all` calls `:275,294`); `_search_all` `:396-401` (FTS `:419-`, embed/vector `:440-`, graph `:495-`).
- **Public schema delta / pins (source verified).** Current contract SHA-256 before edit: `contracts/route.schema.json` `400629e1766de8aca8b4b39215292ae2a893b7c220c296ec7517c2b011599797`; `contracts/semantic_search.schema.json` `719fa9aa1a00c270393ad873c5d906118ddadc795737ee0e20c63242714fede9`; `contracts/graph_search.schema.json` `dbac0c0d972a5717ac63e07ba29d89e971a487fce1bed68cc631c6203e195007`. `tests/test_runtime_baseline.py`: `expected_current_mcp_tools` `:164-188` (additions dict `:171-181` already has route/semantic_search include_inactive, no graph_search entry); `expected_current_mcp_entry` `:191-198` (only `happy.invalidate`); `expected_current_contract_inventory` `:201-218` (all_owners loop currently only `search,get_context,get_belief` at `:215-217`); live no-client-id happy comparison `:754-772`; fixture/current check `:872`. `tests/test_v1_owner_identity.py`: `_ALL_OWNERS_TOOLS` `:412`; `_contract` `:424-432`; wire matrix `:738-768` and `_violations` have no content assertions for valid desk-a calls (reviewer fold d). `tests/test_v2c_owner_retrieval.py`: allowed-set assertion `:761-770` (rejecting `all_owners` on every tool outside 3-name set at `:769-770`; reviewer fold c). `tests/test_mcp_contract_parity.py`: `HAPPY_CASES` happy.3 semantic `:51`, happy.4 graph `:52`, happy.5 route `:53`, happy.11 graph `:71`; `parity_capture` runs real `serve --client-id desk-a` `:281-293`; happy match calls `expected_current_mcp_entry` `:316-334` (`:318` call); strict graph raw equality `:516-522`; graph response key schema `:578-581`. Fixture `tests/fixtures/runtime_contracts.json` is **not edited** (SHA pin `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`); its entries carry legacy graph/route/semantic outputs.
- **all_owners semantics / docstrings (reviewer fold b).** `owner_scope = identity.canonical if identity is not None and not all_owners else None`. `all_owners=True` without identity is a harmless no-op (owner_scope `None`, legacy unfiltered read); with identity + `all_owners=True` also legacy unfiltered. Tool **function docstrings stay byte-identical** (FastMCP `description` is snapshot-compared via `canonical_mcp_tools`); document the no-op with the exact inline comment line locked in §4.3 (not a docstring edit).
- **Deferred surfaces verified untouched.** `retrieval_candidates.resolve_semantic/resolve_graph` signatures already carry keyword-only `owner_scope=None` (`src/memory_server/application/retrieval_candidates.py:72-84,124-135`); gateway `validate_read_command` rejects non-empty tags with `E_PERMISSION_DENIED` (`src/memory_server/application/remote_beliefs.py:109-130`); `mask_context_package` exact keys (`src/memory_server/application/gateway_retrieval.py:81-111`); native `_handle_get_belief` passes raw parsed tags to provider (`src/memory_server/plugins/hermes/provider.py:1709-1752`). Native schema: 15 tools (`schema_v1.TOOL_NAMES`), current `schema_v1.schema_hash() == 566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8`; plugin-dist artifacts `schema_v1.json` SHA `dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d`, `system_prompt.txt` SHA `af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539`.
- **Head/migration pins.** `profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0011"})` (`profile_migration.py:374`); `alembic/versions` ends `0011_canonical_tags.py`; `migrations/versions` has 5 legacy files; `tests/test_pr3_migration_graph.py:20` `HEAD="0011"`. No migration path is editable.
- **Baseline/environment.** Active shell Python 3.14.9 imports `mcp 2.x` and cannot import `memory_server.transports.mcp_stdio` (`ModuleNotFoundError: No module named 'mcp.server.fastmcp'`). V3 evidence runner used isolated `/home/shtorm/memory-server/.venv/bin/python` (Python 3.14.7, resolves `mcp 1.30.0`, FastMCP available) with `PYTHONPATH=<candidate>/src:<candidate>`, `PYTHONDONTWRITEBYTECODE=1`, `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`, `-p pytest_asyncio.plugin -p no:cacheprovider`, `HOME/TMPDIR/XDG_CACHE_HOME/--basetemp` under scratch. Known pre-existing/BASE items to record separately, never attribute to V4A: `test_bulk_import_is_not_published_as_a_new_tool` fail; `profile_migration` s204/s304; full-order `E_WRITER_STATE_UNKNOWN` flake; `tests/test_cmms_series_review_gates.py` f1 pair; `tests/test_runtime_baseline.py` C00 no-client-id fixture errors (BASE 42 errors); C00 oracle env absent; V1 clean capsule absent (`EVIDENCE_GAP`, not PASS); C07 env-gated skip. `graph/lancedb` stale `'0008'` stamp suites not selected (outside allowlist).

## Exact editable paths and boundaries (11; zero slack)

1. `src/memory_server/transports/mcp_stdio.py`
2. `src/memory_server/router/embedding_router.py`
3. `src/memory_server/router/hybrid_router.py`
4. `contracts/route.schema.json`
5. `contracts/semantic_search.schema.json`
6. `contracts/graph_search.schema.json`
7. `tests/test_v4_entrypoint_eligibility.py` (**new**)
8. `tests/test_runtime_baseline.py` (**only expected-current tool/inventory/entry helpers**)
9. `tests/test_mcp_contract_parity.py` (**only narrow expected-current happy/strict graph assertions for the three tools**)
10. `tests/test_v1_owner_identity.py` (**only `_ALL_OWNERS_TOOLS` widening at `:412`**)
11. `tests/test_v2c_owner_retrieval.py` (**only `all_owners` allowed-set assertions at `:761-770`**)

Everything else read-only: gateway HTTP/`remote_beliefs`/`gateway_retrieval`, `retrieval_candidates`, `providers/{qdrant,lancedb,graph}_provider.py`, `projection_rebuild.py`, native schema/plugin/proxy/`plugin-dist`, `application/belief_service.py` (byte-pinned `646b87f`), `get_context`/`get_belief` API/response types, `storage/models/*`, `alembic/versions/*`, `migrations/*`, `tests/fixtures/runtime_contracts.json`, historical V1/V2/V3 product code, `/home/shtorm/memory-server-dev`.

## 1. Contract JSON exact deltas (paths 4-6)

Insert the same property into `input.properties` of each file; keep `additionalProperties: false`, `required` arrays, tool names/descriptions/versions, and all outputs unchanged:

```json
      "all_owners": {
        "type": "boolean",
        "description": "Return rows from every owner partition (explicit all-owners read); default false",
        "default": false
      }
```

Insertion (single occurrence; mind preceding comma):
- `contracts/route.schema.json`: after `"include_inactive": { "type": "boolean", "default": false },` (currently line 20) before `"query"`.
- `contracts/semantic_search.schema.json`: after `"include_inactive": { "type": "boolean", "default": false },` before `"query"`.
- `contracts/graph_search.schema.json`: after the `"target_id"` property object (before closing `properties` brace); do **not** add/remove `relation_type` (pre-existing `graph_search` contract drift stays as `tests/fixtures/runtime_contracts.json` records).

No other contract file changes; no new identity-named properties (`owner`, `client_id`, `clientId`, `cmmsClientId`, `caller_identity` remain absent).

## 2. Router guard edits (paths 2-3)

### 2.1 `src/memory_server/router/embedding_router.py`

Add module constant near `DEFAULT_SCORE_THRESHOLD` (`:33`):

```python
OWNER_SCOPED_PROJECTION_ERROR = (
    "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"
)
```

Change the three public signatures and add first-statement guards (existing position/behavior calls without the keyword are unchanged):

```python
    async def route(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> dict[str, Any]:
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        ... existing body byte-unchanged ...
```

```python
    async def search(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> list[dict[str, Any]]:
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        ... existing body byte-unchanged ...
```

```python
    async def search_outcome(
        self,
        query: str,
        *,
        top_k: int,
        score_threshold: float | None,
        native: NativeSubmitter,
        owner_scope: str | None = None,
    ) -> SourceOutcome:
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        ... existing body byte-unchanged ...
```

Guards execute **before** empty-query/rule evaluation (`route`), before `self._embedder.embed` / provider search (`search`), and before `native(...)`/`handle.result()` (`search_outcome`). No other method changes.

### 2.2 `src/memory_server/router/hybrid_router.py`

Add module constant near `ROUTE_RESULT_MAX_BYTES` (`:36`):

```python
OWNER_SCOPED_PROJECTION_ERROR = (
    "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"
)
```

Change `route` and `_search_all`; both guards first; both `_search_all` calls in `route` pass the keyword:

```python
    async def route(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> dict[str, Any]:
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        ... existing body with the two calls changed to:
        # at current :275 and :294
        all_ranked, saw_oversized = await self._search_all(
            query, top_k, score_threshold, owner_scope=owner_scope
        )
        ... rest byte-unchanged ...
```

```python
    async def _search_all(
        self,
        query: str,
        top_k: int = DEFAULT_TOP_K,
        score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
        *,
        owner_scope: str | None = None,
    ) -> tuple[list[RankResult], bool]:
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)
        ... existing body byte-unchanged ...
```

Guard executes before `top_k` validation, empty-query LLM fallback, rules evaluation, FTS (`search_facts`), embedding/vector search, and `query_bounded`. No changes to `collect_strict`, `serialize_route_result`, `_route_envelope`, or existing behavior for `owner_scope is None`.

## 3. Tool handler edits (path 1)

Add module constant next to `PROJECTION_MIGRATION_HINT` (`:360`):

```python
OWNER_SCOPED_GRAPH_PROJECTION_ERROR = (
    "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable"
)
```

### 3.1 `semantic_search_tool` (`:780-810`)

Trailing parameter and body (docstring byte-unchanged):

```python
async def semantic_search_tool(
    query: str = "",
    top_k: int = get_settings().semantic_top_k,
    score_threshold: float = get_settings().semantic_score_threshold,
    include_inactive: bool = False,
    all_owners: bool = False,
) -> str:
    ... existing docstring byte-unchanged ...
    collector = get_collector()
    with collector.tool_call("semantic_search") as _ctx:
        identity = _request_identity.get()
        # all_owners=True without identity is a harmless no-op (legacy unfiltered read).
        owner_scope = identity.canonical if identity is not None and not all_owners else None
        router = await _get_router()
        results = await router.route(
            query=query,
            top_k=top_k,
            score_threshold=score_threshold,
            owner_scope=owner_scope,
        )
        retired = set() if include_inactive else await load_retired(await _get_provider())
        results = rebuild_semantic_payload(results, retired, include_inactive)
        return _serialize_route_result(results)
```

### 3.2 `graph_search_tool` (`:813-856`)

Trailing parameter and body (docstring byte-unchanged); guard is **before** `_runtime_or_raise().app` / `GraphSearchCommand` / `application.graph.search`:

```python
async def graph_search_tool(
    query: str = "",
    entity_id: str = "",
    source_id: str = "",
    target_id: str = "",
    relation_type: str = "",
    all_owners: bool = False,
) -> str:
    ... existing docstring byte-unchanged ...
    collector = get_collector()
    with collector.tool_call("graph_search") as _ctx:
        identity = _request_identity.get()
        # all_owners=True without identity is a harmless no-op (legacy unfiltered read).
        owner_scope = identity.canonical if identity is not None and not all_owners else None
        if owner_scope is not None:
            raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)
        application = _runtime_or_raise().app
        if application is None:
            raise RuntimeNotReadyError()
        command = GraphSearchCommand(
            query=query,
            entity_id=entity_id,
            source_id=source_id,
            target_id=target_id,
            relation_type=relation_type,
        )
        result = await application.graph.search(command)
        return json.dumps(result)
```

### 3.3 `route_tool` (`:912-948`)

Trailing parameter and body (docstring byte-unchanged):

```python
async def route_tool(
    query: str = "",
    top_k: int = get_settings().semantic_top_k,
    score_threshold: float = get_settings().semantic_score_threshold,
    include_inactive: bool = False,
    all_owners: bool = False,
) -> str:
    ... existing docstring byte-unchanged ...
    collector = get_collector()
    with collector.tool_call("route") as _ctx:
        identity = _request_identity.get()
        # all_owners=True without identity is a harmless no-op (legacy unfiltered read).
        owner_scope = identity.canonical if identity is not None and not all_owners else None
        router = await _get_hybrid_router()
        result = await router.route(
            query=query,
            top_k=top_k,
            score_threshold=score_threshold,
            owner_scope=owner_scope,
        )
        retired = set() if include_inactive else await load_retired(await _get_provider())
        result = rebuild_semantic_payload(result, retired, include_inactive)
        result = rebuild_route_payload(result, retired, include_inactive)
        if isinstance(result, dict) and result.get("error") in {
            "E_VALIDATION",
            "E_FRAME",
            "E_GRAPH_BACKEND",
        }:
            _ctx["status"] = "error"
        return _serialize_route_result(result)
```

No signature changes to `search_tool`/`get_context_tool`/`get_belief_tool`; no response-type/owner-metadata additions to these three tools.

## 4. Pin edits (paths 8-11)

### 4.1 `tests/test_runtime_baseline.py`

In `expected_current_mcp_tools` additions (`:171-181`) replace/extend to:

```python
    additions = {
        "invalidate": {
            "to_state": {"default": "discarded", "title": "To State", "type": "string"},
            "superseded_by": {"default": "", "title": "Superseded By", "type": "string"},
        },
        "route": {"include_inactive": include_inactive.copy(), "all_owners": all_owners.copy()},
        "search": {"include_inactive": include_inactive.copy(), "all_owners": all_owners.copy()},
        "get_context": {"all_owners": all_owners.copy()},
        "get_belief": {"all_owners": all_owners.copy()},
        "semantic_search": {"include_inactive": include_inactive.copy(), "all_owners": all_owners.copy()},
        "graph_search": {"all_owners": all_owners.copy()},
    }
```

Before `expected_current_mcp_entry` (`:191`) add constants and extend the helper (backward-compatible default `identified=False`; runtime baseline live capture remains non-identified legacy):

```python
PROJECTION_MIGRATION_HINT = "Run `memory-server migrate-profile-storage` to rebuild unavailable projections."
OWNER_SCOPED_PROJECTION_MESSAGES = {
    "happy.3.semantic_search": "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable",
    "happy.4.graph_search": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
    "happy.5.route": "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable",
    "happy.11.graph_search": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
}


def expected_current_mcp_entry(key, historical_entry, *, identified=False):
    entry = deepcopy(historical_entry)
    if key == "happy.invalidate":
        payload = json.loads(entry["observed"])
        assert "superseded_by" not in payload
        payload["superseded_by"] = None
        entry["observed"] = _project(key, json.dumps(payload))
    if identified and key in OWNER_SCOPED_PROJECTION_MESSAGES:
        payload = json.dumps(
            {
                "error": "E_PROJECTION_UNAVAILABLE",
                "message": OWNER_SCOPED_PROJECTION_MESSAGES[key],
                "hint": PROJECTION_MIGRATION_HINT,
            }
        )
        entry["raw"] = payload
        entry["observed"] = _project(key, payload)
        entry["transcript_sha256"] = _sha(payload)
        entry["isError"] = False
    return entry
```

In `expected_current_contract_inventory` replace the all_owners loop (`:215-217`) with:

```python
    for name in ("search", "get_context", "get_belief", "route", "semantic_search", "graph_search"):
        assert "all_owners" not in tools[name]
        tools[name] = sorted([*tools[name], "all_owners"])
```

Do **not** edit `test_mcp_stdio_call_tool_happy_paths_match_snapshot` (`:754-772`), `test_baseline_snapshots_were_produced_by_real_transports` (`:872`), `_capture_contracts`, `_contract_drift`, or fixture bytes. `graph_search`'s pre-existing `relation_type` contract drift stays `only_in_live_tool: ['relation_type']`.

### 4.2 `tests/test_mcp_contract_parity.py`

- At `:318` change the call to:
  `expected = expected_current_mcp_entry(key, oracle["mcp"]["entries"][key], identified=True)`
- Replace body of `test_mcp_graph_cases_preserve_nodes_edges_paths_exactly` (`:516-522`) with exact identified-state assertions (node name retained):

```python
def test_mcp_graph_cases_preserve_nodes_edges_paths_exactly(oracle, parity_capture):
    entries = oracle["mcp"]["entries"]
    for key in ("happy.4.graph_search", "happy.11.graph_search"):
        assert parity_capture[key]["observed"] == expected_current_mcp_entry(
            key, entries[key], identified=True
        )["observed"]
        payload = json.loads(parity_capture[key]["raw"])
        assert list(payload) == ["error", "message", "hint"]
        assert payload == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
            "hint": "Run `memory-server migrate-profile-storage` to rebuild unavailable projections.",
        }
```

- Replace `test_mcp_graph_response_schema` (`:578-581`) with:

```python
def test_mcp_graph_response_schema(parity_capture):
    relation = json.loads(parity_capture["happy.11.graph_search"]["raw"])
    assert list(relation) == ["error", "message", "hint"]
    assert set(relation) == {"error", "message", "hint"}
    assert relation == {
        "error": "E_PROJECTION_UNAVAILABLE",
        "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
        "hint": "Run `memory-server migrate-profile-storage` to rebuild unavailable projections.",
    }
```

`HAPPY_CASES`, `INVALID_CASES`, `EXPECTED_TOOLS`, fixture hashes, `test_quality_route_published_result` (calls router directly without `owner_scope`, unchanged), and all other nodes remain byte-unchanged.

### 4.3 `tests/test_v1_owner_identity.py`

Line `:412` only:

```python
_ALL_OWNERS_TOOLS = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
```

`_contract` already strips `all_owners` and checks shape `{"default": False, "title": "All Owners", "type": "boolean"}`; wire matrix has no content assertions for these tools (fold d). No other V1 edit.

### 4.4 `tests/test_v2c_owner_retrieval.py`

In `test_v2c_retrieval_service_and_tool_identity_forwarding_schema` (`:761-770`) widen both literal allowed sets to the same six names (only this assertion changes):

```python
        expected = {"default": False, "title": "All Owners", "type": "boolean"}
        allowed = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
        for name in allowed:
            assert tools[name]["properties"]["all_owners"] == expected, name
        forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
        for name, schema in tools.items():
            properties = schema.get("properties", {})
            assert forbidden.isdisjoint(properties), name
            if name not in allowed:
                assert "all_owners" not in properties, name
```

No other V2C change.

## 5. New file `tests/test_v4_entrypoint_eligibility.py` (path 7; exact nodes)

Six nodes exactly (names match PLAN): `test_v4_route_semantic_graph_identified_default_fails_closed`, `test_v4_route_semantic_graph_all_owners_and_no_identity_unchanged`, `test_v4_routers_reject_owner_scope_before_backends`, `test_v4_tool_schemas_all_owners_and_native_proxy_unchanged`, `test_v4_deferred_surfaces_not_widened_and_explicit_errors_preserved`, `test_v4_head_0011_no_migration_delta`. Import `mcp_stdio`/provider lazily inside nodes so collection under mcp2 still discovers tests (execution requires C00-compatible `mcp 1.30.0`).

```python
"""V4A: fail-closed owner eligibility for direct route/semantic_search/graph_search."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest


def _fake_composition(app=None):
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

    return SimpleNamespace(runtime=Runtime(), app=app)


@pytest.mark.asyncio
async def test_v4_route_semantic_graph_identified_default_fails_closed(monkeypatch):
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.transports import mcp_stdio

    calls = []

    class Rules:
        def evaluate(self, query):
            calls.append(("rules", query))
            raise AssertionError("rules evaluated")

    class Embedder:
        def embed(self, query):
            calls.append(("embed", query))
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            calls.append(("vector", kwargs))
            raise AssertionError("vector called")

    class FTS:
        async def search_facts(self, **kwargs):
            calls.append(("fts", kwargs))
            raise AssertionError("fts called")

    embedding = EmbeddingRouter(vector_provider=Vector(), embedder=Embedder(), rules=Rules())
    graph_router = GraphRouter(graph=SimpleGraph())

    def explode_graph(*args, **kwargs):
        calls.append(("graph", args, kwargs))
        raise AssertionError("graph called")

    graph_router.query_bounded = explode_graph
    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
        graph=SimpleGraph(), fts_provider=FTS(),
    )
    hybrid._graph_router = graph_router

    async def fail_provider():
        calls.append(("provider",))
        raise AssertionError("provider queried")

    async def get_router():
        return embedding

    async def get_hybrid():
        return hybrid

    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: _fake_composition(app=None))
    monkeypatch.setattr(mcp_stdio, "_get_provider", fail_provider)
    monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
    monkeypatch.setattr(mcp_stdio, "_get_hybrid_router", get_hybrid)

    identity = DirectCallerIdentity("direct:desk-a")
    token = mcp_stdio._request_identity.set(identity)
    try:
        semantic = json.loads(await mcp_stdio.semantic_search_tool(query="v4 alpha"))
        route = json.loads(await mcp_stdio.route_tool(query="v4 alpha", top_k=3))
        graph = json.loads(await mcp_stdio.graph_search_tool(query="v4 alpha"))
    finally:
        mcp_stdio._request_identity.reset(token)

    assert calls == []
    for payload, message in (
        (semantic, "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"),
        (route, "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"),
        (graph, "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable"),
    ):
        assert payload == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": message,
            "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
        }
        assert "direct:desk-a" not in payload["message"]
        assert not {"semantic_results", "nodes", "edges", "paths"} & set(payload)


@pytest.mark.asyncio
async def test_v4_route_semantic_graph_all_owners_and_no_identity_unchanged(monkeypatch):
    import inspect

    from memory_server.application.contracts import DirectCallerIdentity, GraphPolicy
    from memory_server.application.graph_service import GraphService
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.router.rules import RoutingRule, RoutingRuleSet
    from memory_server.transports import mcp_stdio

    class Embedder:
        def embed(self, query):
            return [0.0]

    class SemanticVector:
        async def search(self, **kwargs):
            return [{
                "id": "vec-v4",
                "score": 0.9,
                "payload": {"subject": "V4", "predicate": "is", "object": "legacy"},
            }]

    class EmptyVector:
        async def search(self, **kwargs):
            return []

    class EmptyFTS:
        async def search_facts(self, **kwargs):
            return []

    embedding = EmbeddingRouter(
        vector_provider=SemanticVector(), embedder=Embedder(), rules=RoutingRuleSet(),
    )
    route_rules = RoutingRuleSet()
    route_rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
    hybrid = HybridRouter(
        vector_provider=EmptyVector(), embedder=Embedder(), rules=route_rules,
        graph=SimpleGraph(), fts_provider=EmptyFTS(),
    )
    graph = SimpleGraph()
    graph.add_node(id="alpha", type="fact", name="PostgreSQL stores user data")
    graph.add_node(id="beta", type="fact", name="Caddy serves static files")
    graph.add_edge(source_id="alpha", target_id="beta", relation="supports")
    graph_router = GraphRouter(graph=graph)

    async def graph_accessor():
        return graph_router

    service = GraphService(graph_accessor, policy=GraphPolicy(4))
    composition = _fake_composition(app=SimpleNamespace(graph=service))

    async def get_provider():
        return object()

    async def fake_load_retired(provider):
        return set()

    async def get_router():
        return embedding

    async def get_hybrid():
        return hybrid

    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    monkeypatch.setattr(mcp_stdio, "load_retired", fake_load_retired)
    monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
    monkeypatch.setattr(mcp_stdio, "_get_hybrid_router", get_hybrid)

    expected_semantic = {
        "semantic_results": [{
            "id": "vec-v4",
            "score": 0.9,
            "payload": {"subject": "V4", "predicate": "is", "object": "legacy"},
        }],
        "total": 1,
    }
    expected_route = {
        "stage": 1,
        "route": "rules",
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        "all_results": [],
        "ranked_results": [],
        "total": 0,
    }
    expected_graph = {
        "nodes": [
            {"id": "alpha", "name": "PostgreSQL stores user data", "type": "fact", "attributes": {}},
            {"id": "beta", "name": "Caddy serves static files", "type": "fact", "attributes": {}},
        ],
        "edges": [{
            "source_id": "alpha",
            "source_name": "PostgreSQL stores user data",
            "target_id": "beta",
            "target_name": "Caddy serves static files",
            "relation": "supports",
            "attributes": {},
        }],
        "paths": [],
    }

    legacy = (
        json.loads(await mcp_stdio.semantic_search_tool(query="v4 semantic", top_k=3)),
        json.loads(await mcp_stdio.route_tool(query="port", top_k=3)),
        json.loads(await mcp_stdio.graph_search_tool(relation_type="supports")),
    )
    assert legacy == (expected_semantic, expected_route, expected_graph)

    identity = DirectCallerIdentity("direct:desk-a")
    token = mcp_stdio._request_identity.set(identity)
    try:
        wide = (
            json.loads(await mcp_stdio.semantic_search_tool(
                query="v4 semantic", top_k=3, all_owners=True,
            )),
            json.loads(await mcp_stdio.route_tool(query="port", top_k=3, all_owners=True)),
            json.loads(await mcp_stdio.graph_search_tool(
                relation_type="supports", all_owners=True,
            )),
        )
    finally:
        mcp_stdio._request_identity.reset(token)
    assert wide == legacy
    for payload in legacy:
        text = json.dumps(payload)
        assert '"owner"' not in text and '"creator_kind"' not in text
        assert "direct:desk-a" not in text

    for name in ("semantic_search_tool", "route_tool", "graph_search_tool"):
        signature = inspect.signature(getattr(mcp_stdio, name))
        parameters = list(signature.parameters.values())
        assert parameters[-1].name == "all_owners"
        assert parameters[-1].default is False
        assert "owner" not in signature.parameters
        assert "caller_identity" not in signature.parameters


@pytest.mark.asyncio
async def test_v4_routers_reject_owner_scope_before_backends():
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.embedding_router import EmbeddingRouter
    from memory_server.router.graph_router import GraphRouter
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.router.rules import RoutingRule, RoutingRuleSet

    calls = []

    class Rules:
        def evaluate(self, query):
            calls.append("rules")
            raise AssertionError("rules evaluated")

    class Embedder:
        def embed(self, query):
            calls.append("embed")
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            calls.append("vector")
            raise AssertionError("vector called")

    class FTS:
        async def search_facts(self, **kwargs):
            calls.append("fts")
            raise AssertionError("fts called")

    def explode_native(*args, **kwargs):
        calls.append("native")
        raise AssertionError("native called")

    semantic_message = "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"
    embedding = EmbeddingRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
    )
    for call in (
        lambda: embedding.route("v4", owner_scope="direct:desk-a"),
        lambda: embedding.search("v4", owner_scope="direct:desk-a"),
        lambda: embedding.search_outcome(
            "v4", top_k=3, score_threshold=0.0, native=explode_native,
            owner_scope="direct:desk-a",
        ),
    ):
        with pytest.raises(RuntimeError) as caught:
            await call()
        assert str(caught.value) == semantic_message
    assert calls == []

    graph_router = GraphRouter(graph=SimpleGraph())

    def explode_graph(*args, **kwargs):
        calls.append("graph")
        raise AssertionError("graph called")

    graph_router.query_bounded = explode_graph
    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(),
        graph=SimpleGraph(), fts_provider=FTS(),
    )
    hybrid._graph_router = graph_router
    hybrid_message = "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("v4", top_k=3, owner_scope="direct:desk-a")
    assert str(caught.value) == hybrid_message
    with pytest.raises(RuntimeError) as caught:
        await hybrid._search_all("v4", 3, 0.0, owner_scope="direct:desk-a")
    assert str(caught.value) == hybrid_message
    assert calls == []

    class GoodEmbedder:
        def embed(self, query):
            return [0.0]

    class EmptyVector:
        async def search(self, **kwargs):
            return []

    class EmptyFTS:
        async def search_facts(self, **kwargs):
            return []

    rules = RoutingRuleSet()
    rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
    expected_rule = {
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
    }
    benign_embedding = EmbeddingRouter(
        vector_provider=EmptyVector(), embedder=GoodEmbedder(), rules=rules,
    )
    assert await benign_embedding.route("port") == expected_rule
    assert await benign_embedding.route("port", owner_scope=None) == expected_rule
    assert await benign_embedding.search("v4", owner_scope=None) == []

    benign_hybrid = HybridRouter(
        vector_provider=EmptyVector(), embedder=GoodEmbedder(), rules=rules,
        graph=SimpleGraph(), fts_provider=EmptyFTS(),
    )
    expected_route = {
        "stage": 1,
        "route": "rules",
        "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        "all_results": [],
        "ranked_results": [],
        "total": 0,
    }
    assert await benign_hybrid.route("port", top_k=3) == expected_route
    assert await benign_hybrid.route("port", top_k=3, owner_scope=None) == expected_route
    assert await benign_hybrid._search_all("v4", 3, 0.0, owner_scope=None) == ([], False)


@pytest.mark.asyncio
async def test_v4_tool_schemas_all_owners_and_native_proxy_unchanged():
    import hashlib

    from memory_server.native import gen_schema, schema_v1
    from memory_server.transports import mcp_stdio

    root = Path(__file__).resolve().parents[1]
    names = ("route", "semantic_search", "graph_search")
    owners = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
    forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
    expected_contract_prop = {
        "type": "boolean",
        "description": "Return rows from every owner partition (explicit all-owners read); default false",
        "default": False,
    }
    for name in names:
        data = json.loads((root / "contracts" / f"{name}.schema.json").read_text(encoding="utf-8"))
        props = data["input"]["properties"]
        assert props["all_owners"] == expected_contract_prop
        assert data["input"]["additionalProperties"] is False
        assert forbidden.isdisjoint(props)

    contracts = {}
    for path in sorted((root / "contracts").glob("*.schema.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        tool = (data.get("tool") or {}).get("name")
        if tool:
            contracts[tool] = set(data.get("input", {}).get("properties", {}))
    assert {name for name, props in contracts.items() if "all_owners" in props} == owners

    live = {tool.name: tool.inputSchema for tool in await mcp_stdio.mcp.list_tools()}
    assert {name for name, schema in live.items() if "all_owners" in schema.get("properties", {})} == owners
    live_prop = {"default": False, "title": "All Owners", "type": "boolean"}
    for name in names:
        assert live[name]["properties"]["all_owners"] == live_prop
    for name, schema in live.items():
        assert forbidden.isdisjoint(schema.get("properties", {})), name

    assert len(schema_v1.TOOL_NAMES) == 15
    assert schema_v1.schema_hash() == "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    artifact = root / "plugin-dist" / "memory_server_proxy"
    schema_bytes = (artifact / "schema_v1.json").read_bytes()
    prompt_bytes = (artifact / "system_prompt.txt").read_bytes()
    assert hashlib.sha256(schema_bytes).hexdigest() == "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d"
    assert hashlib.sha256(prompt_bytes).hexdigest() == "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539"
    assert schema_bytes.decode("utf-8") == gen_schema.render_schema_json()
    assert prompt_bytes.decode("utf-8") == gen_schema.render_system_prompt()
    native = {schema["name"]: schema for schema in schema_v1.tool_schemas()}
    for name in names:
        props = native[name]["parameters"]["properties"]
        assert "all_owners" not in props
        assert forbidden.isdisjoint(props)


@pytest.mark.asyncio
async def test_v4_deferred_surfaces_not_widened_and_explicit_errors_preserved(monkeypatch):
    import inspect

    from memory_server.application.gateway_retrieval import mask_context_package
    from memory_server.application.remote_beliefs import validate_read_command
    from memory_server.application.retrieval_candidates import resolve_graph, resolve_semantic
    from memory_server.gateway_contracts import dto as d
    from memory_server.models import Belief
    from memory_server.plugins.hermes.provider import HermesProvider
    from memory_server.transports import mcp_stdio
    from memory_server.transports.http.errors import HttpError

    def list_command(tags):
        payload = d.BeliefListQuery(
            cursor=None, proposition=None, source=None, creator=None, source_id=None, tags=tags,
        )
        return d.COMMAND_TYPES["beliefs.list"](
            operation="beliefs.list", profile_id="alpha", path_ids={}, payload=payload,
        )

    good = list_command([])
    assert validate_read_command(good) == good
    with pytest.raises(HttpError) as caught:
        validate_read_command(list_command(["prod"]))
    assert caught.value.code == "E_PERMISSION_DENIED"

    with pytest.raises(ValueError):
        mask_context_package({"facts": [], "decisions": [], "total": 0, "owner": "direct:desk-a"})
    assert mask_context_package({"facts": [], "decisions": [], "total": 0}) == {
        "facts": [], "decisions": [], "total": 0,
    }

    class Retrieval:
        async def get_context(self, command):
            return {"facts": [], "decisions": [], "total": 0}

    class Provider:
        async def search_beliefs(self, **kwargs):
            return []

    async def get_provider():
        return Provider()

    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise",
        lambda: _fake_composition(app=SimpleNamespace(retrieval=Retrieval())),
    )
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    context = json.loads(await mcp_stdio.get_context_tool(task="v4 shape"))
    beliefs = json.loads(await mcp_stdio.get_belief_tool(proposition="v4 shape"))
    assert set(context) == {"facts", "decisions", "total"}
    assert set(beliefs) == {"total", "beliefs", "query"}
    assert set(beliefs["query"]) == {
        "proposition", "lifecycle_state", "min_confidence", "tags",
        "source", "creator", "source_id", "limit",
    }

    for function in (resolve_semantic, resolve_graph):
        signature = inspect.signature(function)
        assert "owner_scope" in signature.parameters
        parameter = signature.parameters["owner_scope"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
        assert parameter.default is None
    assert await resolve_semantic(
        None, None, None, {}, limit=3, include_inactive=False, eligible=lambda state, conf: True,
    ) == []
    assert await resolve_graph(
        None, None, None, {}, limit=3, include_inactive=False, eligible=lambda state, conf: True,
    ) == []

    calls = []

    class NativeProvider:
        async def search_beliefs(self, **kwargs):
            calls.append(kwargs)
            return [Belief(proposition="v4 native", tags=["canonical-prod"], confidence=0.8)]

    provider = HermesProvider()
    provider._provider = NativeProvider()
    raw = json.loads(await provider._handle_get_belief(tags='["raw-prod"]'))
    assert calls[0]["tags"] == ["raw-prod"]
    assert "owner_scope" not in calls[0] and "all_owners" not in calls[0]
    assert raw["beliefs"][0]["tags"] == ["canonical-prod"]


def test_v4_head_0011_no_migration_delta():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration

    root = Path(__file__).resolve().parents[1]
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0011"})
    graph = ScriptDirectory.from_config(Config(str(root / "alembic.ini")))
    assert graph.get_heads() == ["0011"]
    assert sorted(path.name for path in (root / "alembic/versions").glob("*.py")) == [
        "0001_initial.py",
        "0002_add_fts5.py",
        "0003_add_beliefs.py",
        "0004_add_claim_relations.py",
        "0005_pr3_single_head.py",
        "0006_slice01a_read_indexes.py",
        "0007_s09_relation_read_indexes.py",
        "0008_owner_identity.py",
        "0009_owner_fact_dedup.py",
        "0010_owner_decision_dedup.py",
        "0011_canonical_tags.py",
    ]
    assert sorted(path.name for path in (root / "migrations/versions").glob("*.py")) == [
        "5d4e3c2b1a0f_add_outbox_entries_table.py",
        "6a7b8c9d0e1f_add_decision_unique_constraint.py",
        "70e6afc8d15d_initial_schema.py",
        "7a1b2c3d4e5f_canonical_decision_context.py",
        "b2f3a4c5d6e7_add_fact_dedup_key.py",
    ]
    for args in (
        ["git", "diff", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "diff", "--cached", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "ls-files", "--others", "--exclude-standard", "--", "alembic/versions", "migrations/versions"],
    ):
        assert subprocess.check_output(args, cwd=root, text=True).strip() == ""
```

## 6. Runner, gates, evidence, STOP

Only after DETAIL APPROVE, from `/home/shtorm/projects/cmms-owner-tags-candidate`, isolated scratch (no live roots/databases, no installs/push/deploy/commit): set `HOME`, `TMPDIR`, `XDG_CACHE_HOME`, pytest `--basetemp` under `/home/shtorm/.hermes/cache/scratch/v4-run`; use the isolated interpreter that resolves `mcp 1.30.0` (`/home/shtorm/memory-server/.venv/bin/python` per V3 evidence; active shell mcp 2.x cannot import `mcp.server.fastmcp`). Representative runner env:

```bash
CAND=/home/shtorm/projects/cmms-owner-tags-candidate
SCR=/home/shtorm/.hermes/cache/scratch/v4-run
env -i HOME=$SCR/home TMPDIR=$SCR/tmp XDG_CACHE_HOME=$SCR/xdg PATH=/usr/bin:/bin \
  PYTHONPATH=$CAND/src:$CAND PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
  /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider \
  --basetemp=$SCR/basetemp-A tests/test_v4_entrypoint_eligibility.py
```

Gate commands (record argv/cwd/exit/HEAD/tree/log hashes):
```bash
python3 -m pytest -q tests/test_v4_entrypoint_eligibility.py
python3 -m pytest -q tests/test_router.py tests/test_router_integration.py tests/test_hybrid_router.py tests/test_graph_router.py tests/test_graph_search.py tests/test_graph_provider.py tests/test_retrieval_filter.py tests/test_application_retrieval.py
python3 -m pytest -q tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/test_native_schema_contract.py tests/test_v1_owner_identity.py tests/test_v2c_owner_retrieval.py tests/test_v3_canonical_tags.py
python3 -m pytest -q tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py
python3 -m pytest -q tests/test_get_context.py tests/gateway/test_context_equivalence.py tests/gateway/test_http_retrieval.py tests/gateway/test_http_beliefs.py
python3 -m pytest -q tests/test_cmms_series_review_gates.py
```
Expected evidence classes: new 6 nodes + router/graph/retrieval + contract/identity + migration/head + gateway suites green on same revision; `test_cmms_series_review_gates.py` only to confirm existing BASE f1 pair remains; `tests/test_runtime_baseline.py` C00 no-client-id fixture errors and `tests/test_application_retrieval.py` C07 env-gated skip are recorded as pre-existing/BASE or `EVIDENCE_GAP`, not PASS; `tests/test_v1_owner_identity.py` clean capsule absent = `EVIDENCE_GAP`, not PASS; `tests/test_mcp_contract_parity.py` oracle-node skips without `CMMS_C00_ORACLE` recorded. Run `ruff check` on changed Python, `git diff --check`, `gitleaks dir --no-banner --redact .` if binary present (absence = evidence gap; triage findings). Record changed-path list (must equal 11 allowlist), net LOC (≤700 including contract JSON deltas), active hours (≤6). Then independent cross-provider code review on frozen diff/HEAD; no push/merge/deploy/live CMMS.

**STOP** for: owner refusal of public `all_owners` on the three tools; any need for projection payload/schema/rebuild/reindex or cursor-exhaustion work (V4B); any edit needed to gateway HTTP/`remote_beliefs`/`gateway_retrieval`, `retrieval_candidates`, providers, `projection_rebuild.py`, native schema/plugin/proxy/`plugin-dist`, `application/belief_service.py`, `storage/models/*`, `get_context`/`get_belief` response types, `tests/fixtures/runtime_contracts.json`, historical V1/V2/V3 code, or any migration/head != `0011`; any identified default path returning unscoped/shortlisted rows or silent post-filter; admission regression; tests outside allowlist requiring edits beyond the four named narrow pin updates; clean V1 capsule absent (`EVIDENCE_GAP`, not PASS); cap/path/time breach; route provider mismatch; or any scope ambiguity (including promoting a V4A PASS to parent V4 completion). Amend/re-review rather than widening silently.
