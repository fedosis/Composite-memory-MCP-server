# CMMS-OWNER-TAGS-V4B2 — S2 DETAIL (V4B2a: graph ownership, identified route/graph_search, get_context secondary lanes)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `b26e952ca5dace5c8999aa3b153a18d415f669d9`, root tree `40fb00593ae59965add9c02900143790fcbfd735` (V4B1 product `580162cdf63186c5ec46cf3c40fdde979ff4dfe3`; V5 product `c0974cf7b2792318345ba35a015c456340f160f3`; V4A product `781b2077fac57f40c17dd71c43acc00e542a4e39`; V3A `51d67a22`; V2C `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`). Frozen V4B2 inputs verified SHA-256 at HEAD: `SPEC.md` `981a12008e189316207adcb2a54da72c906c00161334db9001c4b43cc5f72134`; `PLAN.md` `b1adb91da33b0930f1911cca8743986adbe7f24bc5399b21b18a98ecb90976d7`; `ORCHESTRATION_PLAN.md` `d7464fc26dfbf4f4e876cb981ece25bdacaf84d68a7e3e040a413fc05191635f`. PLAN independently APPROVED by `opencode-go / glm-5.3`. This file is **DETAIL only, not IMPL authorization**: no product/test/contract/migration edits and no commits in this stage. Only `.dev/cards/CMMS-OWNER-TAGS-V4B2/DETAIL.md` is authored here; `.dev/cards/CMMS-OWNER-TAGS-V4B2/` is the only untracked path in the subject.

**Route after DETAIL APPROVE.** IMPL: `opencode-go / deepseek-v4.1-flash` on this frozen DETAIL + approved PLAN. Independent DETAIL/code reviewer: `opencode-go / glm-5.3` (verify observed provider/model; never substitute silently). **Caps (PLAN): 19 editable paths max, <=2400 net product+test LOC (amended after IMPL measurement), <=9 active-work hours** (reviews/waits excluded). **Migration: none; head stays `0012`** (`src/memory_server/profile_migration.py:374`; alembic/migrations catalogs unchanged). No dependency addition/install, no live CMMS, no push/merge/deploy/production migration. V4B2a PASS is **not** parent V4 completion (V4B2b + facts/decisions tags remain).

## 1. Environment and reviewer-verified probes (isolated scratch)

Runner used for every probe/baseline: cwd `/home/shtorm/projects/cmms-owner-tags-candidate`; `env -i HOME=<scratch>/home TMPDIR=<scratch>/tmp XDG_CACHE_HOME=<scratch>/cache PATH=/usr/bin:/bin PYTHONPATH=$PWD/src:$PWD PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/basetemp`.

- **Interpreter.** Python `3.14.7`; imports `memory_server.transports.mcp_stdio`, `memory_server.providers.graph_provider`, `storage.outbox_worker`, `memory_server.projection_rebuild` successfully. Base `SimpleGraph.supports_owner_filter` / `GraphRouter.supports_owner_filter` are absent (`hasattr == False`), confirming the patch adds both probes.
- **Graph round-trip probe (PASS on existing shape; no snapshot schema change).** A synthetic snapshot with `attributes={"owners":["direct:desk-a"]}` on node `a`, `{"owners":["all"]}` on node `b`, and `{"owners":["direct:desk-a","all"]}` on edge `a->b` saved/loaded exactly; `set(raw) == {"nodes","edges"}`; `SimpleGraph.validate_snapshot` returned `valid=True, node_count=2, edge_count=1`; `SimpleGraph._relation_raw(g, raw, "a", "b")` returned the same raw dict (strict shape `{nodes,edges}` unchanged). Probe records the exact pre-change digest values but they are not pinned by product tests.
- **Owner mapping probe (PASS, `storage.outbox.projection_owner_value`).** `(None,"legacy_label")->"all"`; `("direct:desk-a","known_identity")->"direct:desk-a"`; `(None,"unclassified")->"~unclassified"`; `(None,"known_identity")->"~unclassified"`; `("","known_identity")->"~unclassified"`; any `~` token maps to `"~unclassified"`. No mapping is reimplemented; graph builder/worker reuse `projection_owner_value`.
- **Frozen asset hashes at HEAD.** `contracts/route.schema.json` `7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508`; `contracts/semantic_search.schema.json` `c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc`; `contracts/graph_search.schema.json` `afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86`; `tests/fixtures/runtime_contracts.json` `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`; `plugin-dist/memory_server_proxy/schema_v1.json` `dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d`; `system_prompt.txt` `af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539`; `src/memory_server/api/get_context.py` `41e2ec5ed12897acd4bbe18ef0991a10bdb7e352a0ac424555c12f1be2222897`; `src/memory_server/application/retrieval_candidates.py` `41441a30b3554a86bb0fd65130cdf8411d1437f1e3e214193a9aaa82c3101921`; `providers/lancedb_provider.py` `7c0f7bed199cc9271904a6850e1c2e00c225b40cc001920c9ac1fa9938c4502c`; `providers/qdrant_provider.py` `9e067899324868d24874492200e0b0b71280273ad1c5d1bf63a67faa42621f53`. `profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})` at `src/memory_server/profile_migration.py:374`; alembic head/versions end `0012_pending_conflicts.py`; `migrations/versions` has 5 files; no `0013`.

- **Baseline tests at HEAD (recorded, not claimed as new PASS).**
  - `tests/test_v4_entrypoint_eligibility.py tests/test_v4b_projection_ownership.py tests/test_graph_provider.py`: **83 passed** (2.66s).
  - `tests/gateway/test_relation_versions.py::test_relation_b_counts_and_frozen_boundaries tests/test_outbox.py tests/test_application_retrieval.py tests/test_get_context.py`: **79 passed, 1 skipped** (38.01s).
  - Known inherited items remain separately recorded: `CMMS_C00_ORACLE` absent skips oracle comparisons (`EVIDENCE_GAP`); V1 clean-capsule env-gated nodes; `tests/test_cmms_series_review_gates.py` BASE f1 pair; gitleaks canary absence/pre-existing findings if binary absent/found (`EVIDENCE_GAP`, not PASS).
- **Parity seed probe (read-only).** `tests/test_mcp_contract_parity.py:_seed_graph` builds a legacy 2-node graph without `owners` (`SimpleGraph(snapshot_path=...)` + `add_node` x2; no edge). It therefore remains capability-False after V4B2; identified `happy.4.graph_search` / `happy.11.graph_search` still fail with the exact graph `E_PROJECTION_UNAVAILABLE` envelope (GraphService capability gate), so runtime_contracts/parity expected outputs and transcript hashes are byte-unchanged.

## 2. Verified base state at HEAD b26e952 (every cite re-checked)

- **`src/memory_server/providers/graph_provider.py` (hash `4fb92cf9...f5768`).** `GraphNode`/`GraphEdge` `:125-141`; budget classes/`_charge` `:68-124`; `SimpleGraph.__init__` `:582`; `add_node` `:631`; `get_node` `:661`; `delete_node` `:672`; `get_all_nodes` `:694-726`; `add_edge` `:889-931`; frozen `get_edge` `:933`; frozen `delete_edge` `:956`; `_relation_raw` `:1096-1116`; `_apply_claim_relation` `:1119-1148`; `_verify_relation_tuple` `:1210-1219`; `get_neighbors` `:1221`; `_get_neighbors_bounded` `:1265`; `_get_neighbors_partial` `:1309`; `find_path` `:1356`; `_find_path_bounded` `:1414`; `search_by_type` `:1466`; `search_by_relation` `:1477`; `to_dict` `:1496`; `from_dict` `:1525`; frozen `load_snapshot` `:1548`; `save_snapshot` `:1603`; frozen `_persist_snapshot` `:1692`; frozen `_managed_persist` `:1656`; frozen `_snapshot_publication` `:1653`; `validate_snapshot` `:1799`; frozen `_read_state_file` `:1860`; `_build_state_from` `:1880`; `_replay_op` `:1959-2001`; frozen `_write_snapshot` `:2003`; strict relation publishing `:2056-2130`. Snapshot top-level shape is exactly `{"nodes","edges"}`; strict `_relation_raw` requires equality.

- **`src/memory_server/router/graph_router.py` (hash `e9804222...804f`).** `_extract_entities` `:54`; `query` `:84`; `query_bounded` `:147-219`; `_extract_entities_bounded` `:221`; `sync_fact` `:249`; `sync_facts_batch` `:291-362` (validation `:316-324`, node phase `:334-338`, edge dedup `:340-355`, single `save_snapshot` `:362`); `sync_decision` `:364`; `sync_skill` `:400`; `_to_node_id` `:432`.
- **`src/memory_server/application/graph_service.py` (hash `4158b99e...c67a`).** `retrieval_graph_budget` `:22`; `_iterator_invalidated` `:26-44`; `search` `:70-154` (four modes relation/entity/path/query); `query_bounded` `:156-245` (exception handling `:232-242`); no owner capability/param today.
- **`src/memory_server/router/hybrid_router.py` (hash `083d99d2...2153a`).** `OWNER_SCOPED_PROJECTION_ERROR` `:43-45`; `route` `:240`; unconditional reject `:267-268`; `_search_all` `:407`; unconditional reject `:425-426`; FTS scoped-less call + swallow `:434-453`; vector call `:458-463` + swallow `:497-498`; graph call `:503-510` + StrictSourceFailed `:547-549`; `route_tool` in mcp_stdio `:929-974` already computes and forwards.

- **`src/memory_server/transports/mcp_stdio.py` (hash `37f248ca...19e90`).** `PROJECTION_MIGRATION_HINT` `:359`; `OWNER_SCOPED_GRAPH_PROJECTION_ERROR` `:361-363`; `_projection_error` `:366-376`; `_stable_projection_errors` `:379-392`; `_runtime_admitted` `:401-414`; `semantic_search_tool` `:786-818`; `graph_search_tool` `:825-866` (guard `:852-853`, `application.graph.search(command)` `:865`); `route_tool` `:929`.
- **`src/memory_server/application/retrieval_service.py` (hash `0da478ce...9e5e`).** `_MISSING_PROJECTION_MESSAGES` `:25-36` (owner-scoped messages deliberately absent); `_context_outcome` `:39-53`; `get_context` `:101-118` (currently `context_sources=self.context_sources` at `:115`); `context_sources` `:120-138` (semantic `:124-126`, graph `:128-137`); `gateway_semantic` `:164-185`; `route` `:187-200`.
- **`src/memory_server/projection_rebuild.py` (hash `eff10acf...5a70f`).** `map_projection_record` `:211-236` already maps vector payload owner; `build_shared_projection_graph` `:247-295` (no owner attributes); `graph_id_digests` `:298-307`; `expected_projection` `:373-424`; `_observe_graph_artifact` `:600-...`; `iter_canonical_projection_records` `:777`; `_OWNED_TABLES` `:1066`; `_owned_read_records` `:1188-1216` reads `SELECT *`; `_owned_stage` `:1393-1431` calls builder for graph at `:1429`; `_owned_verify` `:1375`; `rebuild_projections` graph build `:971-974`.

- **`storage/outbox_worker.py` (hash `dc57ce00...54f79`).** `_canonical_owner` `:63-78` maps only fact/belief; `_entry_owner` `:81-90` allows only fact/belief; `_fact_owners` `:93-109`; `_blocking` `:356-361`; `_process_fact_chunk` `:606-668` graph call `:664`; `_process_entry` `:714-750` decision dispatch `:746-747` lacks session; `_process_index_fact` `:983-1036` graph call `:1031`; `_process_index_decision` `:1038-1055` (no session/owner); `_process_index_skill` `:1057-1074` (frozen AST; must not edit); `_process_index_belief` `:1075` unchanged.
- **No provider/candidate edits needed.** `src/memory_server/providers/sqlite_provider.py:1150-1181` `search_facts` already has keyword-only `owner_scope` and forwards it to `fact_repo.search`; `retrieval_candidates.resolve_semantic/resolve_graph` already have keyword-only `owner_scope` and forward to `_resolve_rows` (`application/retrieval_candidates.py:38-161`); `api/get_context.py:119-205` already passes `owner_scope=scope` into `_lexical`, `_canonical_facts`, decisions and only omits it from `context_sources` closure. Therefore paths 9 (`retrieval_candidates.py`) and 10 (`scripts/reindex_graph.py`) are **not edited** in this DETAIL (conditional paths unused; see §14).
- **Test pins at HEAD.** `tests/test_v4_entrypoint_eligibility.py` (`2d466d43...eeefc`): six nodes; identified fail-closed `:31-111` (semantic/route/graph expectation `:90-111`, graph app=None at `:95`); all-owners/no-identity unchanged `:115-253`; routers reject `:255-366`; schemas/native `:368-425`; deferred surfaces `:427-510`; head 0012 `:512-...`. `tests/test_v4b_projection_ownership.py` (`f4a712fd...3352`): deferred graph/route `:580-657` (hybrid route `:630-635` still fails on incapable fake; app=None graph_search `:644-657`). `tests/gateway/test_relation_versions.py` (`29772fad...4d`): frozen boundary test `:3060`; outbox tuple `:3081-3087` includes `_process_index_decision`; graph_provider tuple `:3088-3097` has eight names (`get_edge`,`delete_edge`,`_persist_snapshot`,`_write_snapshot`,`_managed_persist`,`_snapshot_publication`,`_read_state_file`,`load_snapshot`); assertion loops `:3099-3110`. `tests/test_outbox.py` fakes `_FakeRouterFalse` `:464-473` and `FailingGraphRouter` `:1909-1917` lack `supports_owner_filter` => treated uncapable; existing call-shape assertions stay valid. `tests/test_application_retrieval.py` has no `context_sources` signature pin (grep empty); expected byte-unchanged.

## 3. Editable paths — exact 13 used (allowlist cap 19; 6 conditional excluded)

Product/script used (8): `src/memory_server/providers/graph_provider.py`; `src/memory_server/router/graph_router.py`; `src/memory_server/application/graph_service.py`; `src/memory_server/router/hybrid_router.py`; `src/memory_server/transports/mcp_stdio.py`; `src/memory_server/application/retrieval_service.py`; `src/memory_server/projection_rebuild.py`; `storage/outbox_worker.py`.

Tests used (5): `tests/gateway/test_rebuild_recovery.py` (narrow: only the `test_s20a_frozen_boundaries` successor digest for the `src/memory_server/projection_rebuild.py` 178-408 span, updated from the V4B1 successor to the post-V4B2a digest per §10);  `tests/test_v4b2_graph_ownership.py` (**new**); `tests/test_v4_entrypoint_eligibility.py` (narrow identified graph assertion only; route/semantic/schema/all-owners assertions stay); `tests/test_v4b_projection_ownership.py` (only deferred graph_search app=None assertion in `test_v4b_deferred_surfaces_and_head_0012_unchanged`); `tests/gateway/test_relation_versions.py` (only remove `_process_index_decision` from outbox frozen tuple).

Conditional paths **not edited / expected byte-unchanged**: `src/memory_server/application/retrieval_candidates.py`, `scripts/reindex_graph.py`, `tests/test_reindex_graph.py`, `tests/test_graph_provider.py`, `tests/test_outbox.py`, `tests/test_application_retrieval.py`. Excluded because probes/source inspection show no propagation gap, and reindex script has no contract requirement to backfill owned graph; keeping it untouched keeps legacy reindex tests exact and avoids adding 2 paths/behavior surface. All other files, contracts, fixtures, native/plugin, storage models, migrations, `api/get_context.py`, gateway/remote/native files, and sibling cards are read-only. If any excluded test fails due to the 12-path diff, STOP/amend rather than silently edit.

## 4. Product delta 1 — `src/memory_server/providers/graph_provider.py`

Add module-level constants and pure helpers immediately after `_charge_pair` (before `GraphNode`), without changing any frozen function body:

```python
OWNER_ATTRIBUTE = "owners"
ALL_OWNERS_TOKEN = "all"
UNCLASSIFIED_OWNER = "~unclassified"
OWNER_FILTER_RAW_SCAN_LIMIT = 100_000


def _owner_list_valid(value: Any) -> bool:
    return (
        type(value) is list
        and bool(value)
        and all(type(token) is str and bool(token) for token in value)
    )


def _owner_list(attributes: Any) -> list[str] | None:
    if not isinstance(attributes, dict) or not _owner_list_valid(attributes.get(OWNER_ATTRIBUTE)):
        return None
    return list(attributes[OWNER_ATTRIBUTE])


def owner_visible(attributes: Any, owner_scope: str | None) -> bool:
    """True iff owner_scope is None or attributes['owners'] holds all/scope."""
    if owner_scope is None:
        return True
    owners = _owner_list(attributes)
    if owners is None:
        return False
    return ALL_OWNERS_TOKEN in owners or owner_scope in owners


def owner_merge(attributes: dict[str, Any], token: str) -> list[str]:
    """Return sorted-unique owners union; malformed/missing current owners -> []."""
    owners = set(_owner_list(attributes) or ())
    if type(token) is str and token:
        owners.add(token)
    return sorted(owners)


def public_attributes(attributes: Any) -> dict[str, Any]:
    """Shallow-copy caller-visible attributes with internal owners removed."""
    if not isinstance(attributes, dict):
        return {} if attributes is None else attributes
    return {key: value for key, value in attributes.items() if key != OWNER_ATTRIBUTE}


def graph_has_owner_metadata(graph: "SimpleGraph") -> bool:
    """True iff any node or edge already carries a well-formed owners list."""
    if any(_owner_list(node.attributes) is not None for node in graph._nodes.values()):
        return True
    return any(
        _owner_list(edge.attributes) is not None
        for targets in graph._edges.values()
        for group in targets.values()
        for edge in group
    )
```

Add deterministic traversal helpers (private module functions used by scoped branches; unscoped branches stay byte-identical):

```python
def _node_visible(graph: "SimpleGraph", node_id: str, owner_scope: str | None) -> bool:
    if owner_scope is None:
        return True
    node = graph._nodes.get(node_id)
    return node is not None and owner_visible(node.attributes, owner_scope)


def _edge_visible(graph: "SimpleGraph", edge: "GraphEdge", owner_scope: str | None) -> bool:
    if owner_scope is None:
        return True
    if not isinstance(edge, GraphEdge) or not owner_visible(edge.attributes, owner_scope):
        return False
    return _node_visible(graph, edge.source_id, owner_scope) and _node_visible(
        graph, edge.target_id, owner_scope
    )


def _charge_raw(dimension: str, raw: int) -> None:
    if raw > OWNER_FILTER_RAW_SCAN_LIMIT:
        raise GraphBudgetExceeded(dimension, OWNER_FILTER_RAW_SCAN_LIMIT, raw)
```

### 4.1 Capability probe and owner-mutating helpers on `SimpleGraph`

Insert immediately before `get_node` (or after `add_node`; no frozen name touched):

```python
    def supports_owner_filter(self) -> bool:
        """True iff graph is empty or every node and edge has valid owners."""
        if not self._nodes and not any(self._edges.values()):
            return True
        if any(_owner_list(node.attributes) is None for node in self._nodes.values()):
            return False
        return all(
            _owner_list(edge.attributes) is not None
            for targets in self._edges.values()
            for group in targets.values()
            for edge in group
        )

    def merge_node_owners(self, node_id: str, owner: str) -> None:
        node = self._nodes.get(node_id)
        if node is None:
            raise KeyError(f"Node '{node_id}' not found")
        node.attributes[OWNER_ATTRIBUTE] = owner_merge(node.attributes, owner)
        if self._snapshot_path is not None:
            self._journal.append(("merge_node_owners", node_id, owner))
        self._persist_if_needed()

    def merge_edge_owners(self, source_id: str, target_id: str, relation: str, owner: str) -> None:
        matched = [
            edge
            for edge in self._edges.get(source_id, {}).get(target_id, ())
            if edge.relation == relation
        ]
        if not matched:
            raise KeyError(f"Edge {source_id}->{target_id} ({relation}) not found")
        for edge in matched:
            edge.attributes[OWNER_ATTRIBUTE] = owner_merge(edge.attributes, owner)
        if self._snapshot_path is not None:
            self._journal.append(
                ("merge_edge_owners", source_id, target_id, relation, owner)
            )
        self._persist_if_needed()
```

`_replay_op` gains two branches (do not alter existing op semantics):

```python
        elif kind == "merge_node_owners":
            _, node_id, owner = op
            node = graph._nodes.get(node_id)
            if node is None:
                logger.warning("Dropping pending node owner merge: %s removed concurrently", node_id)
            else:
                node.attributes[OWNER_ATTRIBUTE] = owner_merge(node.attributes, owner)
        elif kind == "merge_edge_owners":
            _, source_id, target_id, relation, owner = op
            matched = [
                edge
                for edge in graph._edges.get(source_id, {}).get(target_id, ())
                if edge.relation == relation
            ]
            if not matched:
                logger.warning(
                    "Dropping pending edge owner merge %s->%s (%s): edge removed concurrently",
                    source_id,
                    target_id,
                    relation,
                )
            for edge in matched:
                edge.attributes[OWNER_ATTRIBUTE] = owner_merge(edge.attributes, owner)
```

**`add_edge` (`:889-931`)**: let `owned = attributes or {}`; if `graph_has_owner_metadata(self)` and not `_owner_list_valid(owned.get(OWNER_ATTRIBUTE))`, use `{**owned, OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]}`; else preserve `attributes or {}` exactly. Construct edge with that dict; unchanged journal op `("add_edge", ..., edge.attributes)`. Legacy/empty graphs (no metadata) keep exact old `{}` attributes. Do not change `get_edge`/`delete_edge` bodies (frozen AST).

**`_apply_claim_relation` (`:1119-1148`)**: before mutations compute `stamp = graph_has_owner_metadata(graph)`. Only when `live`: missing node attributes `{OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]} if stamp else {}`; live edge attributes `{"canonical": True, OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]}` if stamp else `{"canonical": True}`. Existing retained edges untouched; ops/signatures unchanged. **`_verify_relation_tuple` (`:1210-1219`)**: accept live edge attributes exactly `{"canonical": True}` (legacy) or `{"canonical": True, "owners": ["~unclassified"]}` (owned claim write); all other maps still raise `RELATION_READBACK_FAILED`; keep len/node-type checks unchanged.

### 4.2 Scoped traversal (all `owner_scope` keyword-only default `None`)

Signatures: `get_all_nodes(self, *, scan_limit=None, partial=False, owner_scope=None)`; `get_neighbors(self, node_id, relation=None, *, edge_limit=None, partial=False, owner_scope=None)`; `_get_neighbors_bounded(self, node_id, relation, edge_limit, *, partial=False, owner_scope=None)`; `_get_neighbors_partial(self, node_id, relation, edge_limit, *, owner_scope=None)`; `find_path(self, source_id, target_id, max_depth=4, *, node_limit=None, owner_scope=None)`; `_find_path_bounded(self, source_id, target_id, max_depth, node_limit, *, owner_scope=None)`; `search_by_relation(self, relation, *, owner_scope=None)`.

When `owner_scope is None`, execute the **exact existing bodies** (no added charges/copies; unscoped `get_all_nodes`/`find_path`/`get_neighbors` keep existing `_charge` order). Scoped behavior locked:

- **`get_all_nodes`**: iterate `self._nodes.values()`; count every raw item (`raw += 1; _charge_raw("nodes", raw)`); skip invisible nodes before any `_charge`/limit check; apply `scan_limit`/partial fill only to visible nodes. Partial: charge each accepted visible node (`_charge("nodes")`), stop after `max(0, limit)` visible nodes (limit from `scan_limit` or `_remaining("nodes")`; `None` raises existing `ValueError`). Non-partial with budget/scan_limit: same raise-on-visible-overflow (`GraphBudgetExceeded("nodes", budget.max_nodes or scan_limit, used+1)`); no budget/limit returns visible copy. Hidden nodes never count toward `len(self._nodes) > scan_limit` or charges.
- **`get_neighbors`**: root missing/hidden -> `[]`; scoped dispatches to scoped bounded when bounded requested. Unbounded: outgoing/incoming edges only if `_edge_visible(self, edge, owner_scope)` and neighbor visible; hidden skip before append; raw counter `_charge_raw("edges", raw)`.
- **`_get_neighbors_bounded`**: root hidden -> `[]`. Scoped `inspect(edge, neighbor_id)` first checks neighbor exists, edge/root/neighbor visibility; hidden/non-`GraphEdge` returns before `inspected += 1`, edge_limit check, and `_charge("edges")`; raw counter increments per inspected edge + `_charge_raw`. Visible edges preserve existing charge-limit raise (`GraphBudgetExceeded("edges", ...)`) and relation filtering order.
- **`_get_neighbors_partial`**: root hidden -> `[]`. Build visible-only candidate sequences before charging: skip hidden target/source nodes, hidden edges, missing endpoints before `charged`; raw counter `_charge_raw("edges", raw)`. Preserve partial contract for visible items (charge visible bucket + each visible edge up to edge_limit/`_remaining("edges")==0`, stop returning collected); never charge hidden bucket/edge; keep local `charged` name in unscoped branch (GraphService `_iterator_invalidated` co_consts check).
- **`find_path` / `_find_path_bounded`**: hidden source/target -> `[]`; BFS over visible nodes/edges only (`_edge_visible` requires edge + both endpoints); skip hidden candidate/edge before `charge_node`/`_charge("edges")`/depth raise; raw counter `_charge_raw("edges", raw)`; returned paths only visible nodes.
- **`search_by_relation`**: unscoped exact loop; scoped returns edges matching `_edge_visible(self, edge, owner_scope)` in same nested order; raw counter `_charge_raw("edges", raw)`; returns raw GraphEdge objects (callers strip copies).

No changes to `to_dict`, `from_dict`, `_build_state_from`, `validate_snapshot`, `_relation_raw`, `save_snapshot`, or frozen AST names `get_edge`,`delete_edge`,`_persist_snapshot`,`_write_snapshot`,`_managed_persist`,`_snapshot_publication`,`_read_state_file`,`load_snapshot`.

## 5. Product delta 2 — `src/memory_server/router/graph_router.py`

Add:
```python
    def supports_owner_filter(self) -> bool:
        probe = getattr(self._graph, "supports_owner_filter", None)
        if not callable(probe):
            return False
        try:
            return probe() is True
        except Exception:
            return False
```
- `_extract_entities(self, text, *, owner_scope=None)` and `_extract_entities_bounded(self, text, *, partial=False, owner_scope=None)`: call `get_all_nodes()` exactly when `owner_scope is None`, else pass `owner_scope=owner_scope` (and existing scan_limit/partial); entity dict `attributes` always `public_attributes(node.attributes)` (copy; legacy attrs unchanged equality).
- `query(self, text, *, owner_scope=None)`: pass scope to `_extract_entities`, `get_neighbors`, `find_path` only when non-None (preserve old calls when None); relation/path output shapes unchanged; entities carry stripped attrs.
- `query_bounded(self, text, *, max_nodes, max_edges, max_pairs, max_depth, partial=False, owner_scope=None)`: pass scope through `_extract_entities_bounded`, `get_neighbors`, `find_path` conditionally; same budget validation/charges/order/return shape.
- `sync_fact(self, subject, predicate, object, *, owner=None)`: token = `owner` if provided else (`UNCLASSIFIED_OWNER` if `self.supports_owner_filter()` else None). When token non-None: new nodes get `attributes={OWNER_ATTRIBUTE:[token]}`; existing endpoint nodes get `graph.merge_node_owners(id, token)`; new edge attrs `{OWNER_ATTRIBUTE:[token]}`; existing edge from `get_edge(..., relation=predicate)` gets `graph.merge_edge_owners(subj_id,obj_id,predicate,token)`. Token None -> exact old add calls/no merge. Caller-supplied `owner` always stamps even on legacy graph.
- `sync_facts_batch(self, triples)`: validate as today; `capable = self.supports_owner_filter()` after validation. Per-triple token: if capable and `type(triple.get("owner")) is str and triple["owner"]` -> it; elif capable -> `UNCLASSIFIED_OWNER`; else None (capability false ignores owner keys; legacy exact). Accumulate insertion-ordered `node_owners: dict[str,set[str]]` (both endpoints) and `edge_owners: dict[tuple[str,str,str],set[str]]`; inside existing `with self._graph.suspend_persistence():` create missing nodes (attrs sorted owners if tokens else none), merge tokens onto existing nodes; create missing unique edge keys (attrs sorted owners if tokens else none), merge tokens onto existing matching edges. Keep single `save_snapshot()` inside with-block; rollback restores memory+journal; invalid-triple atomicity/dedup/write-once preserved. Legacy/uncapable graph with `"owner"` keys still creates exact old attributes.
- `sync_decision(self, choice, reason, entities, *, owner=None)`: token as sync_fact. Create/merge decision node (`attributes={"reason": reason}` + token); for each existing entity node merge token (decision endpoint merge); `decides` edges create with token or merge existing; missing entities create no node (current behavior). Legacy token None exact old.
- `sync_skill(self, purpose, steps, *, owner=None)`: token explicit else `UNCLASSIFIED_OWNER` if `supports_owner_filter()` true (empty/owned) else None; create skill node attrs `{"steps": steps}` + token if token, or merge existing skill node; no edges. This lets unchanged `_process_index_skill` / `sync_skill()` stamp `~unclassified` on capable graphs while legacy non-owned graphs keep exact old attributes.
`HybridRouter.sync_fact/sync_decision` wrappers (`hybrid_router.py:556-579`) stay unchanged.

## 6. Product delta 3 — `src/memory_server/application/graph_service.py`

Add near top:
```python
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
```
`search(self, command: GraphSearchCommand, *, owner_scope: str | None = None) -> dict`: after router resolved (same missing-router behavior), `if owner_scope is not None and not _owner_capable(router): raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)`. Mode changes: relation_type calls `graph.search_by_relation(normalized, owner_scope=owner_scope)` conditionally and outputs node/edge attrs via `public_attributes(...)`; entity_id treats hidden root as absent (`owner_scope is None or owner_visible(node.attributes, owner_scope)`), neighbors conditionally scoped, output attrs via `public_attributes`; path calls `graph.find_path(..., owner_scope=owner_scope)` conditionally; query calls `router.query(command.query, owner_scope=owner_scope)` conditionally and defensively strips entity attrs. Always return `{"nodes","edges","paths"}` with no `owners` (copies); `owner_scope=None` legacy content/order unchanged.

`query_bounded(..., owner_scope=None)` add keyword-only after `relation_limit`. After router resolved (before defining `run`), if `owner_scope is not None and not _owner_capable(router): raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)` (outside `run`, never converted). Inside `run`, pass `owner_scope=owner_scope` to `router.query_bounded(...)` only when not None; in `except Exception as exc`: after `E_RUNTIME_` re-raise also `if isinstance(exc, RuntimeError) and str(exc).startswith("E_PROJECTION_UNAVAILABLE"): raise`; existing partial GraphBudgetExceeded/iterator invalidation and failed `GraphOutcome` behavior preserved. Relations output fields unchanged; capability errors propagate.

## 7. Product delta 4 — `src/memory_server/router/hybrid_router.py`

Imports: add `inspect`; `from memory_server.router.embedding_router import _owner_scope_filter` (no cycle). Keep `OWNER_SCOPED_PROJECTION_ERROR` exactly. Add helpers:

```python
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
```
- `route`: remove `:267-268` reject; add `if owner_scope is not None: await self._require_owner_capable(owner_scope)` before validation/rules. Keep validation/empty/rules/error handling; rule-match still runs scoped lanes and returns stage 1.
- `_search_all`: remove `:425-426` reject; add same preflight at start (direct callers; route may probe twice—probes pure/read-only). Scoped lane changes (unscoped exact): FTS call adds `owner_scope=owner_scope`; semantic vector kwargs add `"filter_": _owner_scope_filter(owner_scope)`; graph call adds `owner_scope=owner_scope`. In each lane's `except Exception as exc`: when scoped, FTS/vector raise `RuntimeError(OWNER_SCOPED_PROJECTION_ERROR) from exc`; graph re-raises if `isinstance(exc, RuntimeError) and str(exc).startswith("E_PROJECTION_UNAVAILABLE")`, else raises `RuntimeError(OWNER_SCOPED_PROJECTION_ERROR) from exc`; never log-swallow/return empty. Unscoped FTS/vector swallow and graph `StrictSourceFailed("E_GRAPH_BACKEND")` remain unchanged. `route_tool`, `HybridRouter.sync_*`, schemas unchanged.

## 8. Product delta 5 — `src/memory_server/transports/mcp_stdio.py`

Only `graph_search_tool` (`:825-866`): delete early `if owner_scope is not None: raise RuntimeError(OWNER_SCOPED_GRAPH_PROJECTION_ERROR)` (`:852-853`); keep owner_scope computation, runtime/app resolution (`app is None` -> `RuntimeNotReadyError`), command construction, `_stable_projection_errors` envelope mapping; change dispatch `:865` to:
```python
        result = await application.graph.search(command, owner_scope=owner_scope)
```
Do not edit `semantic_search_tool`, `route_tool`, tool schemas, registry, helpers. Locked behavior: identified `graph_search_tool` now validates GraphService capability; with `app=None` + identified caller raises `RuntimeNotReadyError` (`E_RUNTIME_NOT_READY`), not projection envelope (test pins §12). Unscoped/all-owners (`owner_scope=None`) calls GraphService without capability gate and preserves legacy output; `_stable_projection_errors` still maps GraphService/hybrid exact `E_PROJECTION_UNAVAILABLE: ...` RuntimeErrors to existing JSON envelope + hint.

## 9. Product delta 6 — `src/memory_server/application/retrieval_service.py`

- `context_sources(self, task: str, limit: int, *, owner_scope: str | None = None)`: pass `owner_scope=owner_scope` to `self.gateway_semantic(...)`; forward to `self._context_graph.query_bounded(...)` only when not None to preserve old test fakes (`kwargs = {...}; if owner_scope is not None: kwargs["owner_scope"] = owner_scope`). No other change.
- `get_context`: keep `owner_scope` computation; build `context_sources=lambda task, limit: self.context_sources(task, limit, owner_scope=owner_scope) if self._context_native is not None else None`. `api/get_context.py` unchanged; SQL paths already get `scope`.
- `gateway_semantic(self, command, *, native, owner_scope: str | None = None)`: forward `owner_scope=owner_scope` to `router.search_outcome(...)`.
- `_MISSING_PROJECTION_MESSAGES` extends with the two owner-scoped capability messages (`E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable`, `E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable`): for get_context secondary lanes they DROP that lane exactly like existing missing messages, so identified get_context degrades to the owner-scoped SQL lanes when a projection is incapable or the embedder model is unavailable (parity happy.2.get_context stays byte-identical). `route`/`semantic_search`/`graph_search` handlers still raise explicitly. `retrieval_candidates.py`/`api/get_context.py` untouched; SQL `resolve_semantic/resolve_graph` remain final coordination.

## 10. Product delta 7 — `src/memory_server/projection_rebuild.py`

Replace only `build_shared_projection_graph` (`:247-295`) body; imports local; no other lane changed:

```python
def build_shared_projection_graph(records: Sequence[CanonicalProjectionRecord]) -> SimpleGraph:
    """Build graph projections in pinned two phases without inventing nodes."""
    from storage.outbox import projection_owner_value

    router = GraphRouter(graph=SimpleGraph())
    ordered = sorted((record for record in records if is_eligible(record)), key=lambda r: (r.record_type, r.record_id))
    facts = [r for r in ordered if r.record_type == "fact"]
    decisions = [r for r in ordered if r.record_type == "decision"]
    skills = [r for r in ordered if r.record_type == "skill"]
    node_owners: dict[str, set[str]] = {}

    def record_owner(record: CanonicalProjectionRecord) -> str:
        if record.record_type == "skill":
            return "~unclassified"
        payload = record.payload
        return projection_owner_value(payload.get("owner"), payload.get("creator_kind"))

    def add_node_owner(node_id: str, token: str) -> None:
        node_owners.setdefault(node_id, set()).add(token)

    for record in facts:
        payload = record.payload
        token = record_owner(record)
        for name in (payload["subject"], payload["object"]):
            node_id = router._to_node_id(str(name))
            add_node_owner(node_id, token)
            if router.graph.get_node(node_id) is None:
                router.graph.add_node(id=node_id, type="entity", name=str(name))
    for record in decisions:
        payload = record.payload
        token = record_owner(record)
        node_id = _node_id(router, "decision-", str(payload["choice"]))
        add_node_owner(node_id, token)
        if router.graph.get_node(node_id) is None:
            router.graph.add_node(
                id=node_id, type="decision", name=str(payload["choice"]), attributes={"reason": payload["reason"]}
            )
    for record in skills:
        payload = record.payload
        token = record_owner(record)
        node_id = _node_id(router, "skill-", str(payload["purpose"]))
        add_node_owner(node_id, token)
        if router.graph.get_node(node_id) is None:
            router.graph.add_node(
                id=node_id, type="skill", name=str(payload["purpose"]), attributes={"steps": payload["steps"]}
            )

    seen: set[tuple[str, str, str]] = set()
    edge_owners: dict[tuple[str, str, str], set[str]] = {}
    for record in facts:
        payload = record.payload
        key = (
            router._to_node_id(str(payload["subject"])),
            router._to_node_id(str(payload["object"])),
            str(payload["predicate"]),
        )
        edge_owners.setdefault(key, set()).add(record_owner(record))
        if key not in seen:
            seen.add(key)
            router.graph.add_edge(*key)
    for record in decisions:
        payload = record.payload
        decision_id = _node_id(router, "decision-", str(payload["choice"]))
        target_id = router._to_node_id(str(payload["context"]))
        if router.graph.get_node(target_id) is not None:
            token = record_owner(record)
            add_node_owner(target_id, token)
            key = (decision_id, target_id, "decides")
            edge_owners.setdefault(key, set()).add(token)
            if key not in seen:
                seen.add(key)
                router.graph.add_edge(*key)

    for node in router.graph.get_all_nodes():
        node.attributes["owners"] = sorted(node_owners.get(node.id) or {"~unclassified"})
    for (source_id, target_id, relation), tokens in edge_owners.items():
        for edge in router.graph._edges.get(source_id, {}).get(target_id, ()):
            if edge.relation == relation:
                edge.attributes["owners"] = sorted(tokens)
    return router.graph
```

Owner union/dedup sorted; facts/decisions contribute token to both endpoints + edge; decisions merge token into existing target entity node when present (no new target node); skills stamp `~unclassified`; missing fact/decision owner -> `projection_owner_value` -> `~unclassified`; all nodes/edges valid. IDs/edge keys/order/`graph_id_digests`/`expected_projection`/rebuild digests unchanged; top-level snapshot shape/`_observe_graph_artifact`/`_owned_stage` graph call (`build_shared_projection_graph(records).save_snapshot(path / "graph")`) unchanged and automatically owned. `iter_canonical_projection_records`/`_owned_read_records` already `SELECT *`. No other projection_rebuild changes.

## 11. Product delta 8 — `storage/outbox_worker.py`

- Extend `_canonical_owner` table map to `{"fact": "facts", "belief": "beliefs", "decision": "decisions"}` (skills return None); extend `_entry_owner` allowed types to `{"fact", "belief", "decision"}`. Mapping stays `projection_owner_value`; missing row/error returns None.
- Add module helper near `_entry_owner`:
```python
def _graph_owner_capable(router: object) -> bool:
    probe = getattr(router, "supports_owner_filter", None)
    if not callable(probe):
        return False
    try:
        result = probe()
    except Exception:
        return False
    return result is True
```
Only sync bool accepted; absent/non-bool/false/error => uncapable; never fabricate. Do not edit frozen `_blocking`/`_provider_write_error`/`_process_index_skill`/`_poll_once` ASTs.
- `_process_fact_chunk` (`:606-668`): keep embedding/vector path unchanged (original `payloads`, V4B1 owners behavior). If `self._graph_router`:
```python
        graph_payloads = payloads
        if _graph_owner_capable(self._graph_router):
            graph_payloads = [
                {**payload, "owner": owners.get(str(record_id), "~unclassified")}
                for payload, record_id in zip(payloads, record_ids)
            ]
        result = await self._blocking(
            self._graph_router.sync_facts_batch, graph_payloads, kind="outbox-sync-facts-batch"
        )
```
Uncapable fake receives original `payloads` (no owner keys) and old call shape; outbox payload JSON unchanged; ordering vector then graph preserved.
- `_process_index_fact` (`:983-1036`): keep owner resolution/vector behavior. Graph branch:
```python
        if self._graph_router:
            if _graph_owner_capable(self._graph_router):
                token = owner if owner is not None else "~unclassified"
                result = await self._blocking(
                    self._graph_router.sync_fact, subject, predicate, obj,
                    kind="outbox-sync-fact", owner=token,
                )
            else:
                result = await self._blocking(
                    self._graph_router.sync_fact, subject, predicate, obj, kind="outbox-sync-fact",
                )
```
Missing row -> graph `~unclassified`; vector owner behavior unchanged; uncapable fake exact old local call/no owner kwarg.
- `_process_index_decision(self, entry, session: AsyncSession | None = None)` (`:1038-1055`): keep graph-None debug return; payload; if graph capable resolve `owner = await _entry_owner(self, session, "decision", entry.record_id)`, token = owner else `~unclassified`, call `_blocking(self._graph_router.sync_decision, kind="outbox-sync-decision", choice=..., reason=..., entities=[payload.get("context", "")], owner=token)`; else exact old call with no owner kwarg. `_process_entry` (`:714-750`) passes `session=session` to `_process_index_decision(entry, session=session)`. Do not edit `_process_index_skill`; it calls `sync_skill()` exactly as today (GraphRouter auto-stamps `~unclassified` on capable graphs via §5); `_process_index_belief` unchanged. Claim relation/`relation_sync` untouched.

## 12. Pin edits (only allowlisted tests)

### 12.1 `tests/test_v4_entrypoint_eligibility.py` — narrow identified graph assertion in `test_v4_route_semantic_graph_identified_default_fails_closed`

Semantic and route assertions remain (Vector/Rules/Embedder lack `supports_owner_filter`, so embedding-router/hybrid preflight still fail closed with exact envelopes and `calls == []`). Graph call `:95` previously relied on removed mcp_stdio guard; with `app=None` it now raises `RuntimeNotReadyError`, not projection envelope. Replace identity/capture/loop block (`:90-111`) with:

```python
    from memory_server.runtime.errors import RuntimeNotReadyError

    identity = DirectCallerIdentity("direct:desk-a")
    token = mcp_stdio._request_identity.set(identity)
    try:
        semantic = json.loads(await mcp_stdio.semantic_search_tool(query="v4 alpha"))
        route = json.loads(await mcp_stdio.route_tool(query="v4 alpha", top_k=3))
        with pytest.raises(RuntimeNotReadyError):
            await mcp_stdio.graph_search_tool(query="v4 alpha")
    finally:
        mcp_stdio._request_identity.reset(token)

    assert calls == []
    for payload, message in (
        (semantic, "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable"),
        (route, "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"),
    ):
        assert payload == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": message,
            "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
        }
        assert "direct:desk-a" not in payload["message"]
        assert not {"semantic_results", "nodes", "edges", "paths"} & set(payload)

    from memory_server.application.graph_service import GraphService
    from memory_server.router.graph_router import GraphRouter

    legacy_graph = SimpleGraph()
    legacy_graph.add_node(id="alpha", type="fact", name="alpha")

    async def legacy_graph_router():
        return GraphRouter(graph=legacy_graph)

    incapable_app = SimpleNamespace(graph=GraphService(legacy_graph_router))
    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise", lambda: _fake_composition(app=incapable_app)
    )
    token = mcp_stdio._request_identity.set(identity)
    try:
        graph_payload = json.loads(await mcp_stdio.graph_search_tool(query="v4 alpha"))
    finally:
        mcp_stdio._request_identity.reset(token)
    assert calls == []
    assert graph_payload == {
        "error": "E_PROJECTION_UNAVAILABLE",
        "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
        "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
    }
    assert "direct:desk-a" not in graph_payload["message"]
    assert not {"semantic_results", "nodes", "edges", "paths"} & set(graph_payload)
```
No changes to all-owners/no-identity node, routers-reject node (hybrid still fails at vector fake; unscoped benign unchanged), schema/native, deferred-surfaces, or head node. Uncapable legacy graph yields exact envelope with zero backend rows.

### 12.2 `tests/test_v4b_projection_ownership.py` — deferred graph_search app=None assertion

In `test_v4b_deferred_surfaces_and_head_0012_unchanged` keep hybrid route assertion `:630-635` unchanged (incapable Vector fake => exact hybrid preflight error). Replace `:644-657` graph_search block with:

```python
    from memory_server.runtime.errors import RuntimeNotReadyError

    monkeypatch.setattr(
        mcp_stdio,
        "_runtime_or_raise",
        lambda: SimpleNamespace(runtime=Runtime(), app=None),
    )
    token = mcp_stdio._request_identity.set(DirectCallerIdentity("direct:desk-a"))
    try:
        with pytest.raises(RuntimeNotReadyError):
            await mcp_stdio.graph_search_tool(query="v4b")
    finally:
        mcp_stdio._request_identity.reset(token)
```
No V4B1 vector assertions/hashes/head checks change.

### 12.3 `tests/gateway/test_relation_versions.py` — frozen outbox tuple only

In `test_relation_b_counts_and_frozen_boundaries` (`:3080-3087`) delete exactly `"_process_index_decision",` from `storage/outbox_worker.py` tuple -> `("_blocking", "_provider_write_error", "_process_index_skill", "_poll_once")`. Leave graph_provider eight-name tuple and all snapshot/digest/helper assertions untouched. Never edit frozen `_process_index_skill`/`_poll_once`/`_blocking`/`_provider_write_error` bodies.

## 13. New file `tests/test_v4b2_graph_ownership.py` — eight exact nodes

All nodes import lazily where noted; use only tmp_path/in-process synthetic stores. Node names fixed; helpers local:

```python
def _rec(kind, rid, op, **payload):
    from memory_server.projection_rebuild import CanonicalProjectionRecord
    base = {"lifecycle_state": "active"}
    base.update(payload)
    return CanonicalProjectionRecord(kind, rid, op, base)


def _owned_graph():
    from memory_server.providers.graph_provider import SimpleGraph
    g = SimpleGraph()
    g.add_node("caller1", "entity", "CallerOne", {"owners": ["direct:desk-a"]})
    g.add_node("caller2", "entity", "CallerTwo", {"owners": ["direct:desk-a"]})
    g.add_node("common", "entity", "Common", {"owners": ["all"]})
    g.add_node("secret", "entity", "Secret", {"owners": ["direct:desk-b"]})
    g.add_edge("caller1", "common", "links", {"owners": ["direct:desk-a"]})
    g.add_edge("common", "caller2", "links", {"owners": ["all"]})
    g.add_edge("caller1", "secret", "links", {"owners": ["direct:desk-b"]})
    g.add_edge("common", "caller2", "claim", {"owners": ["~unclassified"]})
    return g
```

1. **`test_v4b2_graph_owner_mapping_dedup_and_digests`** — records: fact f-all (Widget uses Caddy, owner None/legacy_label), f-a same triple (direct:desk-a/known_identity), f-b (API runs_on Docker, direct:desk-b/known), f-b2 same triple (direct:desk-a/known), f-un (Unk uses Widget, None/unclassified), decision d-a (choice "Pick Caddy", reason "safe", context API, direct:desk-a/known), skill s1 (purpose "Deploy Docker", steps ["pull"]). Build via `build_shared_projection_graph(records)`. Assert `supports_owner_filter() is True`; `set(graph.to_dict()) == {"nodes","edges"}`; owners: Widget `["all","direct:desk-a","~unclassified"]`, Caddy `["all","direct:desk-a"]`, API/Docker `["direct:desk-a","direct:desk-b"]`, Unk/`skill-deploy-docker` `["~unclassified"]`, `decision-pick-caddy` `["direct:desk-a"]`; exactly one edge per key: `widget|caddy|uses` `["all","direct:desk-a"]`, `api|docker|runs_on` `["direct:desk-a","direct:desk-b"]`, `unk|widget|uses` `["~unclassified"]`, `decision-pick-caddy|api|decides` `["direct:desk-a"]`; edge count 4; `graph_id_digests(graph) == expected_graph_digests(expected_projection(records))`.

2. **`test_v4b2_legacy_mixed_capability_and_claim_edges_fail_closed`** — empty `SimpleGraph().supports_owner_filter() is True`; legacy 2 nodes+edge no owners -> False; mixed/malformed owners (missing/wrong type/empty list/string) on any node or edge -> False; fully stamped graph -> True. On owned graph call `SimpleGraph._apply_claim_relation(owned, ("reconcile_claim_relation", "c", "d", "claims", True, "entity", "entity"))` with missing c/d: newly created nodes and edge carry `["~unclassified"]`; capability stays True; `search_by_relation("claims", owner_scope="direct:desk-a") == []`; unscoped returns 1 edge; other owner B 0. GraphService on legacy graph raises exact `E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable` for `GraphSearchCommand(query="A")` with owner_scope A and zero rows; owned graph scoped query returns only caller/common and `"owners" not in json.dumps(result)`. HybridRouter with capable fake vector (`supports_owner_filter` async True), fake FTS accepting owner_scope, Rules that raise if called, legacy graph -> exact hybrid error and call list empty. get_context incapable secondary is in node 6 (same exact graph message).

3. **`test_v4b2_graph_traversal_precutoff_and_visible_budget`** — build `_owned_graph()` plus 15 early B-only distractor nodes `b00..b14` (`owners ["direct:desk-b"]`, names B00..) inserted before caller nodes and B-only/B->caller edges, exceeding small limits. For owner A: `GraphService.search` relation_type `"links"` returns only A/common edges (no B/Secret); entity_id `"common"` returns Common + only visible neighbors; path caller1->caller2 uses only caller/common; query `"CallerOne"` only A/common. `GraphRouter.query_bounded("CallerOne Common", max_nodes=5, max_edges=6, max_pairs=3, max_depth=2, owner_scope="direct:desk-a")` returns no B and no GraphBudgetExceeded despite 15+ hidden distractors (hidden consume no budget); add visible-overflow case -> `GraphBudgetExceeded("nodes", ...)` explicit not shortlist. Unscoped `owner_scope=None` returns B/full rows. Assert GraphService outputs contain no `"owners"` key.

4. **`test_v4b2_graph_search_route_identified_enabled`** — owned graph Widget(A), Shared(all), Secret(B); edges Widget->Shared uses [A], Secret->Widget hides [B]. Real GraphService/GraphRouter. Fake vector `supports_owner_filter(self, collection)->True` captures `search(**kwargs)`; embedder `[0.0]`; fake FTS `search_facts(self, text, limit, *, owner_scope=None)` captures; `HybridRouter(vector, embedder, rules=RoutingRuleSet(), graph=graph, fts_provider=fts)`. Monkeypatch mcp_stdio `_runtime_or_raise` composition runtime admit/release + app `SimpleNamespace(graph=service)`, `_get_hybrid_router` async returns hybrid, `_get_provider` async returns object(), `load_retired` async returns set(). Identity A: `graph_search_tool(query="Widget")` JSON has Widget/Shared only (no Secret/owners); `route_tool(query="Widget", top_k=3)` has scoped rows no Secret/owners; vector kwargs `filter_ == {"should":[{"key":"owner","match":{"value":"all"}},{"key":"owner","match":{"value":"direct:desk-a"}}]}`; FTS captured `"direct:desk-a"`. Add rule keyword "port": `await hybrid.route("port", owner_scope="direct:desk-a")` returns stage 1 rule_match while lanes scoped. No identity and identity `all_owners=True` graph outputs equal unscoped; no `owner`/`owners` fields.

5. **`test_v4b2_hybrid_route_capability_preflight_and_scoped_errors`** — with Rules/Embedder/vector/FTS/graph appending to `calls` and raising if reached: (a) vector missing probe; (b) vector probe false/raises; (c) legacy nonempty SimpleGraph (vector capable true, graph false); (d) FTS `async def search_facts(self, text, limit)` lacking owner_scope (vector/graph capable true via empty graph) — each `route` and direct `_search_all` with owner_scope raises exact `E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable`, `calls == []`. (e) Capable fakes: scoped FTS raises -> exact hybrid RuntimeError (not swallowed/empty); scoped vector search raises -> exact hybrid error; scoped graph query_bounded generic raises -> exact hybrid error; graph raises `RuntimeError("E_PROJECTION_UNAVAILABLE: custom graph")` -> custom propagated; unscoped failures preserve old warn/StrictSourceFailed behavior. (f) `owner_scope=None` benign fakes legacy outputs unchanged.

6. **`test_v4b2_get_context_secondary_lanes_precutoff_and_explicit_error`** — real `EmbeddingRouter` with owner-capable fake vector (`supports_owner_filter` true; `search` applies `filter_` to full corpus before limit=2 so two early B distractors cannot displace caller/common) + embedder; `RetrievalService(provider=object(), policy=RetrievalPolicy(50,10,4,10,0.0), get_embedding_router=async()->router, context_native=fake_native, context_graph=GraphService(...))`; `fake_native` calls callable and returns handle whose `result()` awaits/returns value (GraphService sync run returns GraphOutcome). Owned graph hidden B distractors + caller/common edges: `await svc.context_sources("Caller Common", 2, owner_scope="direct:desk-a")` semantic outcome only caller/common (vector captured A/all filter), graph outcome no Secret/B and caller/common survive `relation_limit=2`; `gateway_semantic(..., owner_scope="direct:desk-a")` forwards to search_outcome. Incapable secondary (amended per §9 lane-drop decision): vector lacking probe -> semantic outcome `None` (lane dropped via `_MISSING_PROJECTION_MESSAGES`, same as existing missing-projection handling); legacy graph GraphService -> graph outcome `None` (dropped); the get_context package still returns owner-scoped SQL rows with keys exactly `{"facts","decisions","total"}` — mirroring happy.2 parity shape (identified caller, both lanes incapable, all-common data => byte-identical legacy package). No identity/all-owners `owner_scope=None` paths unscoped; minimal SQLiteProvider seeded one fact via `initialize()/create_fact`, `svc.get_context(ContextCommand(task="Caller", max_results=3))` returns keys exactly `{"facts","decisions","total"}` and no owners; close provider finally.

7. **`test_v4b2_outbox_graph_sync_owner_stamping_and_legacy_compat`** — disposable `OutboxWorker(db_url=...)` initialized; insert facts `(f-common,None,legacy_label)`, `(f-a,direct:desk-a,known_identity)`, `(f-un,None,unclassified)`, decision `(d-a,direct:desk-a,known_identity)`, optional skill; omit f-missing/d-missing. Capable fake graph router `supports_owner_filter()->True`, sync_fact/sync_facts_batch/sync_decision/sync_skill capture and return True; fake qdrant records `"vector"` event; Mock embedder. `_process_index_fact` per entry with session -> graph owners `all`, `direct:desk-a`, `~unclassified` (`f-missing` -> `~unclassified`), vector payload behavior unchanged (missing row no vector owner); `_process_fact_chunk` batch f-a/f-common/f-missing -> sync_facts_batch triples each carry mapped `"owner"`, original outbox payload SQL has no `owner`, event order vector then graph; `_process_index_decision(entry, session=session)` -> graph owners A / `~unclassified`; `_process_index_skill` -> sync_skill called once with exact old args/no owner kwarg. Repeat with uncapable fake router lacking `supports_owner_filter`: old signatures (no owner kwarg; no owner in triples), skill old call. Close worker.

8. **`test_v4b2_rebuild_reindex_owned_graph_and_deferred_head_0012`** — synthetic records as node 1 -> rebuilt graph capability True/mapping; `_owned_stage(root, records, frozenset({"graph"}), None, 4, deadline)` graph capability True; legacy graph scoped GraphService raises exact graph error. Reindex script untouched (assert its SHA-256 `...` from §1/base or run `tests/test_reindex_graph.py` unchanged in gates). `validate_read_command(list_command(["prod"]))` raises `HttpError` code `E_PERMISSION_DENIED`; `mask_context_package` rejects extra owner key; byte hashes unchanged for contracts/fixtures/native/plugin, `api/get_context.py`, `retrieval_candidates.py`, vector providers, gateway/remote/native/plugin; `schema_v1.schema_hash()=="566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"`; head `0012`, `ACCEPTED_SQLITE_SCHEMA_REVISIONS==frozenset({"0012"})`, alembic/migrations catalogs unchanged, no `0013*.py`. (Use the existing V4 helper `list_command` shape from `tests/test_v4_entrypoint_eligibility.py:438-449`.)

## 14. Conditional decisions and caps

- `retrieval_candidates.py`: untouched; `owner_scope` already keyword-only in `resolve_semantic/resolve_graph` and forwarded through `_resolve_rows`; `api/get_context.py` passes scope; no gap found.
- `scripts/reindex_graph.py`: untouched; not required for V4B2a runtime ownership (rebuild owns graph, outbox owns runtime writes). Legacy non-empty graph reindex calls `sync_facts_batch` with no owner keys; capability false => exact old attributes (no mixed ownership introduced). On an owned graph reindex without per-triple owner auto-stamps `~unclassified` per §5 capability path and preserves capability. No `tests/test_reindex_graph.py` edit.
- `tests/test_graph_provider.py`, `tests/test_outbox.py`, `tests/test_application_retrieval.py`: expected byte-unchanged; conditional pins only if post-implementation baseline proves exact drift. If any needs edit, STOP/amend before widening.
- LOC estimate ~450-650 product + ~500-700 test, under 2400; paths used 13 <= 19; active work target <=9h. No new deps, no commits.

## 15. Gates, runner, caps, STOP

Run in isolated scratch (same env as §1; no live CMMS, no installs/push/deploy):
(a) `tests/test_v4b2_graph_ownership.py`;
(b) `tests/test_graph_provider.py tests/test_graph_router.py tests/test_graph_batch.py tests/test_graph_integration.py tests/test_graph_search.py tests/test_hybrid_router.py tests/test_router.py tests/test_router_integration.py tests/test_outbox.py tests/test_application_retrieval.py tests/test_get_context.py tests/gateway/test_graph_reads.py tests/gateway/test_graph_budget.py`;
(c) `tests/test_v4_entrypoint_eligibility.py tests/test_v4b_projection_ownership.py tests/test_profile_migration.py tests/test_pr3_migration_graph.py tests/test_native_schema_contract.py tests/test_v1_owner_identity.py tests/test_v2c_owner_retrieval.py tests/test_v3_canonical_tags.py tests/test_v5_pending_conflicts.py tests/gateway/test_relation_versions.py`;
(d) `tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/gateway/test_http_retrieval.py tests/gateway/test_context_equivalence.py tests/gateway/test_rebuild_recovery.py tests/gateway/test_online_rebuild.py`;
(e) `tests/test_reindex_graph.py` (expected untouched; run to confirm), `tests/test_cmms_series_review_gates.py` only to confirm BASE f1 pair remains.
Record argv/cwd/exit/HEAD/tree/log hashes; BASE failures separately; `test_v4b2` failures blocking; pre-existing flake/env/C00 errors as `EVIDENCE_GAP` not PASS. Run `ruff check` on changed Python, `git diff --check`, `gitleaks dir --no-banner --redact .` if binary present (absence evidence gap; triage findings). Then independent cross-provider code review by `opencode-go / glm-5.3` on frozen diff/HEAD; no push/merge/deploy/live CMMS. **STOP conditions (hard):** any migration or head != `0012`; top-level graph snapshot shape/`_relation_raw` change or frozen graph_provider AST name change; gateway/native/plugin/contract/public-schema edit; identified graph/route/get_context returns other-owner/`~unclassified` rows or silently drops legacy common rows/shortlists; capability error swallowed; `owners` exposed in response; claim relation leak; parity/runtime baseline unexpected change; tests outside allowlist need edits; path/LOC/time cap breach; live CMMS touched. Any STOP -> amend/re-review, never widen silently.

## 16. Capability table (frozen contract; implemented by §4.1 / §5)

| Graph state | `supports_owner_filter()` | Identified graph/route/get_context secondary |
|---|---|---|
| empty (`{}` nodes/edges) | `True` (vacuous; used by sync helpers to stamp `~unclassified`) | capable; no rows |
| legacy graph (any node/edge lacking `owners`, incl. parity seed) | `False` | exact `E_PROJECTION_UNAVAILABLE: owner-scoped ... unavailable` (graph/route/secondary) |
| owned graph (every node and edge valid non-empty string list) | `True` | scoped read returns caller+common only; unscoped/all-owners returns legacy/all rows |
| mixed/malformed (missing/empty/non-list/non-string on any item) | `False` | fail-closed; malformed/missing item invisible to scoped reads |
