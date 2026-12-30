# CMMS-OWNER-TAGS-V4B — S2 DETAIL (V4B1: vector projection ownership + owner-scoped semantic_search)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `1f82c4a13c97cda63eecb17acf61d43e4518ae38`, root tree `e6549f7458058209fb1c8a7b586aff21ae85d832` (V5 product `c0974cf7b2792318345ba35a015c456340f160f3`; V4A product `781b2077fac57f40c17dd71c43acc00e542a4e39`; V3A `51d67a22`; V2C `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`; BASE `79bc779`). Frozen V4B card inputs verified SHA-256: `SPEC.md` `cad8ad552c656175086d8f6deb7ac97ee0582ac4b89ce50f8455b63a5eb7a8bb`; `PLAN.md` `b18344c0c1f77774a44f5d81665931bf9e349a052061158b054609bada556f1e`; `ORCHESTRATION_PLAN.md` `6a5b045583867844b43053a078c227845e53ce4600f917e2c881ea76cbe9813c`. V4B1 PLAN independently APPROVED by `opencode-go / glm-5.3`. This file is **DETAIL only, not IMPL authorization**: no product/test/contract/migration edits and no commits in this stage. Only `.dev/cards/CMMS-OWNER-TAGS-V4B/DETAIL.md` is authored here; the V4B card directory is untracked and is the only untracked path in the subject.

**Route after DETAIL APPROVE.** Product/test writer: `opencode-go / deepseek-v4.1-flash`; independent DETAIL/code reviewer: `opencode-go / glm-5.3` (verify observed provider/model; never substitute silently). **Caps (PLAN): 17 exact editable paths, <=1200 net product+test LOC, <=8 active-work hours** (reviews/waits excluded). **Migration: none; head stays `0012`** (`src/memory_server/profile_migration.py:374`; `tests/test_v4_entrypoint_eligibility.py:519-534`). No dependency addition/install, no live CMMS, no push/merge/deploy/production migration. V4B1 PASS does not complete parent V4 (V4B2 deferred per SPEC).

## 1. Environment and reviewer-verified probes (run in isolated scratch)

Runner used for every probe and baseline: cwd `/home/shtorm/projects/cmms-owner-tags-candidate`; `env -i HOME=<scratch>/home TMPDIR=<scratch>/tmp XDG_CACHE_HOME=<scratch>/cache PATH=/usr/bin:/bin PYTHONPATH=$PWD/src:$PWD PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/basetemp`.

- **Interpreter/deps at subject.** Python 3.14.7; `qdrant-client 1.20.0`; `lancedb 0.41.0`; `pyarrow 26.0.0`; `pytest 9.2.0`; `sqlalchemy 2.1.4`; `mcp` metadata reports `2.3.0`, and `PYTHONPATH=$PWD/src:$PWD` imports `memory_server.transports.mcp_stdio` successfully (FastMCP present). No `openai` (pre-existing `test_s304_remote_backend_uses_local_fake_http_endpoint` failure; see baseline).
- **Qdrant probe (PASS; do not narrow Qdrant).** `from qdrant_client import QdrantClient, models`; `from qdrant_client.models import PayloadSchemaType`; `hasattr(QdrantClient, "create_payload_index") is True`; `PayloadSchemaType.KEYWORD` exists; `create_payload_index(collection_name="probe", field_name="owner", field_schema=PayloadSchemaType.KEYWORD)` returns `UpdateStatus.COMPLETED` with a warning that payload indexes have no effect in local mode; `get_collection("probe").payload_schema == {}` in local mode even after the call. In the same local client, `create_collection(..., metadata={...})` and `update_collection(..., metadata={...})` persist and are returned as `get_collection(...).config.metadata`; owner filter `models.Filter(should=[FieldCondition(key="owner", match=MatchValue(...)), ...])` works in-memory and returns only the two selected owners (probe output: `2222... {owner: all}`, `1111... {owner: desk-a}`). **Consequence locked below:** Qdrant capability is true iff the server-visible `payload_schema` exposes `owner` OR the collection metadata marker `{"owner_payload_index": "keyword"}` is present; new collections always call `create_payload_index(owner, KEYWORD)` AND set that marker only after the index call succeeds. Legacy/new raw collections without either return `False`. This avoids inventing a marker the local client cannot persist while keeping the server schema marker path.
- **LanceDB probe.** Real temp dir creates table schema `['id','vector','_metadata','owner']`; should-OR filter `"(owner = 'all') OR (owner = 'direct:desk-a')"` with `prefilter=True` works before limit; adding rows missing `owner` fills NULL; 3-column legacy table keeps names `['id','vector','_metadata']`. `lancedb.connect` on existing dir/open table works read-only with `table_names`/`list_tables`.
- **Baseline at HEAD `1f82c4a` (recorded, not claimed as new PASS).**
  - `tests/test_v4_entrypoint_eligibility.py tests/test_lancedb_provider.py tests/test_qdrant_provider.py tests/test_outbox.py`: **132 passed** (36.05s).
  - `tests/gateway/test_rebuild_recovery.py tests/gateway/test_online_rebuild.py`: **248 passed** (138.17s).
  - `tests/gateway/test_relation_versions.py::test_relation_b_counts_and_frozen_boundaries tests/gateway/test_rebuild_recovery.py::test_s20a_frozen_boundaries`: 10 passed (this pin is the out-of-allowlist conflict in §12).
  - `tests/test_profile_migration.py -k "s301_exact_vector_mapping or s301_belief_mapping or s304_ or s305_tampered_payload or s305_same_counts or s305_happy"`: 15 passed, 1 pre-existing failure `test_s304_remote_backend_uses_local_fake_http_endpoint` (`openai package is not installed`).
  - Known BASE items inherited from V4A/V5 evidence: C00 no-client-id runtime-baseline fixture errors when oracle env absent; `CMMS_C00_ORACLE` absent skips oracle comparisons (`EVIDENCE_GAP`); V1 clean-capsule two env-gated nodes absent (`EVIDENCE_GAP`); `tests/test_cmms_series_review_gates.py` pre-existing f1 pair; `profile_migration` s204/s304 + `E_WRITER_STATE_UNKNOWN` flakes; gitleaks pre-existing canary finding. Record separately, never attribute to V4B1.

## 2. Verified base state at HEAD 1f82c4a (every cite re-checked)

- **Owner encoding/mapping.** `src/memory_server/projection_rebuild.py:210-235` `map_projection_record` emits fact `{subject,predicate,object,source,memory_type}` and belief `{proposition,confidence,tags,source,memory_type}`; no `owner`. Canonical SQL rows already select `*` (`iter_canonical_projection_records` `:772-825`, `SELECT * FROM {table}` at `:811`; `_owned_read_records` `:1188-1215` selects `*` at `:1195`). `storage/models/fact.py:54-58` and `storage/models/belief.py:42-46` have nullable `owner` + `creator_kind` CHECK `('unclassified','legacy_label','known_identity')` default `unclassified`.
- **LanceDB legacy schema/contract.** `src/memory_server/providers/lancedb_provider.py`: `_PAYLOAD_CONTRACT` `:35-44`; `_payload_error` `:47-78`; `_NON_FILTERABLE_COLUMNS = frozenset({"vector","_metadata"})` `:99`; `owner` becomes a real scalar column so it is filterable without touching `_NON_FILTERABLE_COLUMNS` or `_dict_to_filter` `:223-292` (Qdrant-style `should` OR already supported `:256-262`); `_ensure_table` schema `:412-416`; `create_collection` schema `:472-476`; `upsert` `:533-578`; `upsert_batch` `:580-632`; `search` `:634-727` returns payload `:705-720`; `scroll` `:729-784` returns payload `:763-777`; `validate_collection` required names `:892-899`, payload loop `:912-922`; `_get_table` `:435-440`; `describe_collection` read-only `:815-849`.
- **Qdrant provider.** `src/memory_server/providers/qdrant_provider.py`: imports `qmodels` `:14-16`; `_ensure_collection` `:123-151` creates no marker/index; `create_collection` `:161-199` same; `upsert`/`upsert_batch` `:249-315` pass caller payload unchanged; `search` `:317-365` returns `h.payload or {}` at `:353-360` and passes `query_filter` at `:342-352`; `scroll` `:367-404` returns `r.payload or {}` at `:393-399`; `close` `:437-443`.
- **Outbox worker.** `storage/outbox_worker.py`: imports `:25-42` (no `bindparam/text`, `OutboxEntry, OutboxRepository` only); `_process_fact_chunk` `:553-615` builds batch payload `:589-595`; `_process_entry` `:660-722` dispatches `_process_index_fact(entry)` at `:685` and `_process_index_belief(entry)` at `:691`; `_process_index_fact` `:929-978` payload `:955-961`; `_process_index_belief` `:1017-1062` payload `:1046-1052`; `process_all_pending` `:1067-1104` owns session; `_poll_once` `:439-502` owns session and per-entry session for other entries `:493-500`. Outbox schema unchanged (`storage/outbox.py:95-133`).
- **EmbeddingRouter.** `src/memory_server/router/embedding_router.py`: `OWNER_SCOPED_PROJECTION_ERROR` `:30-32`; `route` `:85-135` unconditional reject `:110-111`, calls `self.search` at `:131` without `owner_scope`; `search` `:137-190` reject `:155-156`, embed `:161`, provider call `:168-173`, degradation `:174-184`; `search_outcome` `:192-221` reject `:196-197`, native submit `:199`, search `:202-205`, exception authority loop `:206-218`.
- **Direct tool path already forwards owner_scope.** `src/memory_server/transports/mcp_stdio.py` `semantic_search_tool` `:783-818` computes `owner_scope` `:806-808` and calls `router.route(... owner_scope=owner_scope)` `:810-815`; `_stable_projection_errors` `:379-392` maps any `RuntimeError` starting `E_PROJECTION_UNAVAILABLE` to the exact envelope `:366-376` with hint `:360`; `_preserve_graph_schema_name` `:417-420`; route `:926-967`; graph guard `:848-854`; `_runtime_admitted` `:401-414`. Do not edit `mcp_stdio.py`.
- **Pins that change.** `tests/test_profile_migration.py:513-520` fact payload equality; `:523-533` belief payload key set; `tests/test_runtime_baseline.py:217-222` `OWNER_SCOPED_PROJECTION_MESSAGES` has `happy.3.semantic_search` at `:218`; `tests/fixtures/runtime_contracts.json` happy.3 is rule_match (`"rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"}`, SHA `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`, do not edit). `tests/test_mcp_contract_parity.py:316-335` uses `expected_current_mcp_entry(key, ..., identified=True)` and already exercises the happy.3 rule-match expectation; no edit expected. `tests/test_v4_entrypoint_eligibility.py:51-55,274-302` fake `Vector` classes lack `supports_owner_filter`, so `_owner_capable` returns False and all fail-closed assertions stay green unedited. `tests/test_lancedb_provider.py:632-646` `_make_validation_store` 3-field schema and `:953-962` manual duplicate table; `tests/gateway/test_rebuild_recovery.py:28-38` PINS `178-408` freezes `map_projection_record` block, `:1107-1109` exact schema `{id,vector,_metadata}`; `tests/gateway/test_online_rebuild.py:1059-1062` vector-shape 3-field schema.
- **Deferred surfaces verified untouched.** `HybridRouter` guard `router/hybrid_router.py:232-237,386-392` (route search call), `api/get_context.py`, `retrieval_candidates.resolve_semantic/resolve_graph`, `gateway_retrieval`, `remote_beliefs`, `native/schema_v1.py` hash `566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8`, `plugin-dist/memory_server_proxy/schema_v1.json` SHA `dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d`, `system_prompt.txt` SHA `af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539`. Contract JSON current hashes (unchanged by V4B1): `route.schema.json` `7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508`; `semantic_search.schema.json` `c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc`; `graph_search.schema.json` `afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86`. `profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})` at `:374`; alembic files end `0012_pending_conflicts.py`; no `0013`.

## 3. Editable paths — exact 17, zero slack

Product (6):
1. `src/memory_server/projection_rebuild.py`
2. `src/memory_server/providers/lancedb_provider.py`
3. `src/memory_server/providers/qdrant_provider.py`
4. `src/memory_server/router/embedding_router.py`
5. `storage/outbox.py`
6. `storage/outbox_worker.py`

Tests (10):
7. `tests/test_v4b_projection_ownership.py` (**new**)
8. `tests/test_lancedb_provider.py`
9. `tests/test_qdrant_provider.py` (expected unchanged; only if a discovered exact owner capability pin fails)
10. `tests/test_outbox.py` (expected unchanged; only if a discovered exact owner payload pin fails)
11. `tests/test_profile_migration.py`
12. `tests/test_runtime_baseline.py`
13. `tests/test_mcp_contract_parity.py` (expected unchanged; only if a directly mirrored happy.3 assertion fails)
14. `tests/test_v4_entrypoint_eligibility.py` (expected unchanged; pin edits only if a genuinely old payload/schema assertion fails; fake-provider fail-closed assertions stay byte-unchanged)
15. `tests/gateway/test_rebuild_recovery.py`
16. `tests/gateway/test_online_rebuild.py`
17. `tests/gateway/test_relation_versions.py` (only `test_relation_b_counts_and_frozen_boundaries`'s `storage/outbox_worker.py` frozen names tuple: drop `_process_index_fact`, `_process_index_belief`, `_process_entry`; keep `_blocking`, `_provider_write_error`, `_process_index_decision`, `_process_index_skill`, `_poll_once` and the `graph_provider` list frozen; nothing else in that file).

Everything else read-only, explicitly including `src/memory_server/transports/mcp_stdio.py`, all `contracts/*.schema.json`, `plugin-dist/*`, `native/*`, `router/hybrid_router.py`, `api/get_context.py`, `retrieval_*`, gateway application/`remote_*`/`gateway_retrieval.py`, `storage/models/*`, `alembic/versions/*`, `migrations/versions/*`, `tests/fixtures/runtime_contracts.json`, `.dev/cards/*` other than this file, and `/home/shtorm/memory-server-dev`. No test edits outside the list; see §12 discovered pin conflict.

## 4. Product delta 1 — `storage/outbox.py` pure owner helper

Insert immediately after `_storage_time` (`:82-86`) and before the ORM-model banner (`:90`), adding exactly:

```python
def projection_owner_value(owner: str | None, creator_kind: str | None) -> str:
    """Map canonical owner columns to the vector projection owner value."""
    if creator_kind == "legacy_label" and owner is None:
        return "all"
    if (
        creator_kind == "known_identity"
        and type(owner) is str
        and owner
        and owner != "all"
        and "~" not in owner
    ):
        return owner
    return "~unclassified"
```

Mapping table locked (all other combinations -> sentinel): `(None,"legacy_label")->"all"`; `("direct:desk-a","known_identity")->"direct:desk-a"`; `(None,"unclassified")->"~unclassified"`; `(None,"known_identity")->"~unclassified"`; `("all","known_identity")->"~unclassified"`; `("","known_identity")->"~unclassified"`; any owner containing `~` -> `"~unclassified"`. No other `storage/outbox.py` change; no outbox JSON schema/columns change.

## 5. Product delta 2 — `src/memory_server/projection_rebuild.py`

Replace `map_projection_record` at `:210-235` byte-exactly with the following (local import inside function; no other line in spans `178-408` changes; this exact block yields the §10.4 PINS successor digest `6e1497b7bf5ba5d1859fcde37403f3734ef8ba42524d6977abfefd36b9dc9e9f`):

```python
def map_projection_record(record: CanonicalProjectionRecord) -> MappedProjection:
    """Create the exact shared vector projection for a canonical row."""
    from storage.outbox import projection_owner_value

    payload = record.payload
    owner = projection_owner_value(payload.get("owner"), payload.get("creator_kind"))
    if record.record_type == "fact":
        value = {
            "subject": payload["subject"],
            "predicate": payload["predicate"],
            "object": payload["object"],
            "source": payload.get("source", ""),
            "memory_type": "fact",
            "owner": owner,
        }
        return MappedProjection(
            f"{payload['subject']} {payload['predicate']} {payload['object']}",
            deterministic_vector_id("fact", record.record_id),
            value,
        )
    if record.record_type == "belief":
        value = {
            "proposition": payload["proposition"],
            "confidence": payload.get("confidence", 0.5),
            "tags": payload.get("tags", []),
            "source": payload.get("source", ""),
            "memory_type": "belief",
            "owner": owner,
        }
        return MappedProjection(str(payload["proposition"]), deterministic_vector_id("belief", record.record_id), value)
    return MappedProjection()
```

No vector text, ID, digest algorithm, graph mapping, or `is_eligible` change. Then edit owned staging/verification:

- `_owned_stage` `:1381-1423`: schema becomes exactly `pa.schema([("id", pa.string()), ("vector", pa.list_(pa.float32(), dimension)), ("_metadata", pa.string()), ("owner", pa.string())])`; `write()` row becomes:
  `{"id": item.point_id, "vector": vector, "_metadata": _owned_json(dict(item.payload)).decode(), "owner": dict(item.payload)["owner"]}`
  (all vector rows are produced by `map_projection_record` so key always exists; no fallback value invented).
- `_owned_vector_read` `:1333-1364`: required names become `{"id", "vector", "_metadata", "owner"}` (`:1343`); strict row check also verifies `row.get("owner") == payload.get("owner")` and `isinstance(row.get("owner"), str)` alongside `_payload_error(payload)` and `payload != expected[key]` at `:1357`; mismatch raises `MaintenanceError("E_VECTOR_BACKEND")`. `expected` now naturally includes owner from `map_projection_record`. Keep graph build untouched (`build_shared_projection_graph` `:242-291`), `rebuild_projections` `:872-983` untouched, `_observe_vector_artifact` bytes untouched (`:506-570`), `_staged_ids` bytes untouched (`:850-869`).

## 6. Product delta 3 — `src/memory_server/providers/lancedb_provider.py` (LanceDB v2)

### 6.1 Payload contract (`:35-78`)

Replace `_PAYLOAD_CONTRACT` with:

```python
_PAYLOAD_CONTRACT = {
    "fact": {
        "subject": str, "predicate": str, "object": str, "source": str,
        "memory_type": "fact", "owner": str,
    },
    "belief": {
        "proposition": str, "confidence": "number", "tags": "string-list",
        "source": str, "memory_type": "belief", "owner": str,
    },
}
_OPTIONAL_PAYLOAD_KEYS = frozenset({"owner"})
```

In `_payload_error` (`:47-78`): keep non-dict/unknown-memory_type/mismatch/type logic; change required-key computation to `missing = sorted((expected - _OPTIONAL_PAYLOAD_KEYS) - actual)`; keep `unknown = sorted(actual - expected)`; in the value-type loop skip absent optional keys with `if key not in payload: continue` before reading `payload[key]`. Semantics: missing `owner` accepted on write and validation; present non-`str` `owner` rejected (`wrong value type for 'owner'`); unknown keys still rejected; all other keys still required. `_dict_to_filter` / `_NON_FILTERABLE_COLUMNS` unchanged (`owner` is a scalar column and filterable; existing `should` OR compiles `(owner = 'all') OR (owner = 'direct:desk-a')`).

### 6.2 v2 schema creation (`:396-429`, `:446-487`)

Add `pa.field("owner", pa.utf8()),` to both schemas immediately after `_metadata`: `_ensure_table` `:412-416` and `create_collection` `:472-476`. Exact field order `id, vector, _metadata, owner`. Existing tables are not altered by `_ensure_table` (returns True when name exists); legacy 3-column tables remain openable for unscoped reads and fail scoped capability/writes explicitly.

### 6.3 `supports_owner_filter` (new method; insert after `_get_table` at `:440`)

```python
    async def supports_owner_filter(self, collection: str | None = None) -> bool:
        """True iff the target table has a filterable string owner column."""
        try:
            table = await self._get_table(collection)
            schema = await self._run(lambda: table.schema)
            if "owner" not in schema.names:
                return False
            import pyarrow as pa

            field_type = schema.field("owner").type
            return bool(pa.types.is_string(field_type) or pa.types.is_large_string(field_type))
        except Exception:
            return False
```

Probe semantics locked: `_get_table` opens/creates the target table with the v2 schema (empty table on clean scratch — **never inserts rows**, no dummy row fabrication); missing/legacy/unsupported/any open error returns `False`; never raises. On clean scratch this yields `True` (v2 empty table) so identified rule-match `semantic_search` can proceed.

### 6.4 `upsert` (`:533-578`) and `upsert_batch` (`:580-632`)

In both methods, immediately after `table = await self._get_table(collection)` and `import pyarrow as pa`, add schema guard:

```python
            schema = await self._run(lambda: table.schema)
            if "owner" not in schema.names:
                raise ProviderWriteError(
                    "E_PROJECTION_UNAVAILABLE: vector projection lacks owner schema"
                )
```

`upsert` data payload: compute `payload_dict = payload or {}` and
`owner_value = payload_dict["owner"] if isinstance(payload_dict.get("owner"), str) else "~unclassified"`;
write `_metadata` as `json.dumps(payload_dict)` (caller payload unchanged, no mutation/owner injection) and add `"owner": pa.array([owner_value], type=pa.utf8())` to `pa.table`. `upsert_batch`: for each surviving point derive `raw_payload = p.get("payload")`; `value = raw_payload.get("owner") if isinstance(raw_payload, dict) else None`; `owners.append(value if isinstance(value, str) else "~unclassified")`; add `"owner": pa.array(owners, type=pa.utf8())` to `pa.table`. Existing `merge_insert("id")` idempotency, dedup by id, error wrapping stay byte-equivalent; `ProviderWriteError` is re-raised before generic exception handlers so the legacy-schema error is explicit (never silent default owner).

### 6.5 `search` (`:705-720`) and `scroll` (`:763-777`) strip internal owner

After payload decode and before appending parsed row, in both methods add:

```python
                if isinstance(payload, dict):
                    payload = {k: v for k, v in payload.items() if k != "owner"}
```

(The parsed payload is a fresh dict; caller-returned payload never exposes internal `owner`. Unscoped search/scroll behavior otherwise unchanged; no raw `_metadata` change.)

### 6.6 `validate_collection` (`:851-925`)

At `:893` require `{"id", "vector", "_metadata", "owner"}`; add owner field type check right after vector field checks:

```python
            owner_field = schema.field("owner") if "owner" in names else None
            if owner_field is not None and not (
                pa.types.is_string(owner_field.type) or pa.types.is_large_string(owner_field.type)
            ):
                errors.append("owner field is not a string column")
```

Payload validation at `:912-922` uses updated `_payload_error` (missing `owner` tolerated in metadata; present non-str rejected; schema owner column still required). Update the docstring wording "five-key" -> "five required keys plus optional owner" if desired (not test-pinned). `describe_collection` unchanged.

## 7. Product delta 4 — `src/memory_server/providers/qdrant_provider.py`

Add constant after `DEFAULT_DISTANCE` (`:30`):

```python
_OWNER_INDEX_METADATA = {"owner_payload_index": "keyword"}
```

### 7.1 `_ensure_collection` (`:123-151`)

Replace body try-block so a newly created collection gets index + marker (existing collections untouched; any error degrades to warning+False as before; best-effort delete of a half-created collection):

```python
        created = False
        try:
            collections = self._client.get_collections()
            existing = {c.name for c in collections.collections}
            if name not in existing:
                self._client.create_collection(
                    collection_name=name,
                    vectors_config=qmodels.VectorParams(
                        size=self._vector_size,
                        distance=self._distance,
                    ),
                )
                created = True
                self._client.create_payload_index(
                    collection_name=name,
                    field_name="owner",
                    field_schema=qmodels.PayloadSchemaType.KEYWORD,
                )
                self._client.update_collection(
                    collection_name=name,
                    metadata=dict(_OWNER_INDEX_METADATA),
                )
                logger.info(
                    "Created collection '%s' (size=%d, distance=%s)",
                    name,
                    self._vector_size,
                    self._distance,
                )
            return True
        except Exception as exc:
            if created:
                try:
                    self._client.delete_collection(collection_name=name)
                except Exception:
                    pass
            logger.warning("Failed to ensure collection '%s': %s", name, exc)
            return False
```

### 7.2 `create_collection` (`:161-199`)

Track `created = False`; after the awaited `create_collection` call set `created = True`, then await:

```python
            await self._run(
                self._client.create_payload_index,
                collection_name=name,
                field_name="owner",
                field_schema=qmodels.PayloadSchemaType.KEYWORD,
            )
            await self._run(
                self._client.update_collection,
                collection_name=name,
                metadata=dict(_OWNER_INDEX_METADATA),
            )
```

In the except block, before conflict classification, if `created` best-effort `await self._run(self._client.delete_collection, collection_name=name)` inside try/except `Exception: pass`; then existing `_is_conflict` -> `False` (duplicate) and other errors -> `ProviderWriteError` unchanged. Existing collections return False before creating anything.

### 7.3 `supports_owner_filter` (new method near collection management, after `create_collection`)

```python
    async def supports_owner_filter(self, collection: str | None = None) -> bool:
        """True iff the collection exposes the owner schema/metadata marker."""
        name = collection or self._collection
        try:
            info = await self._run(self._client.get_collection, collection_name=name)
        except Exception:
            return False
        try:
            schema = getattr(info, "payload_schema", None)
            if isinstance(schema, dict) and "owner" in schema:
                return True
            config = getattr(info, "config", None)
            metadata = getattr(config, "metadata", None)
            return bool(
                isinstance(metadata, dict)
                and metadata.get("owner_payload_index") == "keyword"
            )
        except Exception:
            return False
```

Never raises; missing collection/any client error -> False. Server collections expose `payload_schema["owner"]`; local in-memory collections expose `config.metadata` marker (probe §1).

### 7.4 `search` (`:353-360`) and `scroll` (`:393-399`) strip internal owner

Return payload as a fresh dict without `owner`: e.g. in search:

```python
            parsed = []
            for h in resp.points:
                payload = dict(h.payload or {})
                payload.pop("owner", None)
                parsed.append({"id": str(h.id), "score": h.score, "payload": payload})
            return parsed
```

and scroll analog using `{"id": str(r.id), "payload": payload}`. `upsert`/`upsert_batch` pass caller payload unchanged (`:269-274`, `:300-307`); filter validation `qmodels.Filter(**filter_)` unchanged (`:342`, `:385`). No change to `Gateway`/`retrieval` callers.

## 8. Product delta 5 — `storage/outbox_worker.py` owner stamping

### 8.1 Imports and helpers

At `:25` add `from sqlalchemy import bindparam, text` before `from sqlalchemy.exc import SQLAlchemyError`; change `:41` to `from storage.outbox import OutboxEntry, OutboxRepository, projection_owner_value`. Insert helpers after `_provider_write_error` (`:47-59`):

```python
async def _canonical_owner(session: AsyncSession, record_type: str, record_id: str) -> str | None:
    table = {"fact": "facts", "belief": "beliefs"}.get(record_type)
    if table is None:
        return None
    try:
        row = (
            await session.execute(
                text(f"SELECT owner, creator_kind FROM {table} WHERE id = :record_id"),
                {"record_id": record_id},
            )
        ).mappings().first()
    except SQLAlchemyError:
        return None
    if row is None:
        return None
    return projection_owner_value(row.get("owner"), row.get("creator_kind"))


async def _entry_owner(worker, session: AsyncSession | None, record_type: str, record_id: str) -> str | None:
    if record_type not in {"fact", "belief"}:
        return None
    if session is not None:
        return await _canonical_owner(session, record_type, record_id)
    factory = getattr(worker, "_session_factory", None)
    if factory is None:
        return None
    async with factory() as owned_session:
        return await _canonical_owner(owned_session, record_type, record_id)


async def _fact_owners(worker, record_ids: list[str]) -> dict[str, str]:
    factory = getattr(worker, "_session_factory", None)
    if factory is None or not record_ids:
        return {}
    async with factory() as session:
        try:
            rows = (
                await session.execute(
                    text("SELECT id, owner, creator_kind FROM facts WHERE id IN :ids").bindparams(
                        bindparam("ids", expanding=True)
                    ),
                    {"ids": record_ids},
                )
            ).mappings().all()
        except SQLAlchemyError:
            return {}
    return {
        str(row["id"]): projection_owner_value(row.get("owner"), row.get("creator_kind"))
        for row in rows
    }
```

Missing canonical row -> `None` -> caller omits `owner` key (legacy payload shape; never fabricates a visible owner). Canonical read happens at index time by `record_id`, so existing pending entries get the current canonical owner without changing outbox JSON schemas, producers, or batch fallback/retry semantics.

### 8.2 `_process_fact_chunk` (`:553-615`)

After `record_ids = [e.record_id for e in chunk]` (`:567`) add `owners = await _fact_owners(self, record_ids)`. Replace the points loop payload construction (`:581-597`) with:

```python
                for i, payload in enumerate(payloads):
                    point_uuid = str(
                        uuid.uuid5(uuid.NAMESPACE_DNS, f"fact:{record_ids[i]}")
                    )
                    vector_payload = {
                        "subject": payload.get("subject", ""),
                        "predicate": payload.get("predicate", ""),
                        "object": payload.get("object", ""),
                        "source": payload.get("source", ""),
                        "memory_type": "fact",
                    }
                    owner = owners.get(str(record_ids[i]))
                    if owner is not None:
                        vector_payload["owner"] = owner
                    points.append(
                        {"id": point_uuid, "vector": vectors[i], "payload": vector_payload}
                    )
```

Graph batch sync at `:606-615` keeps original `payloads` with no owner key. No change to `_process_fact_batch` transaction/commit/fallback logic.

### 8.3 `_process_entry` (`:660-696`)

Pass the owned session only:

- `:685` -> `await self._process_index_fact(entry, session=session)`
- `:691` -> `await self._process_index_belief(entry, session=session)`

No other line changes (retry/error semantics untouched).

### 8.4 `_process_index_fact` (`:929-978`)

Signature becomes `async def _process_index_fact(self, entry: OutboxEntry, session: AsyncSession | None = None) -> None:`. After `fact_id = entry.record_id` add `owner = await _entry_owner(self, session, "fact", fact_id)`. Replace payload literal at `:955-961` with:

```python
                    vector_payload = {
                        "subject": subject,
                        "predicate": predicate,
                        "object": obj,
                        "source": source,
                        "memory_type": "fact",
                    }
                    if owner is not None:
                        vector_payload["owner"] = owner
                    ok = await self._qdrant.upsert(
                        point_id=point_uuid,
                        vector=vector,
                        payload=vector_payload,
                    )
```

Graph `sync_fact` `:971-978` unchanged.

### 8.5 `_process_index_belief` (`:1017-1062`)

Signature becomes `async def _process_index_belief(self, entry: OutboxEntry, session: AsyncSession | None = None) -> None:`. After `belief_id = entry.record_id` add `owner = await _entry_owner(self, session, "belief", belief_id)`. Replace payload literal at `:1046-1052` with:

```python
                    vector_payload = {
                        "proposition": proposition,
                        "confidence": confidence,
                        "tags": tags,
                        "source": source,
                        "memory_type": "belief",
                    }
                    if owner is not None:
                        vector_payload["owner"] = owner
                    ok = await self._qdrant.upsert(
                        point_id=point_uuid,
                        vector=vector,
                        payload=vector_payload,
                    )
```

No graph sync for belief (unchanged). Decision/skill/graph-only paths unchanged.

## 9. Product delta 6 — `src/memory_server/router/embedding_router.py`

Keep `OWNER_SCOPED_PROJECTION_ERROR` (`:30-32`) verbatim. Insert module helpers after it:

```python
def _owner_scope_filter(owner_scope: str) -> dict[str, Any]:
    return {
        "should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": owner_scope}},
        ]
    }


async def _owner_capable(provider: Any, collection: str) -> bool:
    probe = getattr(provider, "supports_owner_filter", None)
    if not callable(probe):
        return False
    try:
        return bool(await probe(collection))
    except Exception:
        return False
```

- `route` (`:85-135`): replace unconditional guard `:110-111` with
  `if owner_scope is not None and not await _owner_capable(self._vector_provider, self._collection): raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)`
  (runs before empty-query, rules, embed/backend). Change `:131` to
  `results = await self.search(query, top_k=top_k, score_threshold=score_threshold, owner_scope=owner_scope)`.
- `search` (`:137-190`): replace guard `:155-156` with the same capability check before empty-query/embed. After `vector = self._embedder.embed(query)` build:
  ```python
        search_kwargs: dict[str, Any] = {
            "collection": self._collection,
            "vector": vector,
            "limit": top_k,
            "score_threshold": score_threshold,
        }
        if owner_scope is not None:
            search_kwargs["filter_"] = _owner_scope_filter(owner_scope)
  ```
  and call `results = await self._vector_provider.search(**search_kwargs)`. In both `except ProviderSearchError` and `except Exception` branches, first `if owner_scope is not None: raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)` **before** the existing warning/`return []` degradation; `owner_scope is None` path stays exact current behavior.
- `search_outcome` (`:192-221`): replace guard `:196-197` with capability check before `native(...)` (`:199`). Build `search_kwargs` with optional `filter_` exactly as `search`; call provider with it. In the `except Exception` block (`:206-218`) keep the existing authority-code re-raise loop byte-identical first, then before `return SourceOutcome("failed", (), "E_VECTOR_BACKEND")` add `if owner_scope is not None: raise RuntimeError(OWNER_SCOPED_PROJECTION_ERROR)`. Result-length/type validation `:219-221` unchanged. No signature/order change; no `HybridRouter` edit.

Owner-scoped vector filter is pre-cutoff: provider applies `where(..., prefilter=True)` before `limit` (LanceDB `:678-686`), and Qdrant applies `query_filter` before limit; never post-filter and never return `[]` on capability/owner failure.

## 10. Pin edits (allowlisted tests only)

### 10.1 `tests/test_profile_migration.py:513-531`

Change `test_s301_exact_vector_mapping` expected payload to:

```python
    assert mapped.payload == {
        "subject": "Widget", "predicate": "uses", "object": "Caddy",
        "source": "s", "memory_type": "fact", "owner": "~unclassified",
    }
```

Change `test_s301_belief_mapping_has_vector_payload_and_no_graph_projection` key-set assertion to:

```python
    assert set(mapped.payload) == {
        "proposition", "confidence", "tags", "source", "memory_type", "owner",
    }
    assert mapped.payload["owner"] == "~unclassified"
```

No other test_profile_migration edits (fixtures `_s301_records`/`_S305_CANONICAL_TABLES` lack owner/creator_kind and therefore map to sentinel, consistent with verification expectations).

### 10.2 `tests/test_runtime_baseline.py:217-222`

Delete **only** line `218` (`"happy.3.semantic_search": "E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable",`), leaving exactly:

```python
OWNER_SCOPED_PROJECTION_MESSAGES = {
    "happy.4.graph_search": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
    "happy.5.route": "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable",
    "happy.11.graph_search": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
}
```

No fixture/contract edits; `tests/test_mcp_contract_parity.py` needs no edit because `expected_current_mcp_entry` auto-returns the historical rule-match entry when the key is absent. Do not edit runtime-baseline live/fixture comparison helpers; `test_mcp_stdio_call_tool_happy_paths_match_snapshot` stays identified=False and remains green.

### 10.3 `tests/test_lancedb_provider.py:632-646,953-962`

- In `_make_validation_store` schema (`:636-642`) add `pa.field("owner", pa.utf8()),` after `_metadata`.
- In `test_s305_seam_consumes_the_duplicate_id_diagnostic` data table (`:958-962`) add `"owner": pa.array(["~unclassified", "~unclassified"], type=pa.utf8()),`. Do not change payload JSON in that test (missing owner remains valid payload metadata; `validate_collection` requires owner **column** only).

These are the only required test_lancedb_provider pin edits discovered by baseline; no filter/ranking/upsert assertions change.

### 10.4 `tests/gateway/test_rebuild_recovery.py:28-38,64-82,1108`

- Add after PINS (`:38`):

```python
PINS_V4B1_SUCCESSOR = {
    (P, 178, 408): "6e1497b7bf5ba5d1859fcde37403f3734ef8ba42524d6977abfefd36b9dc9e9f",
}
```

- In `test_s20a_frozen_boundaries` replace the final `assert actual == expected, "S20A_FROZEN: byte identity"` (`:82`) with:

```python
    if (path, start, end) in PINS_V4B1_SUCCESSOR:
        assert hashlib.sha256(actual).hexdigest() == PINS_V4B1_SUCCESSOR[(path, start, end)], (
            "S20A_FROZEN: V4B1 owner mapping successor"
        )
    else:
        assert actual == expected, "S20A_FROZEN: byte identity"
```

This preserves the BASE oracle digest at `:29` (`3fb6caf0...`), still proves the BASE span bytes, and pins the one approved V4B1 successor block (exact map replacement in §5; no other change inside `is_eligible`..`expected_projection`). If the implementation produces any other bytes in that span, STOP and align to §5 rather than editing the digest.
- At `:1108` change schema set to `{"id", "vector", "_metadata", "owner"}`. All other assertions unchanged; `staged["rows"]`/live comparison already carries the owner column produced by `_owned_stage`.

### 10.5 `tests/gateway/test_online_rebuild.py:1059-1062`

In the `vector-shape` synthetic schema only, add `("owner", pa.string())`:

```python
                    schema = pa.schema([("id", pa.string()), ("vector", pa.list_(pa.float32(), dimension - 1)),
                                        ("_metadata", pa.string()), ("owner", pa.string())])
```

`rows` already contains `owner` from the real stage; dimension stays `dimension - 1` so the case still fails closed with `E_VECTOR_BACKEND`. No other online_rebuild assertion changes; target-selective test derives payload equality from `map_projection_record` and therefore expects owner automatically.

### 10.6 Expected-no-edit pins

`tests/test_qdrant_provider.py`, `tests/test_outbox.py`, `tests/test_v4_entrypoint_eligibility.py`, `tests/test_mcp_contract_parity.py` remain byte-unchanged unless a gate failure proves an exact old payload/schema pin; any such edit must be recorded with exact line and only the payload/schema delta (no behavior test weakening). `tests/test_profile_migration.py` s301 edits only.

## 11. New test file `tests/test_v4b_projection_ownership.py` (exact nodes)

Create with exactly these 7 node names and helper code:

```python
"""V4B1: vector projection ownership and owner-scoped semantic_search."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_DNS, uuid4, uuid5

import pytest


def _fact_payload(**overrides):
    payload = {
        "subject": "S", "predicate": "P", "object": "O", "source": "s",
        "memory_type": "fact",
    }
    payload.update(overrides)
    return payload
```

```python
def test_v4b_projection_owner_mapping_table():
    from memory_server.projection_rebuild import (
        CanonicalProjectionRecord, MappedProjection, map_projection_record,
    )
    from storage.outbox import projection_owner_value

    cases = [
        (None, "legacy_label", "all"),
        ("direct:desk-a", "known_identity", "direct:desk-a"),
        (None, "unclassified", "~unclassified"),
        (None, "known_identity", "~unclassified"),
        ("all", "known_identity", "~unclassified"),
        ("", "known_identity", "~unclassified"),
        ("direct:~bad", "known_identity", "~unclassified"),
    ]
    for owner, creator_kind, expected in cases:
        assert projection_owner_value(owner, creator_kind) == expected

    fact = CanonicalProjectionRecord("fact", "f1", "index_fact", {
        "subject": "Widget", "predicate": "uses", "object": "Caddy", "source": "src",
        "lifecycle_state": "active", "owner": "direct:desk-a", "creator_kind": "known_identity",
    })
    mapped = map_projection_record(fact)
    assert mapped.vector_text == "Widget uses Caddy"
    assert mapped.point_id == str(uuid5(NAMESPACE_DNS, "fact:f1"))
    assert mapped.payload == {
        "subject": "Widget", "predicate": "uses", "object": "Caddy", "source": "src",
        "memory_type": "fact", "owner": "direct:desk-a",
    }

    belief = CanonicalProjectionRecord("belief", "b1", "index_belief", {
        "proposition": "Sky is blue", "confidence": 0.8, "tags": ["color", "sky"],
        "source": "observation", "lifecycle_state": "active",
        "owner": None, "creator_kind": "legacy_label",
    })
    bmapped = map_projection_record(belief)
    assert bmapped.payload == {
        "proposition": "Sky is blue", "confidence": 0.8, "tags": ["color", "sky"],
        "source": "observation", "memory_type": "belief", "owner": "all",
    }
    for record_type, operation in (("decision", "index_decision"), ("skill", "index_skill")):
        record = CanonicalProjectionRecord(record_type, "x1", operation, {"lifecycle_state": "active"})
        assert map_projection_record(record) == MappedProjection()


@pytest.mark.asyncio
async def test_v4b_lancedb_v2_schema_filter_pre_cutoff_and_legacy_error(tmp_path):
    import lancedb
    import pyarrow as pa

    from memory_server.providers.exceptions import ProviderWriteError
    from memory_server.providers.lancedb_provider import LanceDBProvider

    provider = LanceDBProvider(db_path=str(tmp_path / "v2"), table="memories", vector_size=2)
    try:
        await provider._get_db()
        table = await provider._get_table()
        assert table.schema.names == ["id", "vector", "_metadata", "owner"]
        assert await provider.supports_owner_filter() is True
        points = [
            {"id": "distractor-b-1", "vector": [1.0, 0.0], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "distractor-b-2", "vector": [0.99, 0.01], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "caller-a", "vector": [0.8, 0.6], "payload": _fact_payload(owner="direct:desk-a")},
            {"id": "common", "vector": [0.7, 0.7], "payload": _fact_payload(owner="all")},
        ]
        assert await provider.upsert_batch(points)
        filt = {"should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": "direct:desk-a"}},
        ]}
        top1 = await provider.search(vector=[1.0, 0.0], limit=1, filter_=filt)
        assert [r["id"] for r in top1] == ["caller-a"]
        assert "owner" not in top1[0]["payload"]
        scoped = await provider.search(vector=[1.0, 0.0], limit=10, filter_=filt)
        assert {r["id"] for r in scoped} == {"caller-a", "common"}
        assert all("owner" not in r["payload"] for r in scoped)
        unscoped = await provider.search(vector=[1.0, 0.0], limit=10)
        assert {r["id"] for r in unscoped} == {
            "distractor-b-1", "distractor-b-2", "caller-a", "common",
        }
        assert all("owner" not in r["payload"] for r in unscoped)
        assert await provider.upsert(
            point_id="extra", vector=[0.5, 0.5], payload=_fact_payload(),
        )
        scrolled = await provider.scroll(limit=10)
        assert all("owner" not in row["payload"] for row in scrolled)
    finally:
        await provider.close()

    legacy_dir = tmp_path / "legacy"
    db = lancedb.connect(str(legacy_dir))
    db.create_table("memories", schema=pa.schema([
        pa.field("id", pa.utf8()),
        pa.field("vector", pa.list_(pa.float32(), 2)),
        pa.field("_metadata", pa.utf8()),
    ]))
    legacy = LanceDBProvider(db_path=str(legacy_dir), table="memories", vector_size=2)
    try:
        assert await legacy.supports_owner_filter() is False
        with pytest.raises(ProviderWriteError, match="owner schema"):
            await legacy.upsert(
                point_id="x", vector=[1.0, 0.0], payload=_fact_payload(owner="all"),
            )
        with pytest.raises(ProviderWriteError, match="owner schema"):
            await legacy.upsert_batch([
                {"id": "x", "vector": [1.0, 0.0], "payload": _fact_payload(owner="all")},
            ])
    finally:
        await legacy.close()
```

```python
@pytest.mark.asyncio
async def test_v4b_semantic_search_identified_precutoff_and_legacy_projection(tmp_path, monkeypatch):
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.lancedb_provider import LanceDBProvider
    from memory_server.router.embedding_router import (
        EmbeddingRouter, OWNER_SCOPED_PROJECTION_ERROR,
    )
    from memory_server.router.rules import RoutingRule, RoutingRuleSet
    from memory_server.transports import mcp_stdio

    class Embedder:
        def __init__(self):
            self.queries = []

        def embed(self, query):
            self.queries.append(query)
            return [1.0, 0.0]

    class Handle:
        def __init__(self, value):
            self._value = value

        async def result(self):
            return self._value

    async def native(function, *args, kind):
        return Handle(function(*args))

    provider = LanceDBProvider(db_path=str(tmp_path / "lanes"), table="memories", vector_size=2)
    try:
        await provider.upsert_batch([
            {"id": "distractor-b", "vector": [1.0, 0.0], "payload": _fact_payload(owner="direct:desk-b")},
            {"id": "caller-a", "vector": [0.8, 0.6], "payload": _fact_payload(owner="direct:desk-a")},
            {"id": "common", "vector": [0.7, 0.7], "payload": _fact_payload(owner="all")},
            {"id": "unclassified", "vector": [0.75, 0.66], "payload": _fact_payload(owner="~unclassified")},
        ])
        rules = RoutingRuleSet()
        rules.add(RoutingRule(name="port_query", keywords=["port"], route="sql", priority=1))
        embedder = Embedder()
        router = EmbeddingRouter(
            vector_provider=provider, embedder=embedder, rules=rules, collection="memories",
        )

        scoped_rule = await router.route("which port", top_k=1, owner_scope="direct:desk-a")
        assert scoped_rule == {
            "rule_match": {"route": "sql", "rule_name": "port_query", "matched_keyword": "port"},
        }
        assert embedder.queries == []
        scoped_semantic = await router.search("v4b", top_k=1, owner_scope="direct:desk-a")
        assert [r["id"] for r in scoped_semantic] == ["caller-a"]
        assert "owner" not in scoped_semantic[0]["payload"]
        assert embedder.queries == ["v4b"]
        scoped_route = await router.route("v4b", top_k=10, owner_scope="direct:desk-a")
        assert {r["id"] for r in scoped_route["semantic_results"]} == {"caller-a", "common"}
        assert scoped_route["total"] == 2
        outcome = await router.search_outcome(
            "v4b", top_k=10, score_threshold=0.0, native=native, owner_scope="direct:desk-a",
        )
        assert outcome.state == "ok"
        assert {row["id"] for row in outcome.results} == {"caller-a", "common"}
        assert all("owner" not in row["payload"] for row in outcome.results)
        unscoped = await router.search("v4b", top_k=10, owner_scope=None)
        assert {r["id"] for r in unscoped} == {
            "distractor-b", "caller-a", "common", "unclassified",
        }

        calls = []

        class Uncapable:
            async def search(self, **kwargs):
                calls.append("search")
                raise AssertionError("backend called")

        class ExplodingRules:
            def evaluate(self, query):
                calls.append("rules")
                raise AssertionError("rules called")

        class ExplodingEmbedder:
            def embed(self, query):
                calls.append("embed")
                raise AssertionError("embed called")

        bad = EmbeddingRouter(
            vector_provider=Uncapable(), embedder=ExplodingEmbedder(), rules=ExplodingRules(),
        )
        for call in (
            lambda: bad.route("v4b", owner_scope="direct:desk-a"),
            lambda: bad.search("v4b", owner_scope="direct:desk-a"),
            lambda: bad.search_outcome(
                "v4b", top_k=3, score_threshold=0.0, native=native, owner_scope="direct:desk-a",
            ),
        ):
            with pytest.raises(RuntimeError) as caught:
                await call()
            assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
        assert calls == []

        class Runtime:
            def admit(self):
                return "token"

            def release_admitted(self, token):
                assert token == "token"

        composition = SimpleNamespace(runtime=Runtime(), app=SimpleNamespace())

        async def get_provider():
            return object()

        async def load_retired(_provider):
            return set()

        async def get_router():
            return router

        async def bad_router():
            return bad

        monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
        monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
        monkeypatch.setattr(mcp_stdio, "load_retired", load_retired)
        monkeypatch.setattr(mcp_stdio, "_get_router", get_router)
        identity = DirectCallerIdentity("direct:desk-a")
        token = mcp_stdio._request_identity.set(identity)
        try:
            tool_payload = json.loads(await mcp_stdio.semantic_search_tool(query="v4b", top_k=10))
        finally:
            mcp_stdio._request_identity.reset(token)
        assert {row["id"] for row in tool_payload["semantic_results"]} == {"caller-a", "common"}
        assert tool_payload["total"] == 2
        assert all("owner" not in row["payload"] for row in tool_payload["semantic_results"])

        monkeypatch.setattr(mcp_stdio, "_get_router", bad_router)
        token = mcp_stdio._request_identity.set(identity)
        try:
            tool_error = json.loads(await mcp_stdio.semantic_search_tool(query="v4b"))
        finally:
            mcp_stdio._request_identity.reset(token)
        assert tool_error == {
            "error": "E_PROJECTION_UNAVAILABLE",
            "message": OWNER_SCOPED_PROJECTION_ERROR,
            "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
        }
    finally:
        await provider.close()
```

```python
@pytest.mark.asyncio
async def test_v4b_outbox_worker_stamps_current_owner(tmp_path):
    from sqlalchemy import text

    from memory_server.providers.embedding_provider import MockEmbeddingProvider
    import storage.models  # noqa: F401  register canonical tables with Base.metadata
    from storage.outbox import OutboxRepository
    from storage.outbox_worker import OutboxWorker

    class CaptureQdrant:
        def __init__(self):
            self.upserts = []
            self.batches = []

        async def upsert(self, **kwargs):
            self.upserts.append((kwargs["point_id"], dict(kwargs["payload"])))
            return True

        async def upsert_batch(self, points):
            self.batches.append([(p["id"], dict(p["payload"])) for p in points])
            return True

    qdrant = CaptureQdrant()
    worker = OutboxWorker(
        db_url=f"sqlite+aiosqlite:///{tmp_path / 'outbox-v4b.db'}",
        qdrant=qdrant,
        embedder=MockEmbeddingProvider(vector_size=4),
        graph_router=None,
        max_retries=1,
        fact_batch_chunk_size=32,
    )
    await worker.initialize()
    try:
        fact_sql = (
            "INSERT INTO facts (id, subject, predicate, object, dedup_key, confidence, source, "
            "creator, created_at, updated_at, verification_status, lifecycle_state, version, "
            "owner, creator_kind) VALUES (:id, 'S', 'P', 'O', :id, 1.0, 'test', 'system', "
            "'2026-01-01 00:00:00.000000', '2026-01-01 00:00:00.000000', 'verified', 'active', "
            "'0.1.0', :owner, :kind)"
        )
        belief_sql = (
            "INSERT INTO beliefs (id, proposition, confidence, source, creator, source_ids, tags, "
            "created_at, updated_at, last_reinforced_at, version, verification_status, "
            "lifecycle_state, owner, creator_kind) VALUES (:id, 'B', 0.8, 'test', 'system', "
            "'[]', '[]', '2026-01-01 00:00:00.000000', '2026-01-01 00:00:00.000000', "
            "'2026-01-01 00:00:00.000000', 1, 'verified', 'active', :owner, :kind)"
        )
        async with worker._session_factory() as session:
            for rid, owner, kind in (
                ("f-common", None, "legacy_label"),
                ("f-a", "direct:desk-a", "known_identity"),
                ("f-unclassified", None, "unclassified"),
            ):
                await session.execute(text(fact_sql), {"id": rid, "owner": owner, "kind": kind})
            for rid, owner, kind in (
                ("b-common", None, "legacy_label"),
                ("b-a", "direct:desk-a", "known_identity"),
            ):
                await session.execute(text(belief_sql), {"id": rid, "owner": owner, "kind": kind})
            await session.commit()

        async with worker._session_factory() as session:
            repo = OutboxRepository(session)
            for rid, subj in (
                ("f-common", "S1"), ("f-a", "S2"), ("f-unclassified", "S3"), ("f-missing", "S4"),
            ):
                await repo.add_entry(
                    "fact", rid, "index_fact",
                    {"subject": subj, "predicate": "P", "object": "O", "source": "src"},
                )
            for rid, prop in (
                ("b-common", "B1"), ("b-a", "B2"), ("b-missing", "B3"),
            ):
                await repo.add_entry(
                    "belief", rid, "index_belief",
                    {"proposition": prop, "confidence": 0.5, "tags": []},
                )
            await session.commit()

        assert await worker.process_all_pending() == {"processed": 7, "failed": 0}
        by_subject = {
            payload["subject"]: payload for _, payload in qdrant.upserts
            if "subject" in payload
        }
        by_prop = {
            payload["proposition"]: payload for _, payload in qdrant.upserts
            if "proposition" in payload
        }
        assert by_subject["S1"]["owner"] == "all"
        assert by_subject["S2"]["owner"] == "direct:desk-a"
        assert by_subject["S3"]["owner"] == "~unclassified"
        assert "owner" not in by_subject["S4"]
        assert by_prop["B1"]["owner"] == "all"
        assert by_prop["B2"]["owner"] == "direct:desk-a"
        assert "owner" not in by_prop["B3"]
        assert set(by_subject["S1"]) == set(_fact_payload()) | {"owner"}
        assert set(by_subject["S4"]) == set(_fact_payload())

        async with worker._session_factory() as session:
            originals = (await session.execute(text("SELECT payload_json FROM outbox_entries"))).scalars().all()
        assert all("owner" not in json.loads(raw) for raw in originals)

        qdrant.upserts.clear()
        qdrant.batches.clear()
        async with worker._session_factory() as session:
            repo = OutboxRepository(session)
            for rid, subj in (
                ("f-a", "Batch-A"), ("f-common", "Batch-C"), ("f-missing", "Batch-M"),
            ):
                await repo.add_entry(
                    "fact", rid, "index_fact",
                    {"subject": subj, "predicate": "P", "object": "O", "source": "src"},
                )
            await session.commit()
        assert await worker._poll_once() == 3
        assert len(qdrant.batches) == 1
        batch_by_subject = {payload["subject"]: payload for _, payload in qdrant.batches[0]}
        assert batch_by_subject["Batch-A"]["owner"] == "direct:desk-a"
        assert batch_by_subject["Batch-C"]["owner"] == "all"
        assert "owner" not in batch_by_subject["Batch-M"]
    finally:
        await worker.close()
```

```python
def _write_v4b_snapshot(path: Path) -> None:
    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE alembic_version (version_num TEXT);
        CREATE TABLE facts (id TEXT PRIMARY KEY, subject TEXT, predicate TEXT, object TEXT,
            source TEXT, lifecycle_state TEXT, owner TEXT, creator_kind TEXT);
        CREATE TABLE beliefs (id TEXT PRIMARY KEY, proposition TEXT, confidence REAL,
            source TEXT, tags TEXT, lifecycle_state TEXT, owner TEXT, creator_kind TEXT);
        CREATE TABLE decisions (id TEXT PRIMARY KEY, choice TEXT, reason TEXT, context TEXT,
            lifecycle_state TEXT);
        CREATE TABLE skills (id TEXT PRIMARY KEY, purpose TEXT, steps TEXT, lifecycle_state TEXT);
        CREATE TABLE outbox_entries (id TEXT PRIMARY KEY, status TEXT, created_at TEXT);
        INSERT INTO alembic_version VALUES ('0012');
        INSERT INTO facts VALUES ('f1', 'Widget', 'uses', 'Caddy', 's', 'active', 'direct:desk-a', 'known_identity');
        INSERT INTO facts VALUES ('f2', 'Common', 'uses', 'Thing', 's', 'active', NULL, 'legacy_label');
        INSERT INTO beliefs VALUES ('b1', 'Sky is blue', 0.8, 's', '["tag"]', 'active', NULL, 'legacy_label');
        INSERT INTO outbox_entries VALUES ('o1', 'pending', '2026-01-01T00:00:00Z');
    """)
    connection.commit()
    connection.close()


@pytest.mark.asyncio
async def test_v4b_rebuild_stage_writes_owner_schema_and_payload(tmp_path):
    import lancedb
    import pyarrow as pa

    from memory_server import projection_rebuild
    from memory_server.projection_rebuild import map_projection_record
    from memory_server.providers.lancedb_provider import LanceDBProvider

    db_path = tmp_path / "snapshot.db"
    _write_v4b_snapshot(db_path)
    url = f"sqlite+aiosqlite:///{db_path}"
    records = [
        record async for record in projection_rebuild.iter_canonical_projection_records(url, batch_size=2)
    ]

    class Embedder:
        def embed_batch(self, texts):
            return [[1.0, 0.0] for _ in texts]

    staged = tmp_path / "staged"
    staged.mkdir()
    vector_path = staged / "lancedb"
    graph_path = staged / "graph.json"
    await projection_rebuild.rebuild_projections(
        url,
        staging_vector_path=vector_path,
        staging_graph_path=graph_path,
        embedder=Embedder(),
        vector_size=2,
        batch_size=2,
        embedding_plan_digest=projection_rebuild.embedding_plan_digest(records),
    )
    table = lancedb.connect(str(vector_path)).open_table("memories")
    assert table.schema.names == ["id", "vector", "_metadata", "owner"]
    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    for record in records:
        if record.record_type not in {"fact", "belief"}:
            continue
        mapped = map_projection_record(record)
        assert json.loads(rows[mapped.point_id]["_metadata"]) == dict(mapped.payload)
        assert rows[mapped.point_id]["owner"] == mapped.payload["owner"]
    assert rows[str(uuid5(NAMESPACE_DNS, "fact:f1"))]["owner"] == "direct:desk-a"
    assert rows[str(uuid5(NAMESPACE_DNS, "fact:f2"))]["owner"] == "all"

    owned_root = tmp_path / "owned"
    owned_root.mkdir()
    projection_rebuild._owned_stage(
        owned_root, records, frozenset({"vector"}), Embedder(), 2, time.monotonic() + 30,
    )
    owned_table = lancedb.connect(str(owned_root / "vector")).open_table("memories")
    assert owned_table.schema.names == ["id", "vector", "_metadata", "owner"]
    owned_rows = {row["id"]: row for row in owned_table.to_arrow().to_pylist()}
    assert all(
        row["owner"] == json.loads(row["_metadata"])["owner"] for row in owned_rows.values()
    )
    assert projection_rebuild._owned_vector_read(
        owned_root / "vector", records, 2, time.monotonic() + 30,
    ) > 0

    legacy_dir = tmp_path / "legacy"
    (legacy_dir / "vector").mkdir(parents=True)
    lancedb.connect(str(legacy_dir / "vector")).create_table("memories", schema=pa.schema([
        ("id", pa.string()), ("vector", pa.list_(pa.float32(), 2)), ("_metadata", pa.string()),
    ]))
    with pytest.raises(projection_rebuild.MaintenanceError) as caught:
        projection_rebuild._owned_vector_read(
            legacy_dir / "vector", records, 2, time.monotonic() + 30,
        )
    assert caught.value.code == "E_VECTOR_BACKEND"
    legacy_provider = LanceDBProvider(db_path=str(legacy_dir), table="memories", vector_size=2)
    try:
        assert await legacy_provider.supports_owner_filter() is False
    finally:
        await legacy_provider.close()


@pytest.mark.asyncio
async def test_v4b_qdrant_owner_capability_and_filter_or_fail_closed():
    pytest.importorskip("qdrant_client")
    from qdrant_client.http import models as qmodels

    from memory_server.providers.qdrant_provider import QdrantProvider
    from memory_server.router.embedding_router import (
        EmbeddingRouter, OWNER_SCOPED_PROJECTION_ERROR,
    )

    provider = QdrantProvider(location=":memory:", prefer_grpc=False, vector_size=4)
    try:
        assert await provider.supports_owner_filter("memories") is True
        assert await provider.create_collection("v4b_owner") is True
        assert await provider.supports_owner_filter("v4b_owner") is True
        assert await provider.supports_owner_filter("missing_collection") is False
        points = [
            {
                "id": str(uuid4()), "vector": [1.0, 0.0, 0.0, 0.0],
                "payload": _fact_payload(subject="other", owner="direct:desk-b"),
            },
            {
                "id": str(uuid4()), "vector": [0.8, 0.6, 0.0, 0.0],
                "payload": _fact_payload(subject="caller", owner="direct:desk-a"),
            },
            {
                "id": str(uuid4()), "vector": [0.7, 0.7, 0.0, 0.0],
                "payload": _fact_payload(subject="common", owner="all"),
            },
            {
                "id": str(uuid4()), "vector": [0.9, 0.1, 0.0, 0.0],
                "payload": _fact_payload(subject="unclassified", owner="~unclassified"),
            },
        ]
        assert await provider.upsert_batch(points, collection="v4b_owner")
        filt = {"should": [
            {"key": "owner", "match": {"value": "all"}},
            {"key": "owner", "match": {"value": "direct:desk-a"}},
        ]}
        results = await provider.search(
            collection="v4b_owner", vector=[1.0, 0.0, 0.0, 0.0], limit=10, filter_=filt,
        )
        assert {row["payload"]["subject"] for row in results} == {"caller", "common"}
        assert all("owner" not in row["payload"] for row in results)
        scrolled = await provider.scroll(collection="v4b_owner", limit=10)
        assert all("owner" not in row["payload"] for row in scrolled)

        provider._client.create_collection(
            "v4b_legacy",
            vectors_config=qmodels.VectorParams(size=4, distance=qmodels.Distance.COSINE),
        )
        assert await provider.supports_owner_filter("v4b_legacy") is False

        class Embedder:
            def embed(self, query):
                return [1.0, 0.0, 0.0, 0.0]

        router = EmbeddingRouter(
            vector_provider=provider, embedder=Embedder(), collection="v4b_legacy",
        )
        with pytest.raises(RuntimeError) as caught:
            await router.search("v4b", owner_scope="direct:desk-a")
        assert str(caught.value) == OWNER_SCOPED_PROJECTION_ERROR
    finally:
        await provider.close()
```

```python
def _sha256(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.asyncio
async def test_v4b_deferred_surfaces_and_head_0012_unchanged(monkeypatch):
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.native import schema_v1
    from memory_server.providers.graph_provider import SimpleGraph
    from memory_server.router.hybrid_router import HybridRouter
    from memory_server.transports import mcp_stdio

    root = Path(__file__).resolve().parents[1]
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})
    assert ScriptDirectory.from_config(Config(str(root / "alembic.ini"))).get_heads() == ["0012"]
    assert sorted(path.name for path in (root / "alembic/versions").glob("*.py"))[-1] == (
        "0012_pending_conflicts.py"
    )
    assert not any((root / "alembic/versions").glob("0013*.py"))
    assert _sha256(root / "tests/fixtures/runtime_contracts.json") == (
        "2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b"
    )
    for name, expected in (
        ("route.schema.json", "7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508"),
        ("semantic_search.schema.json", "c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc"),
        ("graph_search.schema.json", "afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86"),
    ):
        assert _sha256(root / "contracts" / name) == expected
    assert schema_v1.schema_hash() == (
        "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    )
    artifact = root / "plugin-dist" / "memory_server_proxy"
    assert _sha256(artifact / "schema_v1.json") == (
        "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d"
    )
    assert _sha256(artifact / "system_prompt.txt") == (
        "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539"
    )

    class Rules:
        def evaluate(self, query):
            raise AssertionError("rules called")

    class Embedder:
        def embed(self, query):
            raise AssertionError("embed called")

    class Vector:
        async def search(self, **kwargs):
            raise AssertionError("vector called")

    hybrid = HybridRouter(
        vector_provider=Vector(), embedder=Embedder(), rules=Rules(), graph=SimpleGraph(),
    )
    with pytest.raises(RuntimeError) as caught:
        await hybrid.route("v4b", top_k=3, owner_scope="direct:desk-a")
    assert str(caught.value) == "E_PROJECTION_UNAVAILABLE: owner-scoped hybrid projection unavailable"

    class Runtime:
        def admit(self):
            return "token"

        def release_admitted(self, token):
            pass

    monkeypatch.setattr(
        mcp_stdio, "_runtime_or_raise",
        lambda: SimpleNamespace(runtime=Runtime(), app=None),
    )
    token = mcp_stdio._request_identity.set(DirectCallerIdentity("direct:desk-a"))
    try:
        payload = json.loads(await mcp_stdio.graph_search_tool(query="v4b"))
    finally:
        mcp_stdio._request_identity.reset(token)
    assert payload == {
        "error": "E_PROJECTION_UNAVAILABLE",
        "message": "E_PROJECTION_UNAVAILABLE: owner-scoped graph projection unavailable",
        "hint": mcp_stdio.PROJECTION_MIGRATION_HINT,
    }
```

## 12. Frozen-source pin — RESOLVED by PLAN delta (17th path)

`tests/gateway/test_relation_versions.py:3060-3114` (`test_relation_b_counts_and_frozen_boundaries`) pins the AST dump of `storage/outbox_worker.py` functions: lines `:3080-3090` list `"_blocking", "_provider_write_error", "_process_index_fact", "_process_index_decision", "_process_index_skill", "_process_index_belief", "_poll_once", "_process_entry"` and assert `ast.dump(node, include_attributes=False)` equals `git show 009a38fccf805c11508920b2111a5c24e51341f6:storage/outbox_worker.py` (`:3103-3114`). The V4B1-required deltas in §8 necessarily change the AST of `_process_index_fact`, `_process_index_belief`, and `_process_entry`, so that node will fail if run unmodified. Resolution (17th path, PLAN delta applied): edit `tests/gateway/test_relation_versions.py` only inside `test_relation_b_counts_and_frozen_boundaries`: drop `_process_index_fact`, `_process_index_belief`, `_process_entry` from the `storage/outbox_worker.py` frozen names tuple; keep `_blocking`, `_provider_write_error`, `_process_index_decision`, `_process_index_skill`, `_poll_once` and the `graph_provider.py` list frozen; nothing else in the file. The node is added to gate group (b).

## 13. Gates, runner commands, caps and STOP list

Run only after frozen DETAIL APPROVE and on the same revision, from `/home/shtorm/projects/cmms-owner-tags-candidate`, isolated scratch `/home/shtorm/.hermes/cache/scratch/v4b-run-<group>`; no live CMMS/no installs/no push/deploy/commit. Runner template (`env -i`):

```bash
SCRATCH=/home/shtorm/.hermes/cache/scratch/v4b-run
mkdir -p "$SCRATCH"/{home,tmp,cache,basetemp}
env -i HOME="$SCRATCH/home" TMPDIR="$SCRATCH/tmp" XDG_CACHE_HOME="$SCRATCH/cache" PATH=/usr/bin:/bin \
  PYTHONPATH="$PWD/src:$PWD" PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
  /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin \
  -p no:cacheprovider --basetemp="$SCRATCH/basetemp" <argv...>
```

Groups (record argv/cwd/exit/HEAD/tree/log hashes; baseline failures separately):
- (a) `tests/test_v4b_projection_ownership.py`
- (b) `tests/test_v4_entrypoint_eligibility.py tests/test_lancedb_provider.py tests/test_qdrant_provider.py tests/test_outbox.py tests/test_router.py tests/test_router_integration.py tests/test_hybrid_router.py tests/test_application_retrieval.py tests/test_retrieval_filter.py tests/gateway/test_relation_versions.py::test_relation_b_counts_and_frozen_boundaries`
- (c) `tests/test_profile_migration.py tests/test_pr3_migration_graph.py tests/test_migration_decision_context.py tests/test_native_schema_contract.py tests/test_v1_owner_identity.py tests/test_v2c_owner_retrieval.py tests/test_v3_canonical_tags.py tests/test_v5_pending_conflicts.py` (expect pre-existing s304 remote/openai failure if no openai; record as BASE)
- (d) `tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/gateway/test_rebuild_recovery.py tests/gateway/test_online_rebuild.py tests/test_get_context.py tests/gateway/test_context_equivalence.py tests/gateway/test_http_retrieval.py` (C00 oracle absence = EVIDENCE_GAP for skipped oracle comparisons; live no-client-id fixture errors record as BASE)
- (e) `tests/test_cmms_series_review_gates.py` only to confirm existing BASE f1 pair remains.

Also run `ruff check` on the 6 changed product files plus new/changed tests; `git diff --check`; `gitleaks dir --no-banner --redact .` if binary present (absence = evidence gap; triage any pre-existing canary finding separately). Then independent cross-provider code review (`opencode-go / glm-5.3`) on exact frozen diff/HEAD; no push/merge/deploy/live CMMS.

**Numeric caps:** 17 editable paths, <=1200 net product+test LOC, <=8 active-work hours; no new dependency; migration head `0012`; no commit by IMPL. **STOP conditions (hard):** any migration/head != `0012`; graph/`HybridRouter`/route/`get_context`/`retrieval_candidates`/gateway/native/proxy/contract edit; Qdrant marker unavailable without owner narrowing (here resolved by §1 probe; if a future env behaves differently STOP); identified vector path returns other-owner/unscoped rows, silently drops legacy common rows, includes `owner` in response payload, or capability error swallowed as `[]`; `_owned_vector_read` strict path accepts old 3-column schema; test edits outside the 17-path allowlist; cap/path/time breach; live CMMS touched. V4B2 remains deferred (graph ownership/traversal, route/graph_search, get_context secondary lanes, gateway identity/remote_beliefs tags, native/proxy).
