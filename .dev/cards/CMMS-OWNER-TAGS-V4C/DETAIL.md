# CMMS-OWNER-TAGS-V4C — S2 DETAIL (close remaining unscoped gateway reads; S10 fail-closed)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `e83b2e391dc5c0e064eca96bc45521d166b28e32`, root tree `71cf7265744ec52f1924054d7778ef4a8460acf0` (V3B product `e84ae29`; V4B2b product `d9f463c`; V4B2a `2036ca54`; V4B1 `580162cd`). Frozen card inputs verified at HEAD by SHA-256: `SPEC.md` `51e5f475864431ab0c69b316fc32ce2b1233e6d6dc19604c55ca04e0bf8cc3a1`; `PLAN.md` `d1fc2ef93294905992ce45c96e4e70c0e67c0224074e19d69c6e8fe9aca58530`; `ORCHESTRATION_PLAN.md` `c3716423a128380a393b2dd38958a0c3bf523d972ffc8701f44ac1010f1bf3fd`. PLAN independently APPROVED by `opencode-go / glm-5.3`. This file is **DETAIL only, not IMPL authorization**: no product/test/contract/migration edits and no commits here. Only `.dev/cards/CMMS-OWNER-TAGS-V4C/DETAIL.md` is authored; unrelated untracked `.dev/cards/CMMS-OWNER-TAGS-V7/` must not be touched.

**Route.** IMPL `opencode-go / deepseek-v4.1-flash` on frozen DETAIL + approved PLAN; independent reviewer `opencode-go / glm-5.3` (verify observed provider/model; no fallback). **Caps (PLAN): 28 paths max, ≤3000 net product+test LOC, ≤12 active-work hours** (reviews/waits excluded). **Migration: none; head `0013`** (`src/memory_server/profile_migration.py:374`). No dependency additions, no live CMMS, no push/merge/deploy/install. Risk S2.

**Mandatory pre-IMPL amendment (discovered by DETAIL census; do not silently widen).** `tests/gateway/test_projection_drift.py:87-112` (`test_s10_http_drift_does_not_write`) imports `diagnostic_http` from `tests/gateway/test_http_diagnostics.py` and expects five S10 HTTP routes to return 200 plus 8 terminal audit rows. Under contracted S10 refusal those valid requests necessarily return 503 before audit/storage, so this unlisted test becomes red. PLAN's enumerated allowlist is 14 product + 12 test = 26 paths (PLAN heading says "Tests (13)" and cap is 27), so the exact amendment is: add `tests/gateway/test_projection_drift.py` as the 13th test path (27th total) and update **only** `test_s10_http_drift_does_not_write` per §6.12. Amendment applied to the PLAN allowlist (13th test path, 27 total, cap unchanged); the amendment is part of the frozen contract.

## 1. Environment, runner, pinned baseline

Runner for every probe/gate (create scratch dirs first; missing dirs cause LanceDB/outbox false errors):

```sh
SCRATCH=/home/shtorm/.hermes/cache/scratch/v4c
mkdir -p "$SCRATCH"/{home,tmp,cache,basetemp}
cd /home/shtorm/projects/cmms-owner-tags-candidate
env -i HOME="$SCRATCH/home" TMPDIR="$SCRATCH/tmp" XDG_CACHE_HOME="$SCRATCH/cache" \
  PATH=/usr/bin:/bin PYTHONPATH=$PWD/src:$PWD PYTHONDONTWRITEBYTECODE=1 \
  PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q \
  -p pytest_asyncio.plugin -p no:cacheprovider --basetemp="$SCRATCH/basetemp" <paths>
```

- Interpreter `/home/shtorm/memory-server/.venv/bin/python` (Python 3.14.7); `pyproject.toml:64` `asyncio_mode="auto"`; `ruff` at `/home/shtorm/.local/bin/ruff`, `gitleaks` at `/home/shtorm/.local/bin/gitleaks`.
- Baseline probe at HEAD (recorded, not new PASS): `env ... pytest -q tests/gateway/test_memory_reads.py::test_t1_t14_all_gets_whole_null_and_live_reveal tests/gateway/test_graph_reads.py::test_relation_tuple_id_roundtrip_stable tests/gateway/test_http_lifecycle.py::test_transition_fact_persists_result_and_one_atomic_effect tests/gateway/test_http_diagnostics.py::test_s10_tcp_publication` -> **11 passed, 52 warnings in 6.07s**.
- Current `gateway_paths` tree SHA at HEAD = `43fe186ce57369584cccfa0ceebe63da88593d1142d7f16235f5a838566ac401` (computed exactly as `tests/test_v4b2_graph_ownership.py:1314-1322,1451-1460`). It includes only 4 `remote_*.py` files under globs (`remote_beliefs.py`, `remote_ingestion.py`, `remote_lifecycle.py`, `remote_relations.py`); V4C edits 3 of them (`remote_ingestion.py` unchanged) and no `gateway_*.py`, `gateway_contracts/*.py`, `native/*.py`, `plugins/**/*.py`, so only that literal changes after IMPL (see §8).
- Verified SHA-256 at HEAD (drift before IMPL = STOP/amend):
  - product allowlisted: `src/memory_server/providers/sqlite_provider.py` `46ad287c94d52c6a858b04cac89e0d834517f4359613346b53d1a7d6f64f93cf`; `src/memory_server/application/owner_identity.py` `405ae62f5b265b4fdf2093f4d63428b076c87e68b7dda1e501dde8ba728c5bc9` (unchanged); `memory_read_service.py` `5ac7a3871fed23d2b8c8ce09ab966baa929c0a6500666d5fba4f726f81b4d0aa`; `remote_beliefs.py` `bf8011665c63c23e38ddf05ad8b11054bd3a15dddb1fed98c0f66c1ba201375d`; `remote_lifecycle.py` `35d55787bad30ede15719da763c3c3b55adef4c684f966ead1a19ebd4d34cc01`; `application/lifecycle_service.py` `35d85a8d93cdd23f334b7e7c0605f7d298be6cb69480c2f032407d305a322f2e`; `services/lifecycle_service.py` `12a0cf6220e4b297430d09372d0389a277691497f017c3a160d0e8cc90c35ba6`; `remote_relations.py` `6dcca7329a623d540f70bdd3156c8adcde88fcb809b2cb23bf9b61698aeab8b0`; `graph_read_service.py` `a51a3a09b794cdaf827024ef64450b2ee125446452f331755872397362f9360b`; `storage/repositories/relation_repo.py` `8a6008394700071e9cc17aec67861debb3ac64020d10ce07dd3e867bbedee055`; `providers/graph_provider.py` `3fcd7db559163b57e27506bd3121f598df98c59cdb8737beecf0a155ae1b111a`; `inspection_service.py` `f34272a5bbf209602caf5868166a8041c0c204cf47bd9a57a123eccd2576d3ed`; `retrieval_trace.py` `080a4f96789d4ef1f4847b0f4e6a1a3b93b32954dda88e6b8799ab42d28cd714`; `transports/http/routes/diagnostics.py` `c8584eadc24412bcbb5265a6d82909273cfa8d9c112718fba7a539516d576b75`.
  - tests allowlisted: `tests/gateway/test_memory_reads.py` `f8d3d635412c7f237e07ce4b80b2dde6bdf0bbe3094c406531feff362015a86f`; `test_memory_read_isolation.py` `0afdd8191f01b49ce3385f996f4a1159760b674670a2dec395dd6d5e34d7d50c`; `test_graph_reads.py` `2ee5794e4d59de35a8e9c59902acee07b88acf6807a2a69fa4c8f0c797c3a49f`; `test_http_relations.py` `1b09451c1f8936f51172e059c4277b51a5dd29e8414f1fae8af9f8cc0767a0bb`; `test_http_lifecycle.py` `fec22504cce7dfe75b5de8a2d6bdb1d10f52045232c50d04ecc603fcf2b0bbfb`; `test_http_beliefs.py` `7eb5ca7564d26e9ce55c5ad2580b343791c5c88921801681a49aa82e5d649ae4`; `test_http_diagnostics.py` `fdb879c8f4d0af41408c9db08f03e5ce509a1816b4be7506bad42f05d1fd4412`; `test_mutation_preview.py` `0427baad5cc6c810c9569ec09576df0396c76c4b35068d19cf0a5c65b1a243b8`; `test_trace_privacy.py` `9bd9d10e86416d54db3ba2c9c0cb3f2d8a8b1877bb881d02d58baf88705cd4fa`; `test_retrieval_trace.py` `c504a13c475f5e62269f27bc5e1e72253ab158b71788bf8e6219ec7519a3cc72`; `tests/test_v4b2_graph_ownership.py` `2d3d04c64ab88f1086c6acfc0d42a52038f69ecb0354006183bb279c7c65ee65`; amendment path `tests/gateway/test_projection_drift.py` (hash recorded before edit).
  - pins/read-only: `profile_migration.py` `3dcf0d3a051c8cdac139f6cbf8c072901c1e4039e47ee1cbf20b3cddd3c63f69`; `native/schema_v1.py` `aa8036b4fa3efcff5b55a80ce5115d3fd2b2159f5f3080d8084f4aaf49d9428a`; `plugin-dist/memory_server_proxy/schema_v1.json` `dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d`; `system_prompt.txt` `af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539`; `contracts/common.schema.json` `315b73279e2f485ee65e7000628e2e6a76005864905c9c3f5e818cbf8fcdd535`; `tests/fixtures/runtime_contracts.json` `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`; `tests/gateway/test_slice_runtime.py` `30a229d25545b2bdd3bbb0e622c351e3e082ba87f49a5785a7dde856a774e0c2`; `tests/gateway/test_http_retrieval.py` (already legacy-marked at `:164-165,220,222,232`; no edit). `test_v4_entrypoint_eligibility.py:436,441,444` native/plugin pins; `:541-580` head `0013`.

## 2. Verified base state at HEAD e83b2e3 (cites re-checked)

- Identity/order: `application/owner_identity.py:20-33` `gateway_caller_identity(ctx, scope)` validates ctx profile string, `gateway_owner` regex, `ctx.principal.profiles` membership, and `scope.binding.profile.id == ctx.profile_id`. Guards order `transports/http/guards.py:101-106` authenticate -> profile syntax -> `require_permission`; `:108-109` read spec parse; `:157-165` port lookup/rate; `:166-168` RequestContext/access.begin. Thus S10 parse refusal is after auth/permission and before port/lease/audit. `gateway_contracts/catalog.py:528` maps `E_CAPABILITY_UNAVAILABLE` to 503.
- Memory reads unscoped: `providers/sqlite_provider.py:405-425` `read_memory(session,memory_id,memory_type=None)` loops all four tables `SELECT * ... WHERE id=:id`; `read_memory_page` `:442-561` already accepts `owner_scope` and skips skill at `:472-473`. `memory_read_service.py:295-315` computes permissions/validation; `:315` acquires lease; `:375-381` calls `read_memory_page` with no owner; `:400-401` calls `read_memory` no owner before reveal/history/receipts; `:414-426` history after record; `:316-367` lookup trace delegates to `self.traces.execute` then folds allowed stages/status.
- Beliefs reads: `remote_beliefs.py:292-296` `_read` unscoped; `:348-349` `get_belief`; `:492-527` `_owned_list_beliefs`; `:530-599` `_owned_list_conflicts`; `:602-645` `_owned_beliefs_execute` sets `handler._owner = identity.canonical` at **`:629` for every command** (point `beliefs.get` included); `:648-650` module-level class-attribute assignments; `:653` `validate_belief_mutation_command`. AST freeze tests: `test_http_beliefs.py:702-755` freezes baseline `05ea109` top-level definitions/class source bytes; `:1588-1617` freezes definitions before `validate_belief_mutation_command` against `08ebb12`; new module-level function/assignment after class is outside those frozen definitions.
- Lifecycle: `application/lifecycle_service.py:43-56` wrapper passes request/graph; `services/lifecycle_service.py:107-120`/`:122-150`/`:167-240` loads root via `_load_memory` no ownership check `:190-196`; `_propagate_dependents` `:242-332` strict SQL `:257-268` selects all `claim_relations` source ids LIMIT 513, non-strict SQL repo/graph `:269-297`, transitions each `:300-330`; `_load_memory` `:334-348`; `_load_any_memory` `:350-363`; `_OwnedLifecycleService` in `remote_beliefs.py:867-883` overrides `_load_any_memory(self, session, fact_repo, belief_repo, memory_id)` (must stay compatible). Gateway port/handler: `remote_lifecycle.py:125-183` error map includes `LifecycleMemoryNotFoundError -> E_NOT_FOUND` `:170-171`; `_apply` `:185-220` calls `transition_in_session(session,native,strict_remote=True)` `:195`; port execute lease `:376-384`.
- Relations writes: `remote_relations.py:111-114` handler init; `:116-187` apply timeout/error map; `_apply` `:189-343`, endpoint probe `:205-223` unions fact/belief/decision/skill no owner, `E_NOT_FOUND` len!=1, kind not fact/belief `E_VALIDATION` `:222-223`; port execute `:369-390`, lease `:381-390`, handler constructed `:389`; direct handler callers in unlisted `test_relation_versions.py:185,384,434,589,649` rely on no owner arg.
- Relations reads: `storage/repositories/relation_repo.py:106-116` `_eligible` / `_EL`; methods `get_by_tuple :331-347`, `endpoint_eligibility :349-369`, `read_keyset_page :371-426`, `expand_incident :428-530` (`metadata_filter :468-490`), `resolve_witnesses :532-570`; `_read_window :278-329`. Graph read branch `graph_read_service.py:344-448` (`:374` lease, `:384` get_by_tuple, `:392` read_memory, `:393-399` page); graph branch `_execute_graph :599-765` (`:458-493` `_resolve_root` with `endpoint_eligibility :463` and `read_memory :466,477`; `_canonical_window :495-543` expand_incident `:513`; `_projection :545-597` resolve_witnesses `:551`; native `custody(read_window,...) :653-687`; canonical read `:703`). Graph provider `owner_visible`/`_node_visible`/`_edge_visible` `:144-195`; `read_window` `:887-1044` (no owner arg; `admit_node :940-967`; forward entries `:984-1009`; reverse `:1010-1036`).
- Preview: `inspection_service.py:40-68` SQL constants `_PROBE`/`_BATCH`/`_REFS`/`_IMPACT_ONE`/`_IMPACT_PAIR` (skills included no owner); `execute :172-223` lease `:202`, preview branch `:206-211`; `_preview :261-263`; `_PreviewSnapshot.__init__ :298-308`; `_query :389-394`; `_probe :396-403`; `_refs :405-406`; `_impact :408-436` (`_BATCH` `:421-422`); `_relation :438-468`; `_resolve :470-507`; `_inspect :509-551` (`read_memory :534`).
- Traces: `retrieval_trace.py:235-306` execute (permission `:241`, lease `:247`, get `:251-260` validation `:260`, list `:261-300`); `TraceContribution.memory_id` `dto.py:626-635`; `_validate_trace` `routes/traces.py:182-219`; lookup trace path `memory_read_service.py:316-367`.
- Diagnostics: route parsers `routes/diagnostics.py:294-332` (`parse_audit`, `parse_indexes_status`, `parse_outbox_list`, `parse_overview`, `parse_reflect`), `_get :255-291` validates body/query/media/cursor (`outbox` cursor codec validation `:284-286`), `parse_reflect` validates query/media/body/fields `:310-332`; no parser raises refusal today.
- Existing fixture conventions: `test_memory_reads.py:47` KINDS includes skill, `seed :73-143` no owner/creator_kind; `test_memory_read_isolation.py:18-19` imports that seed; `test_graph_reads.py:71-103` seed uses `seed_fact` legacy, `seed_projection` adds nodes/edges with no owners; skill collision inserts `:213-220` and `:539-546`; `test_http_relations.py:317-321` `s16c` uses `test_relation_versions.py:131-148` `relations` fixture which calls `orm_seed` (`test_http_beliefs.py:137-145`, defaults `gateway:<profile>`/`known_identity`); `test_http_lifecycle.py:116-154` seed no owner, `:157-165` `seed_application_fact` no caller identity, manual FactORM `:622-634` no owner; `test_http_beliefs.py:107` direct beta BeliefORM no owner; `test_http_diagnostics.py:161-167` S10 tuple, `_seed_diag :188-269` unclassified, HTTP tests `:302,412,492,570,593,650,705,739` expect 200; `test_mutation_preview.py:56-91` seed FactORM unclassified/BeliefORM legacy, `:255-267` fresh rows no owner, `:359-365` dependent BeliefORM no owner, `:539-553` collision FactORM no owner, `:629-640` own, `:1504-1516` legacy.

## 3. Editable path allowlist (14 product + 12 test = 26 enumerated; amendments = 13th test (projection_drift) + 14th test (graph_budget) = 28 total)

Product (14 allowlisted; **13 edited**, `owner_identity.py` optional/not edited): `src/memory_server/providers/sqlite_provider.py`; `src/memory_server/application/owner_identity.py` (no edit required; helper SQL-only); `src/memory_server/application/memory_read_service.py`; `src/memory_server/application/remote_beliefs.py`; `src/memory_server/application/remote_lifecycle.py`; `src/memory_server/application/lifecycle_service.py`; `src/memory_server/services/lifecycle_service.py`; `src/memory_server/application/remote_relations.py`; `src/memory_server/application/graph_read_service.py`; `storage/repositories/relation_repo.py`; `src/memory_server/providers/graph_provider.py`; `src/memory_server/application/inspection_service.py`; `src/memory_server/application/retrieval_trace.py`; `src/memory_server/transports/http/routes/diagnostics.py`.

Tests (12 enumerated): **new** `tests/test_v4c_gateway_owner_scope.py`; fixture/expectation updates only in `tests/gateway/test_memory_reads.py`, `tests/gateway/test_memory_read_isolation.py`, `tests/gateway/test_graph_reads.py`, `tests/gateway/test_http_relations.py`, `tests/gateway/test_http_lifecycle.py`, `tests/gateway/test_http_beliefs.py`, `tests/gateway/test_http_diagnostics.py`, `tests/gateway/test_mutation_preview.py`, `tests/gateway/test_trace_privacy.py`, `tests/gateway/test_retrieval_trace.py`; and `tests/test_v4b2_graph_ownership.py` only for the `gateway_paths` tree-SHA literal at `:1458-1460`. **Amendment path (§0):** `tests/gateway/test_projection_drift.py` only `test_s10_http_drift_does_not_write` expectations. `test_trace_privacy.py` and `test_retrieval_trace.py` require no edits if green under §6.9/§6.10; do not edit them unnecessarily. Everything else read-only (DTO/contracts/catalog/migrations/storage models/native/plugin-dist/profile_migration/GraphService/get_context/retrieval_candidates/retrieval_service/gateway_retrieval/`remote_ingestion.py`/unlisted tests). `owner_identity.py` no edit; no new helper there.

## 4. Product changes (exact)

### 4.1 `src/memory_server/providers/sqlite_provider.py`

1. Replace `read_memory` (`:405-425`) with exact signature/body semantics below; keep `_record`, receipt call, collision mapping and docstring:
```python
    async def read_memory(
        self,
        session: AsyncSession,
        memory_id: str,
        memory_type: str | None = None,
        *,
        owner_scope: str | None = None,
    ):
        """Read raw storage columns; scoped reads hide skills and foreign rows."""
        from memory_server.application.memory_read_service import ReadRecord
        from memory_server.transports.http.errors import HttpError

        if owner_scope is not None and (type(owner_scope) is not str or not owner_scope):
            raise ValueError("invalid owner scope")
        tables = (("fact", "facts"), ("belief", "beliefs"), ("decision", "decisions"), ("skill", "skills"))
        hits: list[tuple[str, dict[str, Any]]] = []
        for kind, table in tables:
            if memory_type is not None and memory_type != kind:
                continue
            if owner_scope is not None and kind == "skill":
                continue
            sql = f"SELECT * FROM {table} WHERE id=:id LIMIT 1"
            params: dict[str, Any] = {"id": memory_id}
            if owner_scope is not None:
                sql = (
                    f"SELECT * FROM {table} WHERE id=:id AND "
                    "((creator_kind = 'legacy_label' AND owner IS NULL) "
                    "OR (creator_kind = 'known_identity' AND owner = :owner_scope)) LIMIT 1"
                )
                params["owner_scope"] = owner_scope
            result = await session.execute(text(sql), params)
            row = result.first()
            if row is not None:
                hits.append((kind, self._record(kind, row)))
        if len(hits) == 0:
            raise HttpError("E_NOT_FOUND")
        if len(hits) > 1:
            raise HttpError("E_VALIDATION")
        kind, memory = hits[0]
        receipt = await self.read_receipt_metadata(session, memory_id, kind)
        return ReadRecord(memory=memory, memory_type=kind, receipt=receipt)
```
Scoped skills are hidden; own (`known_identity` + matching) and legacy common (`legacy_label` + NULL) visible; hidden/unclassified/other -> E_NOT_FOUND before receipt. `owner_scope=None` preserves existing query per table count/order/behavior.

2. Add exact method after `read_memory` (before `_key_clause`):
```python
    async def visible_memory_ids(
        self,
        session: AsyncSession,
        ids: tuple[str, ...],
        owner_scope: str,
    ) -> frozenset[str]:
        if type(owner_scope) is not str or not owner_scope:
            raise ValueError("invalid owner scope")
        if type(ids) is not tuple or len(ids) > 512:
            raise ValueError("invalid memory ids")
        if any(type(ident) is not str or not ident or len(ident) > 1024 for ident in ids):
            raise ValueError("invalid memory ids")
        if not ids:
            return frozenset()
        params: dict[str, Any] = {f"i{n}": ident for n, ident in enumerate(ids)}
        params["owner_scope"] = owner_scope
        names = ",".join(f":i{n}" for n in range(len(ids)))
        clauses = [
            f"SELECT id FROM {table} WHERE id IN ({names}) AND "
            "((creator_kind = 'legacy_label' AND owner IS NULL) "
            "OR (creator_kind = 'known_identity' AND owner = :owner_scope))"
            for table in ("facts", "beliefs", "decisions")
        ]
        rows = await session.execute(text(" UNION ".join(clauses)), params)
        return frozenset(row[0] for row in rows)
```
Skills never queried; invalid input raises `ValueError`; valid scoped ids returns matching visible ids distinct (`frozenset`). No SQL parameter for ids missing/empty (empty returns frozenset).

### 4.2 `src/memory_server/application/memory_read_service.py`

- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- In `_execute` at `:315` change lease line to `async with self.leases.acquire(ctx) as scope:` and immediately `owner_scope = gateway_caller_identity(ctx, scope).canonical` (inside lease; after pre-lease permission/query/cursor checks). No identity before lease.
- `memories.list` call (`:376-381`) add `owner_scope=owner_scope` (predicate before page limit/keyset/cursor validation fields unchanged).
- `record = await provider.read_memory(session, ident, getattr(query, "memory_type", None), owner_scope=owner_scope)` at `:401` (hidden/skill/foreign/unclassified -> E_NOT_FOUND before reveal revision/history/receipt; existing `check_reveal_revision`/history/receipt logic unchanged).
- `lookup kind=trace` branch unchanged (delegates to `self.traces.execute` which applies §4.9 filter); request/relation lookup existing permission/E_CAPABILITY_UNAVAILABLE behavior at `:306-309` unchanged. Cursor `_cursor`, `filter_digest`, response DTO projection unchanged.

### 4.3 `src/memory_server/application/remote_beliefs.py`

- Add a new **module-level** function after `_owned_list_conflicts` (`:599`) and before `_owned_beliefs_execute` (`:602`); never add/edit inside class body:
```python
async def _owned_read(self, ident):
    owner = getattr(self, "_owner", None)
    if type(owner) is not str or not owner:
        raise HttpError("E_INTERNAL")
    self.check_deadline()
    record = await self.resources.provider.read_memory(
        self.session, ident, memory_type="belief", owner_scope=owner
    )
    self.check_deadline()
    return _record_valid(record, ident)
```
- At `:648-650` assignment block add `BeliefsReadHandler._read = _owned_read` after existing three assignments. `_owned_beliefs_execute` already sets `handler._owner = identity.canonical` at `:629` before `handler.execute(command)` for all commands including point `beliefs.get`; keep unchanged. `beliefs.list`/`conflicts.list` V4B2b-scoped methods unchanged; public projection/masking unchanged; no class/function baseline bytes altered for `05ea109`/`08ebb12` AST freeze tests.

### 4.4 Lifecycle (application wrapper, domain service, remote port/handler)

`src/memory_server/application/lifecycle_service.py`:
- `transition_in_session(self, session, command, *, strict_remote: bool = False, owner_scope: str | None = None)`; pass `owner_scope=owner_scope` into `DomainLifecycleService(...).transition_in_session(session, request, graph=None if strict_remote else await self._graph(), strict_remote=strict_remote, owner_scope=owner_scope)`. Existing `transition`/`transition_many` unchanged.

`src/memory_server/services/lifecycle_service.py`:
- Add module helper:
```python
def _validate_owner_scope(owner_scope):
    if owner_scope is not None and (type(owner_scope) is not str or not owner_scope):
        raise ValueError("invalid owner scope")
    return owner_scope


def _owned_memory(memory, owner_scope) -> bool:
    if owner_scope is None:
        return True
    return (
        getattr(memory, "_creator_kind", None) == "known_identity"
        and getattr(memory, "_owner", None) == owner_scope
    )
```
- Add keyword-only `owner_scope: str | None = None` to `transition_in_session` `:107-120` (call `_validate_owner_scope(owner_scope)`, pass to `_transition_in_session`), `transition_many_in_session` `:122-150` (validate, pass to each `_transition_in_session`), `_transition_in_session` `:167-177`, `_propagate_dependents` `:242-253`. `transition`/`transition_many` domain keep `owner_scope=None`.
- In `_transition_in_session` after root not-found check `:191-192`, before `_validate_expected_version` `:195` and `_validate_transition` `:196`:
```python
        if not _owned_memory(memory, owner_scope):
            raise LifecycleMemoryNotFoundError(f"{memory_type} '{request.memory_id}' not found")
```
Thus legacy common/other/unclassified/skill targets (skill rejected as memory_type earlier) return E_NOT_FOUND before version/CAS oracles.
- Pass `owner_scope=owner_scope` to `_propagate_dependents(...)` call `:215-225`.
- `_propagate_dependents` strict SQL `:257-268`: when `owner_scope is None`, keep existing exact SQL/text/params/LIMIT 513; when scoped use:
```sql
SELECT source_id FROM claim_relations
WHERE target_id = :parent_id AND relation_type = 'derived_from'
AND (
  EXISTS(SELECT 1 FROM facts f WHERE f.id = claim_relations.source_id
         AND f.creator_kind = 'known_identity' AND f.owner = :owner_scope)
  OR EXISTS(SELECT 1 FROM beliefs b WHERE b.id = claim_relations.source_id
            AND b.creator_kind = 'known_identity' AND b.owner = :owner_scope)
)
ORDER BY source_id COLLATE BINARY LIMIT 513
```
params `{"parent_id": invalidated_id, "owner_scope": owner_scope}`; `>512` limit behavior unchanged but counts only own dependents before limit. Non-strict graph/repo path unchanged (only direct/domain `owner_scope=None` reaches it; gateway always strict). In loop `:300-330` load dependent with own-aware helper; `_load_any_memory` signature add keyword `owner_scope: str | None = None` and exact body:
```python
        fact = await fact_repo.get(memory_id)
        if fact is not None and _owned_memory(fact, owner_scope):
            return fact, "fact"
        belief = await belief_repo.get_by_id(memory_id)
        if belief is not None and _owned_memory(belief, owner_scope):
            return belief, "belief"
        return None, None
```
Because `_OwnedLifecycleService` (`remote_beliefs.py:867-883`) overrides `_load_any_memory(self, session, fact_repo, belief_repo, memory_id)` without owner kw and must remain unchanged, call it from `_propagate_dependents` as `self._load_any_memory(session, fact_repo, belief_repo, dependent_id)` when `owner_scope is None`, and `self._load_any_memory(session, fact_repo, belief_repo, dependent_id, owner_scope=owner_scope)` only when scoped (gateway uses base class). `if dependent is None: continue`; own transition/confidence/event/receipt/outbox unchanged. No hidden-dependent work/response/receipt/outbox.

`src/memory_server/application/remote_lifecycle.py`:
- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- `LifecycleHandler.__init__(self, scope, ctx, *, ticket: str, owner_scope: str)` store `self._owner_scope = owner_scope`; `_apply` `:195` call `transition_in_session(session, native, strict_remote=True, owner_scope=self._owner_scope)`. Error mapping `:158-181` unchanged (not-found -> E_NOT_FOUND, conflict/validation/storage same).
- In `RemoteLifecyclePort.execute` inside `async with self._deps.leases.acquire(ctx) as scope:` (`:376-384`) compute `identity = gateway_caller_identity(ctx, scope)` and construct `LifecycleHandler(scope, ctx, ticket=ticket, owner_scope=identity.canonical)`. No pre-lease mint; validation/order/idempotency/replay/tail unchanged.

### 4.5 `src/memory_server/application/remote_relations.py`

- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- `RelationMutationHandler.__init__(self, ctx: RequestContext, *, audit_id: str, owner_scope: str | None = None)` validate `owner_scope` (`None` or non-empty str else `ValueError("invalid owner scope")`), store `self._owner_scope = owner_scope`. Direct handler tests omitting owner remain unscoped legacy.
- In `_apply` endpoint probe `:205-219`: when `self._owner_scope is None` keep exact existing four-table union/params; when scoped build only `fact`/`belief`/`decision` arms with `WHERE id=:id AND creator_kind='known_identity' AND owner=:owner_scope`, params `{"id": endpoint, "owner_scope": self._owner_scope}`; skills excluded. Keep `len(matches)!=1 -> E_NOT_FOUND` and later `kind not in ("fact","belief") -> E_VALIDATION` unchanged. Thus legacy common/other/unclassified/skill/no-match -> E_NOT_FOUND before CAS/revisions/writes; never mutates common endpoints; own endpoints keep kind/version/CAS/idempotency semantics; no relation row stamping/schema change; receipts/outbox unchanged.
- In `RemoteRelationsWritePort.execute` inside lease `:381-390` compute `owner_scope = gateway_caller_identity(ctx, scope).canonical` before handler; construct `RelationMutationHandler(ctx, audit_id=ticket, owner_scope=owner_scope)` at `:389`. `_resolve`/replay path unchanged; `validate_relation_command` unchanged.

### 4.6 `storage/repositories/relation_repo.py`

- Add module helpers after `_EL` (`:117`):
```python
def _validate_owner_scope(owner_scope):
    if owner_scope is not None and (type(owner_scope) is not str or not owner_scope):
        raise ValueError("invalid owner scope")
    return owner_scope


def _relation_visible(table: str) -> str:
    return (
        f"(({table}.creator_kind = 'legacy_label' AND {table}.owner IS NULL) "
        f"OR ({table}.creator_kind = 'known_identity' AND {table}.owner = :owner_scope))"
    )


def _eligible_scoped(endpoint: str) -> str:
    total = "+".join(f"(EXISTS(SELECT 1 FROM {t} WHERE id={endpoint}))" for _, t in _TABLES)
    visible = "+".join(
        f"(EXISTS(SELECT 1 FROM {t} WHERE id={endpoint} AND {_relation_visible(t)}))"
        for kind, t in _TABLES if kind != "skill"
    )
    return f"(({total})=1 AND ({visible})=1)"


_EL_SCOPED = (
    _eligible_scoped("r.source_id")
    + " AND " + _eligible_scoped("r.target_id")
    + " AND r.relation_type IN ('supports','contradicts','derives','derived_from')"
    + " AND s09_relation_wire_ok(r.source_id,r.target_id,r.relation_type)=1"
)
```
Total memory existence across four tables =1 AND visible existence across facts/beliefs/decisions =1 for both endpoints (skill/unclassified/other hidden). `_EL` and unscoped SQL/params stay byte-identical.

- Methods gain keyword `owner_scope: str | None = None` after `work`/args, validate via `_validate_owner_scope(owner_scope)` at entry:
  - `get_by_tuple(source_id,target_id,relation_type,*,work,owner_scope=None)`: use `where = _EL_SCOPED if owner_scope is not None else _EL`; params `{"s":...} | ({"owner_scope":owner_scope} if scoped else {})`.
  - `endpoint_eligibility(ids,*,work,owner_scope=None)`: unscoped exact existing union/group SQL; scoped branch:
```sql
SELECT id,MIN(kind),MIN(lifecycle_state) FROM (
  SELECT id,'fact' AS kind,lifecycle_state,
    CASE WHEN ((facts.creator_kind='legacy_label' AND facts.owner IS NULL)
      OR (facts.creator_kind='known_identity' AND facts.owner=:owner_scope)) THEN 1 ELSE 0 END AS visible
    FROM facts WHERE id IN (:...)
  UNION ALL SELECT id,'belief' AS kind,lifecycle_state,
    CASE WHEN ((beliefs.creator_kind='legacy_label' AND beliefs.owner IS NULL)
      OR (beliefs.creator_kind='known_identity' AND beliefs.owner=:owner_scope)) THEN 1 ELSE 0 END
    FROM beliefs WHERE id IN (:...)
  UNION ALL SELECT id,'decision' AS kind,lifecycle_state,
    CASE WHEN ((decisions.creator_kind='legacy_label' AND decisions.owner IS NULL)
      OR (decisions.creator_kind='known_identity' AND decisions.owner=:owner_scope)) THEN 1 ELSE 0 END
    FROM decisions WHERE id IN (:...)
  UNION ALL SELECT id,'skill' AS kind,lifecycle_state,0 AS visible FROM skills WHERE id IN (:...)
) GROUP BY id HAVING COUNT(*)=1 AND SUM(visible)=1 ORDER BY id
```
params include `iN` and `owner_scope`; type/len validation unchanged.
  - `read_keyset_page(*, limit, last, upper, memory_id, work, owner_scope=None)`: same `where = _EL_SCOPED if scoped else _EL`; each `select_page` params include `owner_scope` when scoped. Predicate in SQL before page limit/keyset/count; cursor output identical.
  - `expand_incident(memory_id, *, direction, relation_types, memory_types, lifecycle_states, limit, last, work, owner_scope=None)`: branch uses scoped EL; params include `owner_scope` when scoped; `metadata_filter` when scoped uses union over facts/beliefs/decisions only, each `WHERE id={endpoint} AND <visible predicate>` (skills excluded; no unscoped fallback); when unscoped exact existing SQL.
  - `resolve_witnesses(names, *, limit, work, owner_scope=None)`: `exact_fact = _eligible("f.id")`; when scoped append ` AND ((f.creator_kind='legacy_label' AND f.owner IS NULL) OR (f.creator_kind='known_identity' AND f.owner=:owner_scope))`; params include `owner_scope` when scoped; both fact slots use same predicate before LIMIT. Validate owner; unscoped SQL unchanged.

No other RelationRepository methods (`get_dependents`, create/delete) change; no schema/row owner on relations.

### 4.7 `src/memory_server/providers/graph_provider.py`

- `SimpleGraph.read_window` signature `:887-900` append keyword-only `owner_scope: str | None = None` (after `clock`); in validation `:902-919` add `or (owner_scope is not None and (type(owner_scope) is not str or not owner_scope))`.
- In `admit_node` `:940-967`, after node structural/UTF-8 validation (before `nodes.append(...) :965`), add:
```python
            if owner_scope is not None and not owner_visible(node.attributes, owner_scope):
                return True
```
Hidden/malformed/missing-owner nodes never append to `nodes` or enqueue in `queued`.
- Forward edge loop `:995-1001` extend condition with `and (owner_scope is None or _edge_visible(self, entry, owner_scope))`; reverse loop `:1022-1028` same extension. `_edge_visible` (`:188-195`) requires edge owner visible and both endpoint nodes `_node_visible`; hidden edges/edges touching hidden endpoints never append to `edges` or pair set and never admit endpoints. Existing budgets/quota/consistency/ReadWindow DTO unchanged; `owner_scope=None` skips all new checks, preserving byte-equivalent unscoped traversal (still uses `_charge`/`bucket_probes` as before).

### 4.8 `src/memory_server/application/graph_read_service.py`

- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- `execute` relation branch `:344-448`: inside `async with self.leases.acquire(ctx) as scope:` (`:374`) compute `owner_scope = gateway_caller_identity(ctx, scope).canonical`; pass `owner_scope=owner_scope` to `provider.read_memory(session, ident, owner_scope=owner_scope)` `:392`, `repo.get_by_tuple(*ident, work=work, owner_scope=owner_scope)` `:384`, `repo.read_keyset_page(..., owner_scope=owner_scope)` `:393-399`. Hidden relation -> E_NOT_FOUND no ETag; hidden list rows omitted in SQL before limit/keyset; cursor binding unchanged.
- `_resolve_root(...)` add `owner_scope` param: `repo.endpoint_eligibility((fact_id,), work=work, owner_scope=owner_scope)` and `provider.read_memory(session, fact_id, "fact", owner_scope=owner_scope)` for entity; `provider.read_memory(session, value, owner_scope=owner_scope)` for memory root. `_canonical_window(... owner_scope)` pass to `expand_incident(..., owner_scope=owner_scope)`. `_projection(... owner_scope)` pass to `resolve_witnesses(..., owner_scope=owner_scope)`. `_execute_graph`:
  - inside `async with self.leases.acquire(ctx) as scope:` `:626` compute `owner_scope = gateway_caller_identity(ctx, scope).canonical`.
  - all `_resolve_root` calls (`:638`, `:685`), `_canonical_window` (`:689-697`), `_projection` (`:705-706`), canonical node `read_memory` (`:703`) receive `owner_scope=owner_scope`.
  - native window custody call `:653-664` add keyword `owner_scope=owner_scope`.
  - capability mapping inside try `:652-678`: add before generic `except Exception`:
```python
                    except (TypeError, NotImplementedError):
                        if owner_scope is not None:
                            code = "E_PROJECTION_UNAVAILABLE"
                            raise HttpError("E_PROJECTION_UNAVAILABLE") from None
                        code = "E_GRAPH_BACKEND"
                        raise HttpError("E_GRAPH_BACKEND") from None
```
  and outer `_execute_graph` `:758-763` add after `except HttpError`:
```python
            except TypeError:
                if owner_scope is not None:
                    raise HttpError("E_PROJECTION_UNAVAILABLE") from None
                raise
```
  No unscoped fallback/retry; `E_GRAPH_BACKEND`/timeouts/budgets/DTO unchanged.

### 4.9 `src/memory_server/application/inspection_service.py`

- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- `execute` `:202-211`: keep `admission.preview` branch exactly unchanged; for `mutations.preview` compute `owner_scope = gateway_caller_identity(ctx, scope).canonical` inside lease, validate resources, call `self._preview(ctx, command, resources, owner_scope)`.
- `_preview(self, ctx, command, resources, owner_scope)` constructs `_PreviewSnapshot(resources.session_factory(), resources, ctx, self.clock, owner_scope)`.
- `_PreviewSnapshot.__init__(self, session, resources, ctx, clock, owner_scope)` store `self.owner_scope = owner_scope`; reject invalid (`type is not str or empty -> HttpError("E_INTERNAL")`).
- Replace SQL constants with scoped forms (mutations.preview is always scoped; skills excluded everywhere):
  - `_PROBE`: three arms facts/beliefs/decisions only, each `WHERE id=:id AND ((creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:owner_scope))`; keep `ORDER BY kind COLLATE BINARY LIMIT 4`. `_probe` calls `_query(_PROBE, {"id": ident, "owner_scope": self.owner_scope})`; len!=1 -> E_NOT_FOUND (hidden/skill/other/unclass or visible collision).
  - `_BATCH`: three arms facts/beliefs/decisions with `id IN :ids AND <visible predicate>`; `_impact` executes `{"ids": candidates, "owner_scope": self.owner_scope}`; keep limit 400/kind filter/length logic.
  - `_REFS`: `WHERE target_id=:id AND relation_type='derived_from' AND (EXISTS(SELECT 1 FROM facts f WHERE f.id=claim_relations.source_id AND <visible predicate on f>) OR EXISTS(SELECT 1 FROM beliefs b ... ) OR EXISTS(SELECT 1 FROM decisions d ...)) ORDER BY source_id COLLATE BINARY LIMIT 513`; `_refs` params `{"id": ident, "owner_scope": self.owner_scope}`; hidden/other/unclassified/skill refs excluded pre-limit.
  - `_IMPACT_ONE`: `SELECT DISTINCT r.source_id FROM claim_relations r WHERE r.target_id=:a AND r.relation_type='derived_from' AND r.source_id<>:a AND (<EXISTS visible fact f by r.source_id> OR <visible belief b> OR <visible decision d>) ORDER BY r.source_id COLLATE BINARY LIMIT 101`.
  - `_IMPACT_PAIR`: same with `r.target_id IN (:a,:b) AND r.source_id NOT IN (:a,:b)`.
- `_impact` initial `params` includes `owner_scope`: `{"a": parents[0], "owner_scope": self.owner_scope}` (+`b` for pair); hidden dependents excluded before LIMIT/selection. `_relation` `_probe` now scoped; `_resolve` `_probe`/`_refs` scoped; `_inspect` final `provider.read_memory(self.session, root, memory_type=found[root].kind, owner_scope=self.owner_scope)` at `:534` (no unscoped fallback). Affected/observed versions only visible; admission.preview unchanged stateless.

### 4.10 `src/memory_server/application/retrieval_trace.py`

- Import `from memory_server.application.owner_identity import gateway_caller_identity`.
- Add helper methods (or module functions) with exact behavior:
```python
    async def _visible_trace_ids(self, scope, owner, trace):
        ids = sorted({
            item.memory_id
            for seq in (*trace.stages.values(), trace.merge, trace.deduplicated, trace.final)
            for item in seq
            if item.memory_id is not None
        })
        if not ids or len(ids) > 512:
            return frozenset()
        try:
            resources = scope.application.read_resources()
            async with resources.session_factory() as session:
                return await resources.provider.visible_memory_ids(session, tuple(ids), owner)
        except Exception:
            return frozenset()

    def _filter_trace(self, trace, visible):
        def keep(items):
            return [item for item in items if item.memory_id is None or item.memory_id in visible]
        return trace.model_copy(update={
            "stages": {name: keep(items) for name, items in trace.stages.items()},
            "merge": keep(trace.merge),
            "deduplicated": keep(trace.deduplicated),
            "final": keep(trace.final),
        })
```
- In `execute` `:246-260`: change lease to `async with self.leases.acquire(ctx) as scope:`; immediately compute `identity = gateway_caller_identity(ctx, scope)` (inside lease; before `traces.get`/`traces.list` storage read). For `traces.get`: after `_validate_trace(d.Trace.model_validate_json(...))` at `:260`, compute `visible = await self._visible_trace_ids(scope, identity.canonical, trace)` and return `self._filter_trace(trace, visible)`. `traces.list` unchanged summaries/profile metadata; store untouched/read-only; `query=None`, `stage_status`, id/timestamps/settings/code unchanged; no schema/cursor change. If visibility cannot be established (resources/provider error or invalid ids/too many) `_visible_trace_ids` returns empty frozenset, dropping all memory-bound contributions while keeping `memory_id is None`; never unscoped.

### 4.11 `src/memory_server/transports/http/routes/diagnostics.py`

Exact refusal placement after existing validation in each parser (`HttpError` already imported `:27`; body/query/media//cursor codec validation stays before raise):
```python
def parse_audit(request, body, principal):
    _get("audit", d.AuditQuery, request, body, principal)
    raise HttpError("E_CAPABILITY_UNAVAILABLE")


def parse_indexes_status(request, body, principal):
    _get("indexes.status", d.Empty, request, body, principal)
    raise HttpError("E_CAPABILITY_UNAVAILABLE")


def parse_outbox_list(request, body, principal):
    _get("outbox.list", d.OutboxQuery, request, body, principal)
    raise HttpError("E_CAPABILITY_UNAVAILABLE")


def parse_overview(request, body, principal):
    _get("overview", d.Empty, request, body, principal)
    raise HttpError("E_CAPABILITY_UNAVAILABLE")
```
`parse_reflect` `:310-332`: keep query/media/JSON/required-fields/payload validation; after `payload = d.ReflectRequest...` and `_command("reflect", request, payload)` (inside try) add `raise HttpError("E_CAPABILITY_UNAVAILABLE")` outside try (inside try would be caught by `except (ValidationError, ValueError, TypeError, UnicodeError, RecursionError)`? `HttpError` is not in that tuple, but place after try block is cleaner). Exact:
```python
    try:
        values = json.loads(...)
        if not {"topic", "min_confidence", "context"} <= set(values):
            raise ValueError
        payload = d.ReflectRequest.model_validate(values, strict=True)
        _command("reflect", request, payload)
    except (...):
        raise HttpError("E_VALIDATION") from None
    raise HttpError("E_CAPABILITY_UNAVAILABLE")
```
Validation precedence: auth (guard 102) -> profile syntax (105) -> permission (106) -> parser validation (`_get`/reflect) -> 503; no port lookup, rate bucket take, ctx, access.begin, lease, storage, or row read. `DiagnosticsService`/provider/diagnostics internals, validators, catalog, permission map, DTOs unchanged; direct service/internal tests remain authoritative.

## 5. Fixture census and exact required test updates

No assertion weakening/xfail/skip; preserve all existing assertions unless listed (listed changes are required owner-scope/expectation changes or explicit hidden assertions).

1. `tests/gateway/test_memory_reads.py`:
   - `seed` `:73-143`: add `owner=None, creator_kind="legacy_label"` to fact fields `:87`, belief fields `:88`, decision fields `:90-98`; do **not** add to common or skill fields (SkillORM has no such columns). Skill rows remain unclassified/hidden.
   - `test_t1_t14_all_gets_whole_null_and_live_reveal` `:222-293`: list count `len(obj["items"]) == 3` (fact/belief/decision only; assert `{(i["memory_type"])} == {"fact","belief","decision"}` maybe); for `kind=="skill"` point GET paths (`memories/{id}`, `/receipt`, `/history`, `lookup memory`, `lookup receipt`) assert `code(..., "E_NOT_FOUND", 404)` and reveal POST assert 404 `E_NOT_FOUND`; skip 200 field assertions for skill; fact/belief/decision 200 paths unchanged.
   - `test_t5_bounded_collection_history_and_receipt` `:348-390`: bulk `FactORM` insertion dict `:356-365` add `owner=None, creator_kind="legacy_label"` so page/select-count assertions stay meaningful (scoped visible common).
   - `test_t8_reveal_permission_revision_audit_privacy` `:635-673`: for `kind=="skill"` after permission 403 and malformed body 422 checks, assert valid reveal (and any expected_revision variant) returns 404 E_NOT_FOUND (visible hidden before revision check); do not assert 200/audit success for skill. fact/belief branches unchanged.
   - `test_t15_real_heuristic_and_unknown_fail_closed` `:702-752`: `mode=="unsupported"` (skill) expects 404 E_NOT_FOUND instead of 200 masked (skill hidden; keep `classify_read_content` direct check unchanged); all other modes fact/belief 200 masked assertions unchanged.
2. `tests/gateway/test_memory_read_isolation.py`: `test_t4_fixed_upper_backdated_allowed_and_continuation` `:139-158`: expected visible total `4` (fact, belief, decision, backdated fact; skill hidden; future fact excluded); update comment to reflect decision/keyset; all cursor/isolation assertions unchanged. `test_t3_t14_cross_type_collision...` fact+decision both legacy visible remains 422/list two rows; add no weakening. Other tests (ids/history/cursor) unchanged.
3. `tests/gateway/test_graph_reads.py`:
   - `seed_projection` `:88-103`: node attributes `{"secret": CANARY, "owners": ["all"]}` (`:97`) and both edge attributes `{"secret": CANARY, "owners": ["all"]}` (`:99-100`) — matches legacy common projection token (`storage/outbox.py:89-101` maps legacy common to `all`), visible to `gateway:<profile>` under `owner_visible` while no owner metadata exposed in DTOs.
   - `test_relation_keyset_filters_before_limit` `:206-242`: replace skill insert `:213-220` with visible legacy decision colliding on H:
```sql
INSERT INTO decisions(id,context,choice,dedup_key,rejected_alternatives,reason,confidence,creator,created_at,updated_at,verification_status,lifecycle_state,version,owner,creator_kind)
VALUES (:id,'ctx','choice',:id,'[]','reason',0.5,'test',:d,:d,'candidate','active','1',NULL,'legacy_label')
```
params `{"id": H, "d": "2026-10-30 00:00:00.000000"}`. Preserve assertions: H ineligible relation excluded (total memory rows fact+decision =2), found order `[rel(F,F,derives), BASIC, rel(G,F,contradicts)]`, `memories/H/relations` 422 E_VALIDATION (fact+decision visible collision).
   - `test_entity_unknown_and_masked_namespace` `:523-548`: replace skill insert `:539-546` with same decisions insert for id=F, params `{"id": F, ...}`. Preserve initial entity 200 nodes/edges, beta 404, post-collision entity 404 (endpoint eligibility fact+decision count 2 -> E_NOT_FOUND).
4. `tests/gateway/test_http_relations.py`: S16C fixtures use `s16c` -> `test_relation_versions.py:131-148` -> `orm_seed` already own `gateway:<profile>`/`known_identity` (`test_http_beliefs.py:137-145`), so all existing S16C write tests are already own endpoints; no fixture seed change required unless observed red. Read tests (`:18-140`) use `test_graph_reads.seed` legacy facts (`seed_fact`) and `seed_projection` owners all; remain visible. New own-only refusal coverage lives in new file. If any S16C test exposes a non-own seed, STOP/amend rather than weaken.
5. `tests/gateway/test_http_lifecycle.py`:
   - `seed` `:116-154`: FactORM `:128-136` and BeliefORM `:139` add `owner=f"gateway:{profile}", creator_kind="known_identity"` (gateway mutations are own-only; legacy common read-only coverage in new file).
   - `seed_application_fact` `:157-165`: import `DirectCallerIdentity` from `memory_server.application.contracts` and pass `RememberCommand(..., caller_identity=DirectCallerIdentity("gateway:alpha"))`; keeps happy path own gateway:alpha.
   - `test_propagation_bound_512_and_overflow_513` `:615-659`: manual FactORM `:622-634` add `owner="gateway:alpha", creator_kind="known_identity"`; count assertions `len(queries)==1`, `"LIMIT 513" in sql`, rows count count (0/1/512/513) remain valid because scoped SQL counts only own dependents.
   - Existing `test_scoped_missing_and_foreign_id_are_404`, propagation/replay/idempotency/version assertions unchanged; hidden-root/legacy-dependent refusal coverage in new file.
6. `tests/gateway/test_http_beliefs.py`: `test_beliefs_get_by_id_is_not_text_search` `:96-121`: after `native_seed` (direct BeliefService creates unclassified alpha row), fixture-mark alpha row own via `await sql(state, "UPDATE beliefs SET owner=:o, creator_kind='known_identity' WHERE id=:id", {"o": "gateway:alpha", "id": ident})`; beta direct `BeliefORM(...)` `:107-110` add `owner="gateway:beta", creator_kind="known_identity"`. Preserve 200/etag/version alpha 3, beta 9 assertions. `orm_seed` `:137-145` already sets defaults; no other direct belief get fixture unowned (`test_belief_read_import_graph...` uses `orm_seed`; AST freeze tests unchanged; no class edits).
7. `tests/gateway/test_http_diagnostics.py`: `_seed_diag` `:188-269` **unchanged** (S10 route refusal must precede storage, so seeded row visibility is irrelevant for HTTP tests; direct `database`/`diagnostics` fixtures and all non-HTTP service/validator tests unchanged). Rewrite only these HTTP tests (retain auth 403, malformed/media/size/validation exact errors, `_sweep` secret/no-leak):
   - `test_s10_five_routes_mount_and_permissions` `:302-352`: correct-permission valid call -> `code(response, "E_CAPABILITY_UNAVAILABLE", 503)` and no data keys (`set(response.json)=={"error"}` or error body only); remove model shape/validation assertions; wrong permission remains 403 with rows unchanged; missing port remains 503; counts `26/8/34`, unknown route 404 unchanged.
   - `test_s10_audit_metrics_canaries` `:412-489`: rewrite assertions around 503 refusal: wrap `access.begin`/`finish` counters; for each S10 send valid request -> 503 E_CAPABILITY_UNAVAILABLE, no data keys; `calls == []`, `rows(shell) == []`, provider `sql == []`, snapshot unchanged, graph unchanged, lease admissions 0, `_sweep`; fault-injected begin/finish contexts still return 503 (no begin/finish/lease reached), no audit rows; remove 200/audit-row/pending-intent assertions (impossible after parse refusal).
   - `test_s10_cross_profile_and_missing` `:492-566`: keep wrong-profile 403 before registry (monkeypatched `resolve` fail) and rows unchanged; all valid S10 requests for alpha/beta (outbox/reflect/audit/overview) and missing/disabled profiles now return 503 E_CAPABILITY_UNAVAILABLE with no data/rows (parse before registry/lease); remove old 200/data/isolation/provider-fault/rate/timeout expectations; assert response bodies contain no secrets via `_sweep`; unknown/missing profile with valid token+perm returns 503 (not 404) because refusal precedes registry; disabled likewise 503; assertions on no `IDS`/secret in bodies retained.
   - `test_s10_request_size_and_audit_cursor` `:570-589`: keep oversized body 413, audit cursor invalid 400, indexes/overview unknown query/body 422 with rows empty; final valid audit -> 503 E_CAPABILITY_UNAVAILABLE and `rows(shell) == []`.
   - `test_s10_provider_log_scope_isolation` `:593-645`: rewrite as refusal proof: install fault flag on vector `count_rows`; request indexes/status -> 503 E_CAPABILITY_UNAVAILABLE, flag false (never called), no diagnostics backend log records, admissions 0; keep outside logger normal-args assertion; remove cancellation/blocked-count_rows narrative (no provider call).
   - `test_s10_reflect_evidence_failure_log_scope` `:650-701`: keep mode param; evidence fault listener; valid reflect -> 503 E_CAPABILITY_UNAVAILABLE, `faults == []` (no evidence query), response no canary/error details empty, `rows(shell) == []`, admissions 0, no logger records; keep outside-logger logging assertions.
   - `test_s10_http_canary_modes_and_identifiers` `:705-735`: all valid reflect modes -> 503 E_CAPABILITY_UNAVAILABLE; malformed audit query/outbox cursor remain 400/422 with rows unchanged; DB seed still contains secrets (assert storage rows), unsafe outbox update then valid outbox still 503 (no query/no E_STORAGE), safe memory_id outbox still 503; `_sweep` all responses.
   - `test_s10_tcp_publication` `:739-754`: for each S10 over TCP assert status 503 and payload `{"error": {"code": "E_CAPABILITY_UNAVAILABLE", ...}}`, no data keys.
   - `test_s10_mount_rejections` `:371-408`, `test_s10_binder_optional_errors_are_narrow` `:758-789`, `test_s10b2_*`, `test_b1_*`, `test_b2_*` direct service tests unchanged.
8. `tests/gateway/test_mutation_preview.py`:
   - `seed` `:56-91`: both FactORM (`:64-76`) and BeliefORM (`:79-89`) add `owner=f"gateway:{profile}", creator_kind="known_identity"`; required so preview root is visible and own-only relation_write fixtures (`relation_write` `:102-119`) succeed and per-profile alpha/beta version tests stay isolated. Remove any legacy assumption; line `:87-88` becomes own per profile (not legacy).
   - `test_s17_preview_field_matrix` `:245-280`: `common` dict `:255-262` add `owner="gateway:alpha", creator_kind="known_identity"` so fresh previews are visible.
   - `test_s17_direct_impact_bounded` `:335-455`: dependent `BeliefORM` `:359-365` add `owner="gateway:alpha", creator_kind="known_identity"` (visible own); claim refs/versions assertions unchanged.
   - `test_s17_relation_delete_canonical_preview` `:457-554`: collision `FactORM(id=A,...)` `:542-551` add `owner="gateway:alpha", creator_kind="known_identity"` so A remains visible fact+belief collision -> 404; all relation/CAS assertions unchanged.
   - `test_s17_resolve_pair_actions_q10` `:629-640` and `test_quality_named_synthetic_preview` `:1504-1516` already own/legacy visible; leave.
   - Hidden/other/unclass/skill refusal + admission.preview unchanged coverage in new file.
9. `tests/gateway/test_trace_privacy.py`: expected **no edit** (`seed_fact` legacy visible; trace store/observer/cursor tests unaffected; trace filtering keeps visible contributions). If a trace fixture needs visible marking only, fixture-only change allowed and reported; do not relax assertions.
10. `tests/gateway/test_retrieval_trace.py`: expected **no edit** (`prepare_indexed_registry` rows default `creator_kind="legacy_label"` at `test_http_retrieval.py:165`; no traces.get HTTP store assertions here; InMemoryTracePort has no get filtering). If red, STOP/amend rather than change.
11. `tests/test_v4b2_graph_ownership.py`: only `:1458-1460` tree-SHA literal update per §8; native/plugin/head/contracts pins `:1462-1474` unchanged.
12. **Amendment** `tests/gateway/test_projection_drift.py`: `test_s10_http_drift_does_not_write` `:87-112` rewrite: keep `_seed_diag`, table hash before; for each vector upsert + each of five S10 HTTP routes assert 503 E_CAPABILITY_UNAVAILABLE and no data payload; remove counts `[1,2,3]`/audit rows `8`/200 assertions; assert `_hash_tables(provider) == before` and `rows(shell) == []`; direct service `test_drift_audit_indexes_unavailable_without_fake_graph_zero` unchanged. No other edits in file.

## 6. New test file `tests/test_v4c_gateway_owner_scope.py` — exact nodes

Use existing harness imports (`tests.gateway.test_http_beliefs` `belief_http/orm_seed/sql/ident`, `tests.gateway.test_http_lifecycle` `lifecycle/seed/snapshot/edges/post/payload/ROOT/CHILD/OTHER`, `tests.gateway.test_http_diagnostics` `diagnostic_http/_seed_diag/_http/_sweep/REFLECT/S10`, `tests.gateway.test_http_relations` `s16c/_s16c_http`, `tests.gateway.test_memory_reads` `reads/seed/IDS/STAMP`, `tests.gateway.test_http_retrieval` `live_server/read_scope/http_request`, `tests.gateway.test_http_shell` `request/code/rows`, `tests.gateway.test_mutation_preview` `inspection_http/seed/preview/payload/path/change`, `tests.gateway.test_admission_dry_run` helpers). All stores synthetic/disposable; no live CMMS.

1. `test_provider_read_memory_and_visible_ids_contract(tmp_path)`: standalone `SQLiteProvider`; seed fact/belief/decision/skill rows for own `gateway:alpha`, legacy common (`legacy_label`, NULL), other `gateway:beta`, unclassified (`unclassified`, NULL). Assert scoped `read_memory(..., owner_scope="gateway:alpha")` returns own+common, E_NOT_FOUND for other/unclassified/skill; scoped untyped same-id own fact+belief -> E_VALIDATION; explicit `memory_type="skill"` scoped -> E_NOT_FOUND; `owner_scope=None` returns all including skill; invalid scopes `""`, `1`, `None`? None allowed; invalid non-str/empty raises ValueError. `visible_memory_ids(session, tuple(ids), "gateway:alpha") == frozenset(own+common ids)`; excludes hidden/skill; empty tuple `frozenset()`; invalid tuple/list/oversize 513/empty/too-long/owner empty raises ValueError.
2. `test_s07_memory_list_and_point_reads_filter_before_limit(reads)`: create alpha own/common/other/unclassified fact/belief/decision + skill distractors with newer `created_at`/higher confidence; using HTTP `memories?limit=1` follow cursor -> exact own+common set, hidden never appear; point endpoints `memories/{id}`, `/receipt`, `/history`, `lookup kind=memory/receipt`, reveal hidden/other/unclassified/skill -> 404 E_NOT_FOUND; visible own/common -> 200, public keys unchanged/no owner metadata; verify hidden ids not in any response body; skill excluded.
3. `test_s15_beliefs_get_scope_and_module_seam(belief_http)`: seed own/common/other/unclass beliefs via `orm_seed`/SQL + raw skill table row; `GET beliefs/{id}` own/common 200 with ETag/revision; other/unclass/skill 404 E_NOT_FOUND; `beliefs.list` still own+common only; assert `inspect.isfunction(remote_beliefs.BeliefsReadHandler._read)`, `.__name__ == "_owned_read"`, module-level function exists, class source/AST unchanged (existing freeze tests pass).
4. `test_s14_lifecycle_own_only_root_and_own_propagation(lifecycle)`: root own transition 200; legacy common / other owner / unclassified root (same/fresh ids) invalidate/transition -> 404 E_NOT_FOUND for both correct and wrong `expected_version` (no version oracle), snapshot byte-unchanged/no events/receipts/outbox; skill target still 422 before storage. Propagation: own root with own child + legacy common child + other-owner child + unclassified child all `derived_from`; invalidate -> 200 `propagated` only own child; legacy/other/unclassified child rows byte-unchanged, absent from events/outbox/receipts/response; own child demoted as existing.
5. `test_s16_relations_create_delete_own_only(s16c)`: own endpoints ident(1)/ident(2) create 201/delete 200 (existing semantics); add legacy common / other-owner (`gateway:beta`) / unclassified fact/belief and skill rows with new ids; create/delete each cross endpoint combination -> 404 E_NOT_FOUND, relation/revision/receipt/outbox snapshots unchanged, endpoint rows unchanged; create/delete between two legacy common -> 404; existing relation with own endpoints delete as before; no relation row owner keys.
6. `test_s09_relations_reads_owner_filter(tmp_path)`: `live_server` with relation.read token; seed alpha own/common/other/unclassified facts/beliefs/decision/skill and canonical relations: own-own, own-common, common-common (visible), own-other, other-common, unclassified-own, skill-own (hidden), plus hidden rows newer for limit test; `GET relations?limit=1` cursor pages exact visible relation ids only (predicate before keyset/limit), `relations/{id}` visible 200/revision, hidden 404 no ETag, `memories/{hidden}/relations` 404, `memories/{visible}/relations` only visible incident; response no owner metadata.
7. `test_s09_graph_reads_owner_filter_and_capability(tmp_path)`: `live_server` graph.read token; seed visible own/common facts and graph nodes/edges owners `["gateway:alpha"]` and `["all"]` visible; hidden other `["gateway:beta"]`, unclassified `["~unclassified"]`, missing-owner node, missing-owner edge, hidden endpoint edges; graph neighborhood/path/entity results include only visible nodes/edges/paths, hidden root memory/entity -> 404, missing-owner root/entity -> 404, quotas/consistency DTO unchanged; monkeypatch `graph.read_window` to reject owner kw with `TypeError` (spy count calls, no unscoped retry) -> graph neighborhood 503 E_PROJECTION_UNAVAILABLE; restore; direct `SimpleGraph.read_window(..., owner_scope=None)` unscoped unchanged; direct scoped `read_window` hides missing/other nodes/edges and invalid owner_scope raises ValueError.
8. `test_s17_preview_scope_and_admission_unchanged(inspection_http)`: own root/common/other/unclassified/legacy visibility; `mutations.preview` own and legacy common root 200 only if state valid; other/unclassified/skill root 404; relation_delete hidden endpoint 404; derived dependents own+common+other+unclassified -> affected IDs/observed versions only own+common (per visible predicate), hidden absent/counts exclude; `admission.preview` POST with same bodies returns existing 200 classification independent of seeded owners; response projections/keys unchanged.
9. `test_s11_trace_contributions_filtered(tmp_path)`: `live_server`; seed alpha own/common/other/unclassified facts + skill; obtain `traces.get` port/store; insert a valid `Trace` JSON containing contributions across `stages`(fts/semantic/graph/context), `merge`, `deduplicated`, `final` with ids own/common/other/unclassified/skill and one `memory_id=None`, plus stage_status/query None; `GET retrieval/trace/{id}` -> 200; every returned contribution `memory_id` in `{own,common,None}`; hidden ids dropped from all four places; stage keys/status/id/timestamps/settings/code unchanged; stored `body_json` byte-identical after GET; beta profile get 404; `traces.list` summary unchanged; `lookup kind=trace` returns same filtered target.
10. `test_s10_diagnostics_refused_after_auth_and_validation(diagnostic_http)`: for each five S10 routes: missing/invalid bearer 401; wrong permission 403; malformed/oversized/media/query/body/cursor errors retain existing codes (`400` audit cursor, `400` outbox cursor, `422` unknown query/body, `413` oversized, `415` reflect media); valid request correct permission -> 503 `E_CAPABILITY_UNAVAILABLE` with error-only body and no data keys; no provider SQL (attach provider engine listener), no `rows(shell)` additions, no lease admissions, graph/table snapshots unchanged; direct internal service tests remain green (not changed).
11. `test_head_pins_and_no_migration():` assert `profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0013"})`, alembic heads `["0013"]`, no `0014*` in alembic/migrations; native schema hash `566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8`, plugin schema/system prompt hashes above; `CATALOG` error mapping `E_CAPABILITY_UNAVAILABLE` status 503; `tests/test_v4b2_graph_ownership.py` updated literal matches current tree (or assert helper result equals pinned literal read from file).
12. `test_owner_helper_not_edited_and_direct_namespace_unchanged()`: optional sanity: `owner_identity.py` bytes/hash equal HEAD `405ae...`; `gateway_owner` unchanged; `gateway:` not accepted in direct parser (existing tests cover; no new production code).

## 7. `gateway_paths` tree-SHA update (exact)

After all §4 edits, compute exactly (same path list/order as `tests/test_v4b2_graph_ownership.py:1314-1322,1451-1457`):
```sh
cd /home/shtorm/projects/cmms-owner-tags-candidate && python3 - <<'PY'
import hashlib
from pathlib import Path
root = Path('.')
paths = [
    *sorted((root / "src/memory_server/application").glob("gateway_*.py")),
    *sorted((root / "src/memory_server/application").glob("remote_*.py")),
    *sorted((root / "src/memory_server/gateway_contracts").glob("*.py")),
    *sorted((root / "src/memory_server/native").glob("*.py")),
    *sorted((root / "src/memory_server/plugins").rglob("*.py")),
]
digest = hashlib.sha256()
for path in paths:
    relative = path.relative_to(root)
    digest.update(str(relative).encode()); digest.update(b"\0"); digest.update(path.read_bytes()); digest.update(b"\0")
print(digest.hexdigest())
PY
```
Expected changed files under this glob are exactly `src/memory_server/application/remote_beliefs.py`, `remote_lifecycle.py`, `remote_relations.py` (plus none in gateway_*/gateway_contracts/native/plugins; `remote_ingestion.py` unchanged). Replace only the literal at `tests/test_v4b2_graph_ownership.py:1460` from `43fe186ce57369584cccfa0ceebe63da88593d1142d7f16235f5a838566ac401` with the observed hash; record argv/hash in IMPLEMENTATION. If any other file in these globs changed, STOP/amend (native/plugin/gateway contracts must stay hash-pinned). The literal cannot be precomputed before IMPL; it is derived by this exact command on the frozen diff.

## 8. Gate commands (after DETAIL APPROVE + §0 amendment; same revision; scratch env §1)

Record argv/cwd/exit/HEAD/tree/log hashes; baseline failures separately. Synthetic disposable stores only; no live CMMS/installs/push/deploy.

(a) New V4C suite:
```sh
pytest -q tests/test_v4c_gateway_owner_scope.py
```
(b) Gateway affected:
```sh
pytest -q tests/gateway/test_memory_reads.py tests/gateway/test_memory_read_isolation.py \
 tests/gateway/test_graph_reads.py tests/gateway/test_http_relations.py \
 tests/gateway/test_http_lifecycle.py tests/gateway/test_http_beliefs.py \
 tests/gateway/test_http_diagnostics.py tests/gateway/test_mutation_preview.py \
 tests/gateway/test_trace_privacy.py tests/gateway/test_retrieval_trace.py \
 tests/gateway/test_projection_drift.py
```
(c) V4B2b/V4B1 regressions:
```sh
pytest -q tests/test_v4b2b_gateway_identity.py tests/test_v4b2_graph_ownership.py \
 tests/test_v4b_projection_ownership.py tests/gateway/test_http_retrieval.py \
 tests/gateway/test_context_equivalence.py tests/gateway/test_belief_write_foundation.py \
 tests/gateway/test_conflict_cas.py tests/gateway/test_http_ingestion.py \
 tests/test_v2c_owner_retrieval.py tests/test_v2_owner_fact_dedup.py \
 tests/test_v2b_owner_decision_belief.py tests/test_v3_canonical_tags.py \
 tests/test_v5_pending_conflicts.py tests/test_get_context.py \
 tests/test_application_retrieval.py tests/test_belief_conflict.py
```
(d) Contract/pins/head/native:
```sh
pytest -q tests/test_v4_entrypoint_eligibility.py tests/test_mcp_contract_parity.py \
 tests/test_runtime_baseline.py tests/test_native_schema_contract.py tests/test_pr3_migration_graph.py
```
(e) `pytest -q tests/test_cmms_series_review_gates.py` only to confirm no new red beyond BASE; (f) `tests/test_v1_owner_identity.py` only in authorized clean capsule with inputs; absence = `EVIDENCE_GAP`, not PASS. Also run `pytest -q tests/gateway/test_relation_versions.py tests/gateway/test_lifecycle_race.py tests/gateway/test_graph_budget.py` as unlisted coupling checks (expected green; any red = STOP/amend). Then `ruff check` on changed Python, `git diff --check`, `gitleaks dir --no-banner --redact .` (triage findings). Independent review by `opencode-go / glm-5.3` on frozen diff/HEAD; READY locally only.

## 9. STOP points (PLAN/SPEC; unchanged)

STOP/amend rather than widen: owner rulings (a)-(f) changed/refused; §0 amendment not approved or `test_projection_drift` edited without approval; any migration/head != `0013`; owner minted before auth/permission/registry admission or outside admitted lease or from body/tool/env/config; `gateway:` accepted as direct id; any public DTO/catalog/contract/native/plugin/schema/response-key change; any scoped read returns foreign/other/unclassified/skill row or owner metadata, applies predicate after limit/rank/keyset, hides legacy common, or calls unscoped lane/projection/window and swallows capability error; graph projection missing owner treated visible; any lifecycle mutation touches legacy-common/other/unclassified/skill target or propagates/emits/counts non-own dependent; any relations.create/delete accepts legacy-common/other/unclassified/skill endpoint; any hidden target/dependent mutated/leaked/version-oracle by lifecycle/relations/preview; S10 returns 200/data or bypasses auth/permission/validation or reaches port/lease/storage; test outside allowlist or assertion weakening/xfail/skip; caps/time breach; live CMMS touched; unrelated `.dev/cards/CMMS-OWNER-TAGS-V7/` or vault files touched. AST-freeze mutation of `RemoteBeliefsPort`/`BeliefsReadHandler` baseline definitions is forbidden; only module-level `_owned_read` + class-attribute binding is allowed; `_owned_beliefs_execute` must keep setting `handler._owner = identity.canonical` before `handler.execute` for point reads.

## 10. Reviewer-note locks

- Fixture census exact: `test_memory_reads.KINDS` includes skill; `seed` stamps fact/belief/decision legacy_label+NULL and leaves skill unowned; all skill get/receipt/history/lookup/reveal/list expectations rewritten to hidden/404/omitted plus explicit assertions; `test_memory_reads` bulk insert fixture marked legacy; `test_memory_read_isolation` visible page total 4 with fact+decision collision preserved.
- `test_graph_reads` collision fixtures `:227` region (`:213-220`) and `:545` region (`:539-546`) changed from skill collision to visible legacy decision collision to preserve 422/404 assertions; `seed_projection` stamps `owners:["all"]` on nodes/edges; S16C own-only seeds already from `orm_seed` defaults (`test_http_beliefs.py:137-145`) and S16C write tests remain own endpoints.
- `test_http_diagnostics` S10 HTTP rewrite list exact (`:302,:412,:492,:570,:593,:650,:705,:739`); `_seed_diag` unchanged; direct `_audit`/`_operation`/validator/cursor/service tests unchanged; `test_projection_drift` amendment locked §6.12.
- `test_http_lifecycle` own seed/`seed_application_fact`/512-bound manual rows explicitly own; `test_mutation_preview` seed/field matrix/direct impact/collision fixture own; `test_http_beliefs` native-seed alpha and direct beta ORM fixture marked own; trace tests expected no edits.
- `_owned_beliefs_execute` already sets `handler._owner` at `remote_beliefs.py:629` for every command (point reads included); new `_owned_read` is module-level after class, assigned at `:648-650`; no in-class AST mutation.
- Error mappings: hidden read/point/belief/graph root/entity/relation/preview/lifecycle root -> `E_NOT_FOUND` 404 (no ETag/version oracle); visible dirty collisions -> existing `E_VALIDATION` 422; graph owner-scoped projection `TypeError`/`NotImplementedError` -> `E_PROJECTION_UNAVAILABLE` 503 no unscoped fallback; S10 -> `E_CAPABILITY_UNAVAILABLE` 503 after auth/permission/validation before lease/storage; lifecycle validation/storage/CAS errors unchanged; relation write endpoint hidden -> `E_NOT_FOUND` before CAS/writes.
- `owner_scope=None` direct/domain paths unchanged except `_OwnedLifecycleService` must remain functional because base `_propagate_dependents` invokes its old `_load_any_memory` signature without owner kw when `owner_scope is None`; no hidden-dependent work on scoped path.
- `gateway_paths` literal update is derived by exact §7 command after IMPL on frozen diff; only `tests/test_v4b2_graph_ownership.py:1458-1460` changes; native/plugin/head/contract pins untouched (`test_v4_entrypoint_eligibility.py:436,441,444,541-580`; `test_v4b2_graph_ownership.py:1462-1474`; `test_v4b2b_gateway_identity.py` unchanged). Head stays `0013`; no migration/dependency/live CMMS.
