# V4C implementation record

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE HEAD:** `e83b2e391dc5c0e064eca96bc45521d166b28e32` (tree `71cf7265744ec52f1924054d7778ef4a8460acf0`)
**IMPL product commit:** `4042c288cff648dc6a74bdb360946c9239bb286b` (tree `be454a0cbacf83832dc9f7a3e4055e722202add4`)
**Route:** `opencode-go / deepseek-v4.1-flash` (IMPL author)
**Caps:** **23 changed paths** (13 product + 10 tests; 4 allowlisted paths untouched; <=27); **1717 insertions / 300 deletions = 1417 net LOC** (<=3000; includes new 1083-line test file). Migration: **none; head `0013`**; no dependency, no live CMMS, no push/deploy/install.
**Frozen card inputs preserved byte-identical:** `DETAIL.md` `e4e97a84f38b469fa9df063129c7eda3f825e7b779cdad5dca8654b05ad26bb6`; `SPEC.md` `51e5f475864431ab0c69b316fc32ce2b1233e6d6dc19604c55ca04e0bf8cc3a1`; `PLAN.md` `58930564198d3358ef08be25c2acf895f813478d8bcf2a631bfb8feeb7f12f00`; `ORCHESTRATION_PLAN.md` `c3716423a128380a393b2dd38958a0c3bf523d972ffc8701f44ac1010f1bf3fd`.

## Changed paths (23)

Product (13 edited; `src/memory_server/application/owner_identity.py` allowlisted but not edited):
1. `src/memory_server/providers/sqlite_provider.py` — scoped `read_memory(owner_scope)` hiding skills/foreign/unclassified + `visible_memory_ids`.
2. `src/memory_server/application/memory_read_service.py` — lease-scoped `gateway_caller_identity`; owner scope on list/point reads.
3. `src/memory_server/application/remote_beliefs.py` — module-level `_owned_read` + `BeliefsReadHandler._read` class-attribute binding (no in-class/AST baseline edit).
4. `src/memory_server/application/lifecycle_service.py` — `transition_in_session(..., owner_scope=...)` forwarding.
5. `src/memory_server/services/lifecycle_service.py` — own-only root/invalidation + own-only propagation SQL/helper (`owner_scope=None` legacy path preserved, `_OwnedLifecycleService` signature compatible).
6. `src/memory_server/application/remote_lifecycle.py` — lease identity -> `LifecycleHandler(owner_scope)` -> strict remote transition.
7. `src/memory_server/application/remote_relations.py` — handler `owner_scope` endpoint probe (skill excluded; own-only endpoint SQL) + lease wiring.
8. `storage/repositories/relation_repo.py` — `_EL_SCOPED`/scoped `endpoint_eligibility`, keyset page, incident/metadata/refs filters, witness filter; unscoped `_EL` path unchanged.
9. `src/memory_server/providers/graph_provider.py` — `SimpleGraph.read_window(owner_scope)` node/edge visibility filtering + validation.
10. `src/memory_server/application/graph_read_service.py` — owner scope through relation/graph/entity/window/witness paths; scoped capability TypeError/NotImplementedError -> `E_PROJECTION_UNAVAILABLE`.
11. `src/memory_server/application/inspection_service.py` — `mutations.preview` scoped probe/batch/refs/impact/read; `admission.preview` unchanged.
12. `src/memory_server/application/retrieval_trace.py` — `traces.get` contribution filtering via `visible_memory_ids` (fails closed to empty visibility set).
13. `src/memory_server/transports/http/routes/diagnostics.py` — five S10 parsers raise `E_CAPABILITY_UNAVAILABLE` after auth/permission/validation.

Tests (10 changed/new; allowlisted `test_http_relations.py`, `test_trace_privacy.py`, `test_retrieval_trace.py` required no edits):
14. `tests/test_v4c_gateway_owner_scope.py` (new; exact 12 nodes per DETAIL §6).
15. `tests/gateway/test_memory_reads.py` — legacy stamps on fact/belief/decision seed + bulk fixture; skill hidden expectations (list 3/types, point/receipt/history/lookup/reveal 404, unsupported mode 404).
16. `tests/gateway/test_memory_read_isolation.py` — visible page total 4, decision/keyset comment.
17. `tests/gateway/test_graph_reads.py` — `seed_projection` owners `all`; skill collisions replaced with visible legacy decision collisions; extra path-test graph nodes/edges `owners:["all"]`; path-test manual fact insert legacy_label.
18. `tests/gateway/test_http_lifecycle.py` — own seed/`seed_application_fact` caller identity/512-bound manual rows own; bound fixture/expectation adaptation (see deviations).
19. `tests/gateway/test_http_beliefs.py` — own direct alpha get + beta ORM own; scoped SQL expectation on `test_belief_get_scoped_id_sql_and_no_search`.
20. `tests/gateway/test_http_diagnostics.py` — S10 HTTP tests rewritten to 503 refusal after auth/validation; no data/storage/lease; rate-bucket reset in multi-request loops.
21. `tests/gateway/test_mutation_preview.py` — own seed/common field matrix/dependent/collision fixtures; owned dependents for bounded impact + dangling-invisible expectation.
22. `tests/gateway/test_projection_drift.py` — amendment: S10 HTTP drift test expects 503/no-write, table hash equal, no audit rows.
23. `tests/test_v4b2_graph_ownership.py` — only `gateway_paths` tree-SHA literal `43fe186c…` -> `e6c1888ff05df99ccb00f91879ea834519c8dc06448872aaa9e8be71b48eb0d3` (computed by DETAIL §7 exact command).

## Deviations / amendments / gaps

- **`_EL_SCOPED` equivalent-form optimization (semantics identical to DETAIL):** DETAIL's literal sum-of-EXISTS formula for `_eligible_scoped` caused SQL VM budget failures in the coupling check `test_actual_read_service_page_and_graph_batch_ceilings` (`REL_BUDGET 201000 statements 32 work`). Implemented a semantically equivalent eligibility predicate: exactly one visible memory exists in beliefs/facts/decisions and no row for that id exists in any other memory table (skill included); branch order `beliefs,facts,decisions` for common-case cost. `_EL` unscoped SQL remains byte-identical. Coupling test now passes.
- **Fixture/expectation adaptations beyond DETAIL §5 census (all inside allowlisted test files):**
  - `test_http_beliefs.py::test_belief_get_scoped_id_sql_and_no_search`: exact SQL/params expectation updated from unscoped to scoped predicate + `owner_scope` (otherwise fails on contracted SQL).
  - `test_graph_reads.py::test_graph_paths_direction_diamond_and_self`: extra added graph nodes/edges stamped `owners:["all"]` and manual `facts` INSERT stamped `legacy_label`/NULL to keep existing visible-path assertions under scope (DETAIL only named `seed_projection`).
  - `test_http_lifecycle.py::test_propagation_bound_512_and_overflow_513`: scoped SQL counts only own existing dependents, so fixture now hydrates own `FactORM` rows for `count >= 512` (including 513 overflow) and expects 0 returned rows for dangling `count == 1`; 512/513 E_STORAGE and propagation assertions preserved.
  - `test_mutation_preview.py::test_s17_direct_impact_bounded`: to preserve 512/513 bound assertions under scoped refs, loop hydrates own `BeliefORM` for all `count` ids; all-dangling case now expects `count_exact=True, truncated=False` because dangling refs are invisible pre-limit.
  - `test_http_diagnostics.py` and new test: guard rate buckets reset for multi-request loops to avoid `E_RATE_LIMIT`.
  - New S11 test wires `ports["lookup"].traces = ports["traces.get"]` in-test: production `compose_read_ports` does not pass traces into `MemoryReadService`, so HTTP `lookup kind=trace` returns `E_CAPABILITY_UNAVAILABLE` (existing baseline slice test asserts this 503). Wiring is test-only and exercises the contracted filtered lookup path without editing out-of-allowlist production composition.
- **STOP / coupling red (not widened):** `tests/gateway/test_graph_budget.py::test_sql_fetch_and_work_bound[1000|10000|50000]` is red (3 failures). Its fixture inserts `facts(row-*)` via raw SQL without `creator_kind`, so DB default `unclassified` rows are intentionally hidden by V4C scoped relation reads: count=1000 returns 200 with 0 visible items (expects 200 items); 10000/50000 hit `E_GRAPH_BACKEND` scan/work budget while searching for visible rows among hidden ones. Fixing requires either editing this unlisted test to stamp `legacy_label`/own (outside allowlist) or returning unclassified rows (explicit STOP). Per DETAIL §8 coupling red = STOP/amend; no widening/out-of-allowlist edit was made. Treat as amendment required before final READY.
- **Known baseline failures (not new V4C regressions):** Gate D 46 `test_runtime_baseline.py` setup errors = C00 no-client-id baseline; Gate E 2 failures = recorded f1 pair baseline (`test_f1_fresh_and_upgraded_schema_have_same_fact_contract`, `test_f1_real_provider_upgrade_remember_learn_and_reinforce`); Gate X 4 `test_relation_versions.py` historical nodes fail with `KeyError: S16A_C1_LEGACY_ROOT` = known S16A gateway env baseline. Gate X remaining 7th failure group is the STOP item above.
- **Gate F:** `test_v1_owner_identity.py` not run (clean capsule/inputs absent) = **EVIDENCE_GAP**, not PASS; owner helper hash verified by new test node 12.
- **gitleaks:** 1 pre-existing finding `tests/gateway/test_telemetry.py:27` (`generic-api-key`, `CANARY_SECRET`), untouched file outside allowlist; redacted triage.
- **Native/plugin/contracts/head pins unchanged:** `owner_identity.py` hash `405ae62f…`; native schema hash `566f54db…`; schema/plugin/system prompt/contracts hashes checked by new test 11; `ACCEPTED_SQLITE_SCHEMA_REVISIONS={"0013"}`, alembic head `["0013"]`, no `0014*`.
- **First Gate B run transient:** 2 failures (`test_memory_read_isolation.py::test_t4_fixed_upper_backdated_allowed_and_continuation` showed an environment/transient timeout-class failure and `test_trace_privacy.py::test_trace_http_get_after_search` hit an embedding timeout under load); both passed standalone and final full Gate B rerun passed 657/657.

## Verification evidence (isolated env)

Runner: `env -i HOME=/home/shtorm/.hermes/cache/scratch/v4c/home TMPDIR=.../tmp XDG_CACHE_HOME=.../cache PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/...`, cwd `/home/shtorm/projects/cmms-owner-tags-candidate`, content at product commit `4042c28`.

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A | `tests/test_v4c_gateway_owner_scope.py` (12 new nodes) | **12 passed** | `05f10d65a1df63a1435312517cd82c1100216fca73bba332e3d0d4667265eab0` |
| B | Gateway affected 11 files per DETAIL §8(b) | **657 passed** | `ccd56b060896105eb1d1140cd3905a5ed3055ccd38eb86bd99baa23f75b43f03` |
| C | V4B2b/V4B1 regressions 16 files per DETAIL §8(c) | **385 passed, 2 skipped** | `3c3c789554aba8bd8dc6c2d08b534dddccf5b5022787b29f19645039a32993bf` |
| D | Contract/pins/head/native 5 files per DETAIL §8(d) | **71 passed, 41 skipped, 46 errors** (C00 runtime-baseline no-client-id baseline) | `a3173924b1a45f43aad54ed16e50a626de259d800f08871ccbd407dc3987a29b` |
| E | `tests/test_cmms_series_review_gates.py` | **27 passed, 2 failed** (recorded baseline f1 pair) | `e57f08041fe81eda70ba2ed8ffb317d7ee1b5e5cdbd21d4bd76b3a35a504fd7a` |
| X | Unlisted coupling: `test_relation_versions.py`, `test_lifecycle_race.py`, `test_graph_budget.py` | **260 passed, 7 failed** = 4 S16A env baseline + 3 STOP graph_budget red | `ada0bbb10dd12866e0f949440ea5fcc9d361858457622dec1a28cd1c09a89162` |
| Quality | `ruff check` changed Python + new test; `git diff --check` | **clean / pass** | (inline) |
| `gateway_paths` SHA | DETAIL §7 exact script after IMPL | `e6c1888ff05df99ccb00f91879ea834519c8dc06448872aaa9e8be71b48eb0d3` | (inline; matches `test_v4b2_graph_ownership.py:1460`) |
| gitleaks | `gitleaks dir --no-banner --redact -v .` | 1 pre-existing finding `tests/gateway/test_telemetry.py:27` | (triaged) |

No live CMMS/network writes; disposable synthetic stores only. READY locally only; independent review and the graph_budget coupling amendment decision remain for the reviewer/parent.
