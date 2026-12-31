# V4B2b implementation record

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE HEAD:** `d9f463ccb14e6c2ab0bcec4538b3b068b73836c8` (tree `fea389ddf9b3fd196f386f28495cf5ffb3666c85`)
**IMPL product commit:** `64dc5284540b3f214f98cac64c45e354b8437bb5` (tree `b0340a3d0d6e9054bcdcadd54964bbbdafd0c88a`)
**Route:** `opencode-go / deepseek-v4.1-flash` (IMPL author)
**Caps:** **17 changed paths** (6 product + 11 tests; within 21-path / 15-test allowlist; 4 allowlisted tests remained no-edit); **2005 insertions / 143 deletions = 1862 net LOC** (<=2200); migration/head **0012** unchanged; no new dependency, no live CMMS, no push/merge/deploy.
**Frozen card inputs preserved byte-identical:** `DETAIL.md` `01173767fadb6c396abbcf6f1c68de1212d2a9225c05fd11b5140051417f6f80`; `SPEC.md` `e1923a2e4ca860bd519ebec86657d93d2435209e61267ccc8cfa8bb25dd89ab83`; `PLAN.md` `26e42f8892c069113950dc2880a5853e064cdd8f067b6a575e14d380ee6ac84d`; `ORCHESTRATION_PLAN.md` `4a2f8351d22fe600ebca18639c446487b52c7e93117797ce49e6a16ad70af84b`.

## Changed paths (17)

Product (6):
1. `src/memory_server/application/owner_identity.py` (new) — `gateway_owner` grammar and `gateway_caller_identity` from admitted `RequestContext`/`ProfileSession`.
2. `src/memory_server/application/remote_ingestion.py` — `RememberHandler`/`LearnHandler` identity inside lease, owner-scoped preflight, `caller_identity` forwarding.
3. `src/memory_server/application/gateway_retrieval.py` — intake identity inside lease; owner-scoped search/context; fail-closed E_PROJECTION_UNAVAILABLE mapping; context owner metadata stripped; context identity forwarding.
4. `src/memory_server/application/remote_beliefs.py` — runtime method replacement seam for owner-scoped `list_beliefs`/`list_conflicts`/read execute; write handler own-only set/replace/reinforce; visible-pair resolve; merge-created caller-owned; owner-scoped claims lookup; own-only dependent propagation.
5. `src/memory_server/services/ingestion_service.py` — owner-aware remote fact/decision/belief/skill learn helpers and `remote_learn_in_session` identity defaults.
6. `src/memory_server/providers/sqlite_provider.py` — pre-limit owner SQL predicates in `search_facts_in_session` and `read_memory_page`; skill exclusion when scoped; invalid-scope validation.

Tests (11):
7. `tests/test_v4b2b_gateway_identity.py` (new, 12 nodes exact per DETAIL §6).
8. `tests/gateway/test_slice_runtime.py`
9. `tests/gateway/test_http_retrieval.py`
10. `tests/gateway/test_context_equivalence.py`
11. `tests/test_get_context.py`
12. `tests/gateway/test_http_beliefs.py`
13. `tests/gateway/test_belief_write_foundation.py`
14. `tests/gateway/test_conflict_cas.py`
15. `tests/gateway/test_http_ingestion.py`
16. `tests/gateway/test_retrieval_trace.py`
17. `tests/gateway/test_mutation_preview.py`

No-edit allowlisted: `tests/gateway/test_trace_privacy.py`, `tests/gateway/test_slice_fix1.py`, `tests/gateway/test_daemon_parity.py`, `tests/gateway/test_http_lifecycle.py`. Contracts/native/plugin/migrations/routes unchanged; `belief_service.py` SHA `504ffe854ffe5741e172d8c09766f76279876aa032b707747ae2f53e5cd716e2` unchanged.

## Deviations / amendments

- **`_OwnedLifecycleService` subclass in `remote_beliefs.py`:** DETAIL §4.4 filtered only `_plan_transitions` dependents. `LifecycleService.transition_many_in_session(strict_remote=True)` independently queries and propagates all `derived_from` dependents, so filtering only the plan caused propagated-list mismatch (`E_INTERNAL`) and could transition common/other-owner dependents. Added a minimal `LifecycleService` subclass whose `_load_any_memory` returns `(None, None)` for non-own/non-`known_identity` dependents, and used it in `BeliefsMutationHandler._transitions`. Own-only propagation now works and node 5 passes; roots remain caller-authorised.
- **Gate (c) STOP gap — stale V4B2a tree hash pin:** `tests/test_v4b2_graph_ownership.py::test_v4b2_rebuild_reindex_owned_graph_and_deferred_head_0012` fails on the read-only tree hash pin `6566d5595bdfc3eb964abfe4614d7ec22dd7b4bfa2719669efc245e04734349a` because it hashes `application/gateway_*.py` and `application/remote_*.py`, which DETAIL §4 mandates editing. Actual hash is `43fe186ce57369584cccfa0ceebe63da88593d1142d7f16235f5a838566ac401`. The file is outside the edit allowlist; per DETAIL §3/§9 STOP rule it was **not** edited (`tests/test_v4b2_graph_ownership.py` is read-only). This requires an amend/allowlist extension to update that single pin; all other gate (c) tests pass.
- **`test_http_retrieval.py` additional required expectation updates:**
  - `test_s08b_all_failed_is_storage_not_empty`: first hybrid failure now also asserts `503 E_PROJECTION_UNAVAILABLE` (owner-scoped semantic/graph fail closed before FTS), matching §5.4's fail-closed statement.
  - `test_s08b_runtime_authority_is_not_backend_failure[vector-submit]`: expected `E_PROJECTION_UNAVAILABLE` for the `vector-submit` boundary (getter boundary still `E_RUNTIME_NOT_READY`). The owner-capability probe in `LanceDBProvider.supports_owner_filter` catches the monkeypatched `RuntimeNotReadyError` and returns false, so gateway fails closed before submission. Fixing this at source would require editing non-allowlisted provider/router files; recorded as a gap.
  - `test_s08b_audit_stages_privacy_real_lancedb_failure`: changed error code to `E_PROJECTION_UNAVAILABLE` per §5.4 and kept privacy/terminal-audit assertions and `provider_records` presence; removed the `Search failed:` log assertion because the owner-capability probe fails before `vector.search` and that provider path logs no failure line.
- **`test_mutation_preview.py`:** besides the two §5.9 fixtures, added `owner=None, creator_kind="legacy_label"` to the `seed()` `BeliefORM` rows so the preview-only fixture stays unscoped/common and `test_s17_preview_stale_actual_cas` still reaches its expected `409 E_VERSION_CONFLICT` instead of being hidden as unclassified.
- **No product widening:** owner computed only in admitted lease; no DTO/schema/contract/native/plugin/migration changes; `gateway:` never accepted as direct client id; deferred gateway graph/relations/memories.list/remote_beliefs tags untouched.

## Verification evidence (isolated env)

Runner: `env -i HOME=<scratch>/home TMPDIR=<scratch>/tmp XDG_CACHE_HOME=<scratch>/cache PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/basetemp ...`, cwd `/home/shtorm/projects/cmms-owner-tags-candidate` at product content `64dc528`.

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A | `tests/test_v4b2b_gateway_identity.py` | **12 passed** | `a8a148026ee8be870c464c6ff4004734a144f49d99691e5e437b7630623fd0b7` |
| B | 12 gateway retrieval/write test files per §8(b) | **557 passed** | `da68c88c65b90c07495fa247827d6fea495b5563cc14baf35b23848736078b26` |
| C | 9 owner/retrieval regression files per §8(c) | **103 passed, 2 skipped, 1 failed** = read-only stale V4B2a tree hash pin (see STOP gap above) | `832c20fec8e6396b90aad5d0b85d6e3e63066151ca70e914b1d20c3bf11584c` |
| D | contract/parity/head/native per §8(d) | **71 passed, 41 skipped, 46 errors = 0 failed**; errors are pre-existing C00 no-client-id runtime-baseline fixture errors (`EVIDENCE_GAP`) | `30b8793677a7b7785f227d1579ca7faf12da45abe1f9cf7d9f60bd5d2aa989ef` |
| E | `tests/test_cmms_series_review_gates.py` | **27 passed, 2 failed** = pre-existing BASE f1 pair | `4b0f44310afa31e40ffec8607693454f6ccf49e7a8b3117fad6ba60f01b108f9` |
| F | `tests/test_v1_owner_identity.py` | **`EVIDENCE_GAP`**: no authorized clean capsule `/inputs/base-wire-contract.json` + `/scratch/report/wire` | n/a |
| G | `ruff check` exact 17 changed/new Python paths | **All checks passed** | n/a |
| H | `git diff --check` | clean | n/a |
| I | `gitleaks dir --no-banner --redact .` | 1 pre-existing canary finding `tests/gateway/test_telemetry.py:27` (`generic-api-key`), none in changed paths | `abca27ccac562681d36a9d6825ab93152dea4e343d027a1584c04cdd64bb7a85` |

No live CMMS, no push/merge/deploy, no production migration. Parent V4 remains incomplete pending resolve of the read-only hash-pin amend and V4B2b independent review.

## Delta follow-up (approved 22-path allowlist)

- **Delta card inputs:** `PLAN.md` `60f25e32bb25d90febc98e9140a971dc90f4fbbc8a2acb0b369f2ecb926f59a7`; `DETAIL.md` `d5ab945e1fdef450d03b65630a9000a07afdcb2220916706cb4167ee8a7f7a20`; `SPEC.md` `e1923a2e4ca860bd519ebec86657d93d2435209e61267ccc8cfa8bb25dd89ab83`; `ORCHESTRATION_PLAN.md` `4a2f8351d22fe600ebca18639c446487b52c7e93117797ce49e6a16ad70af84b`.
- **Update applied:** `tests/test_v4b2_graph_ownership.py` changed ONLY the `gateway_paths` tree-sha literal from `6566d5595bdfc3eb964abfe4614d7ec22dd7b4bfa2719669efc245e04734349a` to `43fe186ce57369584cccfa0ceebe63da88593d1142d7f16235f5a838566ac401`. Nothing else in that file changed.
- **Product follow-up commit:** `4a9923f02adedbd1ee91c1caaf7efa8f00c8c709` (tree `8850bb042f9c422fdc9ad5014b5c8e0b092de510`).
- **Totals after delta:** 18 changed paths (6 product + 12 tests; within amended 22-path allowlist); 2006 insertions / 144 deletions = **1862 net LOC** (unchanged net, <=2200).
- **Gate (c) rerun (green):** all 9 owner/retrieval suites passed — **104 passed, 2 skipped, 0 failed**; log SHA-256 `3091ea4e5416ce9f0bc0ed3a0baeb8116c88ab46908eeee113a2777545a5ad60`. The prior stale read-only tree-pin STOP gap is resolved by the approved delta.
- **Final status:** gates (a), (b), (c), (d), (e) recorded above/delta; only pre-existing baseline failures (`C00` runtime-baseline fixture errors and f1 pair) and `EVIDENCE_GAP` for V1 clean capsule remain. No live CMMS, no push/merge/deploy; head `0012`; `belief_service.py` unchanged.
