# V2B implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE:** `6a2a53b93882d33733905d0460ee1a1e2ba277b9` (V2A docs head over product `22a61bc`; V2A BASE `79bc779`)
**IMPL commit (review candidate):** `0e8e9ed` (17 files: 15 tracked + 2 new; ~996 net LOC incl. new files; ≤20 paths / ≤1000 LOC / ≤6h caps)
**Author route (observed):** `opencode-go / deepseek-v4.1-flash` (owner directive)

## Changed paths

1. `storage/models/decision.py` — two owner-partitioned decision indexes (common keeps old name).
2. `alembic/versions/0010_owner_decision_dedup.py` (new) — 0009-style strict shape checks; old-global→partitioned swap; new shape no-op; fail-closed malformed; transactional; downgrade refuses cross-owner active collisions.
3. `storage/repositories/decision_repo.py` — `find_existing(..., *, owner=None)` exact-partition filter before limit.
4. `storage/repositories/belief_repo.py` — new `find_active_exact(proposition, *, owner=None, limit=None)`: SQL `lifecycle_state='active'` + owner predicate before LIMIT, then Unicode case/whitespace-insensitive exact match (parity with old `_find_exact_match`).
5. `src/memory_server/services/ingestion_service.py` — learn takes optional `caller_identity`; owner-partitioned fact/decision lookup; exact `SQLITE_CONSTRAINT_UNIQUE` + exact partition message discrimination with keeper owner/key re-check, else bare raise; identified stamps (creator/`_owner`/`_creator_kind`); `reinforce_belief_item(..., owner=None)` and `_extract_and_store_beliefs(..., owner=None)` use `find_active_exact`; owner kwarg passed only when identified (`_owner_scope`) so positional-only test stubs keep working for the anonymous path.
6. `src/memory_server/api/learn.py` — keyword-only `caller_identity=None` at param index 10 after `native_submitter`; forwards into `LearnCommand`.
7. `src/memory_server/application/contracts.py` — `LearnCommand.caller_identity` added; `SetBeliefCommand` untouched.
8. `src/memory_server/application/memory_service.py` — forwards `caller_identity` only when non-None (preserves 5-arg MCP shape).
9. `src/memory_server/transports/mcp_stdio.py` — `learn_tool` sends `_request_identity.get()`; `set_belief_tool` keeps its existing body, reads `_request_identity`, passes `owner` to `reinforce_belief_item` and stamps created belief owner/creator/kind.
10. `src/memory_server/profile_migration.py` — head `0010`.
11. `tests/test_pr3_migration_graph.py` — HEAD 0010, `0010 (head)`, `_assert_head` asserts exact two decision index definitions/flags.
12. `tests/test_profile_migration.py` — S203 pin / S305 stamp / snapshot_revision `0010`.
13. `tests/test_migration_decision_context.py` — `_HEAD=0010`; duplicate-block node upgraded to `target=_HEAD`, asserts both new decision indexes (DDL+flags) and exact common duplicate message.
14. `tests/gateway/test_relation_versions.py` — accepted revisions `{"0010"}`.
15. `tests/gateway/test_online_rebuild.py` — two fixture stamps + s20a observation `0010`.
16. `tests/test_learn.py` — gated `find_existing` stub accepts `*args, **kwargs` (only change).
17. `tests/test_v2b_owner_decision_belief.py` (new) — 11 nodes.

## Deviations from DETAIL (honest record)

- **`src/memory_server/application/belief_service.py` NOT edited.** `tests/gateway/test_http_beliefs.py::test_native_belief_observable_parity` pins that file byte-identical to commit `646b87f` (verified green on BASE). DETAIL's `SetBeliefCommand.caller_identity → BeliefService.set_belief` chain would break that read-only pin. Owner threading for `set_belief` is therefore done inside the existing `mcp_stdio.set_belief_tool` body (hand-written path already present at BASE), reading `_request_identity`; `SetBeliefCommand` unchanged. `BeliefService.set_belief` (library/transport-free path) remains common-only.
- **`_owner_scope(owner)` conditional kwarg.** `learn` passes `owner=` only when the caller is identified; `tests/test_cmms_series_review_gates.py` has positional-only `FactRepository.find_existing` stubs (`test_f1_synchronized_*`, `test_w7_*`) that fail on `owner=` keyword — with the conditional the anonymous path is byte-for-byte the old call and those read-only nodes stayed green (re-verified: same 2 pre-existing f1 failures only).
- Two V2B nodes (`test_v2b_set_belief_partitioned_reinforce`, `test_v2b_direct_tool_identity_forwarding`) exercise the tool path under `seam02_composition` instead of calling `BeliefService.set_belief` with identity (consequence of the belief_service pin).
- Conditional S305 stamps in `tests/test_graph_provider.py` / `tests/test_lancedb_provider.py`: left unchanged (suites not run in this env).

## Verification (isolated env as V2A: HOME/TMPDIR/XDG_CACHE_HOME under scratch, PYTHONPATH candidate src:repo, PYTHONDONTWRITEBYTECODE=1)

| Run | Scope | Result |
|---|---|---|
| A | `tests/test_v2b_owner_decision_belief.py` | **11 passed** |
| B | `tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py tests/test_migration_decision_dedup.py tests/test_migration_fact_dedup.py tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py` | 584 passed, 1 skipped, **8 failed**: 4 relation_versions env-gated `S16A_*` KeyErrors (same at BASE/V2A), `test_s204_*` + `test_s304_*` (env/dependency: `openai` missing; fail at BASE), `test_s306_*[True]` flaky in-suite (passes alone on candidate and BASE), and the new `test_migration_decision_context::test_index_blocks_active_duplicate_after_canonicalization` (assertion slice bug, fixed → rerun **3 passed**) |
| C | `test_learn.py test_fact_dedup.py test_v2_owner_fact_dedup.py test_application_memory.py test_provider_wiring.py test_llm_extraction.py test_belief_bridge.py test_belief_tools.py test_belief_integration.py test_belief_provider.py test_belief_repo.py test_application_beliefs.py test_http_beliefs.py test_get_context.py test_context_equivalence.py test_storage_layer.py test_remember.py` | 517 passed, 1 skipped, **1 failed**: `test_application_memory::test_bulk_import_is_not_published_as_a_new_tool` (0 tools enumerated; **fails identically at BASE** — pre-existing env/ordering) |
| C' | after `_owner_scope` tweak re-run subset (`test_learn, fact_dedup, v2_owner_fact_dedup, remember, belief_bridge, belief_repo, migration_decision_context, application_memory`) | 147 passed, 1 failed (same pre-existing bulk_import) |
| D | `tests/test_cmms_series_review_gates.py` + V2B | 38 passed, **2 failed** = same pre-existing f1 pair as BASE |
| E | `tests/test_v1_owner_identity.py` | 2 passed, 2 env-gated failures identical to BASE (`/scratch/report/wire`, capsule worker) — EVIDENCE_GAP |
| F | `ruff check` on all 17 changed paths | All checks passed |
| G | `git diff --check` | clean |

Not run: `gitleaks` (binary absent), provider S305 suites, full clean V1 capsule.
