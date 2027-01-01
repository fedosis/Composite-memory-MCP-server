# V2C implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE:** `66e5d6b7dc2b7a1023c0925a9f76fd424767a941` (tree `dea92a618c4661a1341cacd40432790cd04cda9f`; V2B docs head over product `0e8e9ed`)
**IMPL product commit (review candidate):** `c7302526d9fc71dc2eeaa4c17deb61fc7669a9df` (tree `e66c98e099fd6937b8d1bc05d0548101afdfd121`; 18 files: 17 tracked + 1 new; 1239 insertions / 103 deletions = **1136 net LOC**; ≤18 paths / ≤1200 net LOC / ≤8h caps)
**Author route (observed):** `opencode-go / deepseek-v4.1-flash` (owner directive)
**Migration/head:** unchanged **`0010`** (`alembic/` and `migrations/` untouched).

Frozen card inputs preserved byte-identical (SHA-256):
`SPEC.md` `9cd341a2bd650e9d622a8f614453c1b5cf51a386879eab4a441cabdc507e26a0`;
`PLAN.md` `bc7557bd69a9c5b1cb55fab5a4dbfecf7bea270156b33221962c459989c7b24e`;
`ORCHESTRATION_PLAN.md` `0e3cd8fb8ad34ff7b842805fec64aa39ed34255e42f2893d0ec05c04cc34075a`;
`DETAIL.md` `a355dbd5c311b7431f92fc397a25b2cb552dc0ff72d0b259ef38b346a0269bbe`.

## Changed paths (18 exact allowlist paths)

1. `src/memory_server/transports/mcp_stdio.py` — imports `response_row`; trailing `all_owners=False` on `search_tool`/`get_context_tool`/`get_belief_tool`; identity forwarding from `_request_identity` (no docstring changes; `get_context_tool` now forwards `caller_identity` to `ContextCommand`).
2. `src/memory_server/application/contracts.py` — `SearchCommand`/`ContextCommand` append `caller_identity` and `all_owners`; `GetBeliefCommand` unchanged.
3. `src/memory_server/application/retrieval_service.py` — derives `owner_scope` from `command.caller_identity` unless `all_owners`; forwards both keywords.
4. `src/memory_server/application/retrieval_candidates.py` — `_resolve_rows`/`resolve_semantic`/`resolve_graph` accept and forward `owner_scope`.
5. `src/memory_server/api/get_context.py` — keyword-only `owner_scope`/`all_owners`; validation conflict; scoped lexical/legacy/decision/canonical paths; owner-partitioned decision dedup key; owner metadata in packaged facts/decisions.
6. `src/memory_server/api/search.py` — `all_owners` + conflict validation; `response_row` metadata for scoped/all-owners reads.
7. `src/memory_server/api/retrieval_filter.py` — added `response_row`; moved `deterministic_vector_id` import inside `retired_vector_ids` (see deviations).
8. `src/memory_server/providers/sqlite_provider.py` — `FactRow` owner fields; `resolve_fact_rows(..., owner_scope=...)` predicate in active-indexed, active non-indexed, inactive `ROW_NUMBER` inner query (keeps `INDEXED BY uq_facts_spo_active`); `search_decisions`/`search_beliefs` forwarding; `_record` strip unchanged.
9. `storage/repositories/fact_repo.py` — unified FTS projection with `owner`/`creator_kind`, predicate-only `_scoped_fts_sql`, owner attrs on both scoped/unscoped FTS rows; LIKE predicate unchanged.
10. `storage/repositories/decision_repo.py` — `search` keyword-only `owner_scope` / `active_only` SQL predicates before `ORDER BY`/`LIMIT`.
11. `storage/repositories/belief_repo.py` — full FTS projection + nullable pre-limit SQL filters; `json_each(tags)` exact any-of membership; JSON-decoding row mapping (`_fts_belief`, fixing the pre-existing ValidationError fallback); LIKE parity predicates in SQL; removed `_apply_filters`; `find_active_exact` byte-identical.
12. `tests/test_v2c_owner_retrieval.py` (new) — six required nodes covering scoped/all-owners search, partitioned decision dedup, secondary lanes pre-limit + EXPLAIN plan, belief FTS/LIKE parity, service/tool identity + schema, no-identity legacy visibility/shape.
13. `tests/test_v1_owner_identity.py` — `_contract` narrows only the `all_owners` allowance on `search`/`get_context`/`get_belief` (strips it before baseline hash); identified search rows assert owner metadata.
14. `tests/test_runtime_baseline.py` — `expected_current_mcp_tools`/`expected_current_contract_inventory` add `all_owners`.
15. `contracts/search.schema.json` — `all_owners` input property.
16. `contracts/get_context.schema.json` — `all_owners` input property.
17. `contracts/get_belief.schema.json` — `all_owners` input property.
18. `contracts/common.schema.json` — optional `owner`/`creator_kind` on fact/belief response definitions.

## Deviations / implementation notes (honest record)

- **`api/retrieval_filter.py` lazy projection import.** Adding `response_row` made `api/get_context.py` import `api/retrieval_filter.py` at module load; its pre-existing top-level `from memory_server.projection_rebuild import deterministic_vector_id` pulled `memory_server.runtime.runtime`, breaking the read-only import-boundary tests (`test_application_memory::test_application_package_imports_without_transports_or_optional_backends` and `...builds_from_a_provider_without_importing_the_runtime`). The import was moved into `retired_vector_ids` (its only consumer) inside the allowlisted file; both import-boundary tests pass. All other DETAIL sections implemented as written.
- **`_fts_belief` called as module helper** (DETAIL section 4 defined it as a module helper; its sketch wrote `self._fts_belief`). Module call used.
- **Belief FTS nullable binds** use the DETAIL SQL verbatim (`:owner_scope` etc. bound as `None` when absent); unscoped fact/resolver SQL emits no owner predicate/scope bind.
- **No schema/migration/route/gateway/plugin/belief_service edits**; no read-only suite edited. `tests/test_application_retrieval.py` / `tests/test_application_beliefs.py` C07/C08 env-gated (skipped); C07 exact-fields `SearchCommand` assertion remains a known pre-existing oracle re-baseline requirement if a capsule is supplied.

## Verification (isolated env: `env -i PATH=<venv>:/usr/local/bin:/usr/bin:/bin HOME/TMPDIR/XDG_CACHE_HOME=/home/shtorm/.hermes/cache/scratch/v2c-run/{home,tmp,xdg} PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/v2c-run/basetemp*; cwd=<candidate>)`

| Run | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A+B | `test_v2c_owner_retrieval.py` + `test_get_context.py` + `test_context_equivalence.py` + `test_retrieval_filter.py` + `test_application_retrieval.py` | **6 passed** new nodes; combined **79 passed, 1 skipped** (C07 env-gated skip) | `8f12b6fc35f8ed20716f2aaa381bf59e2f7d7b2c7d90304c8c0e5db66363e5c1` |
| C | `test_mcp_contract_parity.py`, `test_runtime_baseline.py`, `test_application_memory.py`, `test_provider_wiring.py`, `test_belief_tools.py`, `test_belief_repo.py`, `test_belief_provider.py`, `test_belief_integration.py`, `test_belief_bridge.py`, `test_application_beliefs.py`, `gateway/test_http_beliefs.py`, `test_v2_owner_fact_dedup.py`, `test_v2b_owner_decision_belief.py` | **384 passed, 42 skipped, 1 failed, 42 errors**. Failure = `test_bulk_import_is_not_published_as_a_new_tool`; errors = `test_runtime_baseline` fixture (`remember` call returns non-JSON because `memory-server serve` has no `--client-id` in the C00 harness, so every direct-MCP call returns `_ID_REQUIRED`). **BASE `66e5d6b` same-env slice (`test_runtime_baseline.py` + `test_application_memory.py`): 23 passed, 1 failed, 42 errors — identical failures/errors** (log `a8b8fea332cfe024a14cc1ff920c76a903914cd5b31732326fd7552a91335697`). `test_mcp_contract_parity.py` separately: **44 passed, 41 skipped**. Recorded as pre-existing/BASE-identical + `EVIDENCE_GAP`, not PASS for runtime baseline. | `31d1e38c1a323bbc9449428504dd4a5fb08820a37dda40c35e539adc643e18d8` |
| D | `test_pr3_migration_graph.py`, `test_migration_decision_context.py`, `test_migration_decision_dedup.py`, `test_migration_fact_dedup.py`, `test_settings.py` | **214 passed, 1 skipped** | `7398d6c8997f059ee8c701ec3b6da019816937b01d6fc3e6b2aadc33ef7460cd` |
| E | `test_v1_owner_identity.py` (clean capsule) | **2 passed, 2 env-gated failures** (`test_no_id_wire_matrix` `/scratch/report/wire` absent; `test_identified_remember_sqlite_search` capsule child killed) — identical to V2B record / BASE environment `EVIDENCE_GAP`; not PASS. V1 clean capsule absent. | `53611fe18aab925ac808693b8352c72ed76db72495a53c24a22ede875f02d9c6` |
| F | `test_cmms_series_review_gates.py` | **27 passed, 2 failed** = same pre-existing BASE `test_f1_*` pair (`no such column: facts.owner` on an un-upgraded fixture DB); matches V2B record. | `aab22656e50cac31af42e42114ea1722562d9cca74db62e0fef9ad0f934895f7` |
| G | `ruff check` on all changed Python paths | **All checks passed** | — |
| H | `git diff --cached --check` (and `git diff --check` pre-commit) | **clean** | — |
| I | `gitleaks dir --no-banner --redact .` | 1 finding: pre-existing `generic-api-key` canary in `tests/gateway/test_telemetry.py:27` (`CANARY_SECRET = "REDACTED"`), not in changed paths; no V2C findings. | `logs/gitleaks.json` |

Not run: full clean V1 capsule (`EVIDENCE_GAP`), C07/C08 capsules (`EVIDENCE_GAP`/skipped), live CMMS, push/deploy.
