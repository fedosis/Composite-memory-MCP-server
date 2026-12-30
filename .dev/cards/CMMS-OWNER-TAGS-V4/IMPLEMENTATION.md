# V4A implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE HEAD:** `2ab05784e4d366443f80ad9633fdc54987c162dc` (tree `f196833bff2130901ad08200fc7e481bfe639fac`)
**IMPL product commit:** `781b2077fac57f40c17dd71c43acc00e542a4e39` (tree `4188501be8236af8a031670dca4ae7ccf19a7ce4`)
**Route:** `opencode-go / deepseek-v4.1-flash` (author/IMPL)
**Caps:** 11 exact allowlisted paths; 662 insertions / 19 deletions = **643 net LOC** (≤700, includes contract JSON deltas); migration/head stays **0011**; active work < 1 h (≤6).
**Frozen card inputs preserved byte-identical:** `DETAIL.md` `41453c17afe719089077789e60758fee195c0ae800040eb948b919eae55051f1`; `SPEC.md` `5198afeb9b80cb86f8f3b539c4779da968644cbdc01e129edd70a1806804ebd6`; `PLAN.md` `45c6855f35174e17c1d2149acdc447eef79d3089724d6b16cdf1e4cbcd5e8ddc`; `ORCHESTRATION_PLAN.md` `fa13395ea4587a79816eb4d3a747ebc431593be91eb9459e6ed8f7acd82fa987`.
**Untouched pins:** `tests/fixtures/runtime_contracts.json` `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`; native schema hash `566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8`; plugin-dist schema/prompt hashes; `application/belief_service.py`; no `alembic/versions` or `migrations/versions` delta.

## Changed paths (11 exact allowlist paths)

1. `src/memory_server/transports/mcp_stdio.py` — `OWNER_SCOPED_GRAPH_PROJECTION_ERROR`; `semantic_search_tool`/`route_tool`/`graph_search_tool` gain trailing `all_owners: bool = False` and read `_request_identity`; identified default passes `owner_scope=identity.canonical` into `EmbeddingRouter`/`HybridRouter` (raises to `_stable_projection_errors` → `E_PROJECTION_UNAVAILABLE` envelope); `graph_search_tool` fails closed before runtime/app/graph access; `all_owners=True` or no identity → `owner_scope=None` legacy read. Docstrings byte-unchanged.
2. `src/memory_server/router/embedding_router.py` — `OWNER_SCOPED_PROJECTION_ERROR`; keyword-only `owner_scope` on `route`/`search`/`search_outcome`; first-executable guard raises before rules/embed/provider/native.
3. `src/memory_server/router/hybrid_router.py` — `OWNER_SCOPED_PROJECTION_ERROR`; keyword-only `owner_scope` on `route`/`_search_all`; guard before validation/fallback/rules/FTS/embed/vector/graph; both `route` calls forward the keyword.
4. `contracts/route.schema.json` — `input.properties.all_owners` exact boolean/default-false property after `include_inactive`.
5. `contracts/semantic_search.schema.json` — same property after `include_inactive`.
6. `contracts/graph_search.schema.json` — same property after `target_id`; `relation_type` drift left unchanged.
7. `tests/test_v4_entrypoint_eligibility.py` (new, 547 lines) — exact 6 PLAN nodes: identified default fails closed; all_owners/no-identity unchanged; routers reject `owner_scope` before backends; schemas/native proxy unchanged; deferred surfaces/errors preserved; head `0011`/no migration delta.
8. `tests/test_runtime_baseline.py` — `expected_current_mcp_tools` additions for all three tools; `PROJECTION_MIGRATION_HINT`/`OWNER_SCOPED_PROJECTION_MESSAGES`; `expected_current_mcp_entry(..., identified=False)`; contract-inventory all_owners loop widened to six tools. Live capture/fixture pins untouched.
9. `tests/test_mcp_contract_parity.py` — happy-path expected call passes `identified=True`; strict graph nodes/edges/paths exact test and graph response-schema test assert the exact `E_PROJECTION_UNAVAILABLE` envelope.
10. `tests/test_v1_owner_identity.py` — `_ALL_OWNERS_TOOLS` widened to six names only.
11. `tests/test_v2c_owner_retrieval.py` — `all_owners` allowed set widened to six names in the schema assertion only.

## Deviations / implementation notes (honest record)

- **Router guards placed after existing docstrings.** DETAIL sketches the guard immediately after the signature; it is inserted as the first executable statement after the unchanged docstring so docstrings remain byte-identical (no dead docstring literal). Execution still precedes every backend/rule/validation step; DETAIL behavior and node assertions are fully met.
- **New test line wrap for lint.** Two long hash assertions from the DETAIL snippet (`test_v4_tool_schemas_all_owners_and_native_proxy_unchanged`) were wrapped in parentheses to satisfy `ruff` E501 (120 cols); expressions and expected digests are unchanged.
- **Pre-existing / environment-gated observations** (not product regressions; compared on BASE `2ab0578` in scratch worktree where noted):
  - `tests/test_router_integration.py::TestMCPSemanticSearchTool` two spawn-server nodes fail identically on BASE (non-JSON response in isolated env; BASE log `34f1756e...`).
  - `tests/test_v1_owner_identity.py` two nodes fail identically on BASE (clean capsule/scratch absent, `EVIDENCE_GAP`; BASE log `582c6e4c...`).
  - `tests/test_runtime_baseline.py` 44 C00 no-client-id setup errors match stated baseline; suite totals 64 passed / 42 skipped / 44 errors (oracle env absent).
  - `CMMS_C00_ORACLE` absent: `test_mcp_contract_parity.py` oracle comparisons (including modified happy/strict graph nodes) are skipped; contract pins are additionally exercised directly by new V4 nodes (`EVIDENCE_GAP`, not PASS).
  - `tests/test_profile_migration.py`: full-order suite had 7 failures; `s204`/`s304` fail identically on BASE targeted rerun; remaining failures are `E_WRITER_STATE_UNKNOWN` / order-and-env flakes (`s205`/`s207`/`s208`/`s306` variants) that pass in isolation (targeted candidate `fc5d4294...` vs BASE `87a1c92d...`; isolated `s306` node 10 passed ×3 runs).
  - `tests/test_cmms_series_review_gates.py` same 2 pre-existing `f1` failures as BASE (`base-reviewgates.log` `cdde0538...`), 27 passed.
  - `gitleaks` 1 finding = pre-existing canary `tests/gateway/test_telemetry.py:27` (`generic-api-key`), identical on BASE; no findings in changed paths.
- **STOP conditions:** none triggered. No gateway/remote_beliefs/retrieval_candidates/provider/native/plugin-dist/belief_service/model/migration/fixture/historical files edited; no scope widening; `all_owners` public surface kept.

## Verification evidence (isolated env)

Runner: `env -i HOME=<scratch>/v4-run/home TMPDIR=<scratch>/v4-run/tmp XDG_CACHE_HOME=<scratch>/v4-run/xdg PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/v4-run/basetemp-<group> ...`, cwd candidate pre-commit (BASE comparisons from detached worktree at `2ab0578` under `<scratch>/v4-run/base`). Isolated interpreter resolves `mcp 1.30.0` (FastMCP available; active shell `mcp 2.x` cannot import `mcp.server.fastmcp`).

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A | `tests/test_v4_entrypoint_eligibility.py` | **6 passed** | `1f37bb37c840845919134a833243326c2398cc5c0faf6d71082fa474cc9a0270` |
| B | router/integration/hybrid/graph/retrieval/application suites (8 files) | **185 passed, 1 skipped, 2 failed** = `TestMCPSemanticSearchTool` spawn-server env failures, BASE-identical (`base-router-two.log` `34f1756e...`) | `9b7f1f74d59a9acbdd9c960a04f46fdc18329269b114e918bb130ed164731292` |
| C | contract parity/runtime baseline/native schema/V1/V2C/V3 suites (6 files) | **64 passed, 42 skipped, 2 failed, 44 errors** = V1 2 env-gated (BASE-identical `582c6e4c...`), C00 no-client-id fixture errors, C00 oracle absent skips | `1e0c67129eb1694f995f82def78d0b300b5a7149e24316bfd8b569d5b7974b24` |
| D | `test_pr3_migration_graph`/`test_profile_migration`/`test_migration_decision_context` | **272 passed, 7 failed** = `s204`/`s304` BASE-identical + `E_WRITER_STATE_UNKNOWN`/order flakes passing isolated (see deviations) | `b94cb43d330b7ed2232a50004da2df3d37071b9b06341d2712a1ea3fe321164b` |
| E | `get_context` + gateway context equivalence/http retrieval/http beliefs | **258 passed** | `b9851d42c530ecfc18f234b4c5c7ac3792e5c8f9a4195962842b3acb860084f6` |
| F | `test_cmms_series_review_gates.py` | **27 passed, 2 failed** = pre-existing `f1` pair identical on BASE (`cdde0538...`) | `caeb652946fdf584975e5f17b27612bbf828e664f530034bf20ec36a637dca2f` |
| G | `ruff check` changed/new 8 Python paths | **All checks passed** | — |
| H | `git diff --check` / JSON parse / fixture hash / no migration delta | **clean** | — |
| I | `gitleaks dir --no-banner --redact .` | 1 pre-existing canary finding (`tests/gateway/test_telemetry.py`), BASE-identical; none in changed paths | `32e4252fc313f5d787aa012cc1b5e4bac3ee51cbeea6367a3665a50fca634b57` |
| J | BASE targeted comparators (router 2 nodes, review gates, V1, migration targeted) | recorded under `<scratch>/v4-run/evidence/base-*.log` / `targeted-base.log` | `34f1756e...`, `cdde0538...`, `582c6e4c...`, `87a1c92d...` |

No live CMMS, no push/merge/deploy, no production migration. Parent V4 is **not** complete on V4A PASS (V4B deferred).
