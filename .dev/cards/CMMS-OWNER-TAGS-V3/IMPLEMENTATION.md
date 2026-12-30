# V3A implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE:** `9ba7ee050d7334e65b4a8a08a9348275e06e023a` (tree `f6660816609346a5c7e3e2001460b59ecec16e6b`)
**IMPL product commit:** `51d67a22f7693aca40acca29b1156235ab46d659` (tree `894c55b9314a55df93c739bcc113674e4ddc3bf6`)
**Route:** `opencode-go / deepseek-v4.1-flash` (author/IMPL)
**Caps:** 23 exact allowlisted paths; 1660 insertions / 71 deletions = **1589 net LOC** (≤1600, includes contract JSON); migration/head **0011** only.
**Frozen card inputs preserved byte-identical:** `DETAIL.md` `12f7c5118aced414a731c1e11c1a563fe052e5fdbaed7b94f437c3f0e5c18fa9`; `SPEC.md` `0e3bddb1f2ee7bf6b1e1801bac0f1c739495e8e5f81951b1f78c199648b3518e`; `PLAN.md` `f63b56239ed52b0d825d5048d83dc3b7cd05ecfe28a5b11b13939dbaaab59771`; `ORCHESTRATION_PLAN.md` `03c667fc481d7d866efa71e3ad110aa71fc156cc8cdca9260981f2bf1bf2125a`.

## Changed paths (23 exact allowlist paths)

1. `alembic/versions/0011_canonical_tags.py` (new) — canonical tag tables/indexes, exact ORM DDL/shape/FK validation, no-merge deterministic uuid5 backfill, fail-closed malformed/incompatible rejection, idempotent re-upgrade, precreated empty/seed handling, transactional fault rollback, drop-only downgrade.
2. `storage/models/tag.py` (new) — `TagORM`, `TagAliasORM`, `BeliefTagORM` exact columns/indexes/foreign keys.
3. `storage/models/__init__.py` — exports new ORM models.
4. `storage/repositories/tag_repo.py` (new) — `TagRepository` resolve/create/rename/add_alias/membership/display API, normalization, error taxonomy with candidates.
5. `storage/repositories/belief_repo.py` — resolved/unresolved tag predicates pre-LIMIT in FTS5 and LIKE, canonical display overlay on read/search, legacy mirror fallback preserved.
6. `storage/repositories/__init__.py` — exports `TagRepository`.
7. `src/memory_server/providers/sqlite_provider.py` — `create_in_transaction(..., belief_tag_ids=...)`; diagnostics topic filter canonical/legacy JSON fallback with alias resolution and canonical display.
8. `src/memory_server/services/ingestion_service.py` — canonical tag-id merge in `reinforce_belief_item`; learn create paths resolve/drop unresolved/ambiguous tags, write canonical mirror, memberships, outbox canonical names.
9. `src/memory_server/transports/mcp_stdio.py` — `set_belief_tool` strict JSON tag validation + resolve-before-write error codes; new `tag` MCP tool after `reflect`.
10. `src/memory_server/profile_migration.py` — accepted head `0011` and comment.
11. `contracts/tag.schema.json` (new) — exact V3A tool input/output contract; no identity/owner fields.
12. `tests/test_v3_canonical_tags.py` (new) — 7 required nodes incl. env-gated benchmark.
13. `tests/test_pr3_migration_graph.py` — head `0011`; `_snapshot` excludes tag tables.
14. `tests/test_profile_migration.py` — head pins `0011`.
15. `tests/test_migration_decision_context.py` — `_HEAD` `0011`.
16. `tests/gateway/test_relation_versions.py` — accepted revision `0011`.
17. `tests/gateway/test_online_rebuild.py` — stamped/expected revision `0011`.
18. `tests/test_v2b_owner_decision_belief.py` — 0010-only nodes explicitly target `0010`; parity node stays `head`.
19. `tests/test_lifecycle_p3.py` — narrow Docker/Infra tag registration before direct tool call only.
20. `tests/test_pr13_atomicity.py` — narrow `server-tag` registration before server tool call only.
21. `tests/test_mcp_contract_parity.py` — `EXPECTED_TOOLS` gains trailing `tag`.
22. `tests/test_runtime_baseline.py` — trailing `tag` tool/schema/inventory/happy+invalid synthetic snapshot expectations; historical 16-tool fixture pins preserved.
23. `tests/test_v1_owner_identity.py` — clean-capsule contract-stripped `tag` allowance and seed/wire matrix entry.

## Deviations / implementation notes (honest record)

- **Resolved-term legacy fallback binds canonical name.** DETAIL §4 sketch appends `(tag_id, raw)`; §10 node 4 additionally requires `["production"]` (alias -> `prod`) to return the same rows as `["prod"]`, including raw legacy rows whose mirror contains `"prod"` and no `belief_tags` rows. To satisfy both, resolved terms bind the resolved canonical name to the guarded legacy branch, while unresolved terms bind the requested string (`raw0 == requested`) as required by fold (3) and V2C literals. Behavior matches all DETAIL assertions; noted for reviewer.
- **Runtime baseline synthetic digest assertion.** Because live capture now has two synthetic entries absent from the frozen fixture (`happy.19.tag`, `invalid.tag`), `test_baseline_snapshots_were_produced_by_real_transports` compares the fixture-keyed live subset digest to the expected fixture digest, then asserts the synthetic entries separately (as directed for the synthetic surface).
- **No product-scope column added.** Benchmark compares candidate tag/owner predicates against the disposable baseline scope-column schema only; all Q1–Q4 result sets match, thresholds pass.
- **Pre-existing / environment-gated observations** (not product regressions; see evidence table): `test_application_memory::test_bulk_import...` fails identically on BASE; `profile_migration` s204/s304 fail on BASE, and three additional E failures in full-suite order (`E_WRITER_STATE_UNKNOWN`) pass in isolation on both candidate and BASE; `gateway/test_relation_versions` four failures are missing `S16A_*` env gates; runtime-baseline fixture errors are the pre-existing C00 no-client-id transport condition (42 on BASE vs 44 on candidate = 2 new trailing `tag` parametrized nodes); V1 capsule absent; C00 oracle env absent; graph/lancedb stale-stamp suites not selected.

## Verification evidence (isolated env)

Runner env: `env -i HOME=<scratch>/v3-run/home TMPDIR=<scratch>/v3-run/tmp XDG_CACHE_HOME=<scratch>/v3-run/xdg PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/v3-run/basetemp-<group> ...`, cwd candidate (BASE comparisons from `git archive 9ba7ee0` at `<scratch>/v3-base`). Isolated interpreter resolves `mcp 1.30.0` (fastmcp available).

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A1 | `tests/test_v3_canonical_tags.py -k "not benchmark"` | **6 passed** (1 deselected) | `7b8b01e1c77ccc79aaa17486acaa7fe7ef78822efee47821e790efb5f265df87` |
| A2 | benchmark with `V3_RUN_BENCHMARK=1` | **1 passed**; medians ms q1_facts 3.11/2.27, q1_beliefs 3.78/3.53, q2_facts 3.66/3.77, q2_beliefs 4.36/4.37, q3 4.83/4.62, q4 5.01/4.75 (cand/base); all thresholds + Q3/Q4 ≤50ms pass | `be9f81ecdafd6ac49bc9f1fbc3236c03a6b0d758884b3d637fb440573de078dd` |
| B | belief repo/provider/tools/models/integration/bridge/lifecycle/conflict/reflect + application beliefs | **277 passed, 1 skipped** | `9dc5299918ae2b130d2e35f49afb14d514bb249c06420dfa02a3cc0a678fbe31` |
| C | learn/application memory/provider wiring/lifecycle_p3/pr13_atomicity | **134 passed, 2 skipped, 1 failed** = pre-existing `test_bulk_import_is_not_published_as_a_new_tool` (BASE single-test fails identically, log `7292e35e6c3e46af3a01bf257f43b9121d046074ed75a1267db07718f7f204cc`) | `bbdde5262d4deb5b5212c83636cbea0168934fa7ad9faa905772e083c5049c29` |
| D | v2b/v2c owner retrieval, get_context, context equivalence, retrieval filter/application | **90 passed, 1 skipped** | `d5d836397cdb3e25066c97fd9ba593fea5d14737e81ebe097d91213d10a43d36` |
| E | pr3 migration graph/profile/migration decision/dedup/fact dedup/v2b/v2 fact dedup | **329 passed, 1 skipped, 5 failed**: s204 + s304 fail on BASE targeted (`995c4af3...`); s4_03 + two s306 pass in isolation on candidate (`3399ed29...`) and BASE (same 9 passed), full-order `E_WRITER_STATE_UNKNOWN` env/order flake | `a7a65f6a46534391452d4845682d679a97da6433ab22c2f16fe821893f79ae4a` |
| F | gateway relation_versions/online_rebuild/http beliefs/ingestion/diagnostics | **548 passed, 4 failed** = env-gated missing `S16A_BASE_ROOT`/`S16A_C1_LEGACY_ROOT` | `8073481b8df6e7ff6602691f10c5d3db8f89a59a82d1468cfb45f99d74c194cf` |
| G | mcp_contract_parity/runtime_baseline/native_schema_contract | **50 passed, 41 skipped, 44 errors**; BASE same suite **50 passed, 41 skipped, 42 errors** (`470c85c7...`); errors are pre-existing runtime fixture (`remember` non-JSON/no client-id), +2 new tag params | `b15103805390bcd1c11e6efd6b36468a2fa76df59824183eb6accb92c7ffde8e` |
| H | cmms series review gates | **27 passed, 2 failed** = same pre-existing f1 pair as BASE (`f69ce8c5...`) | `d9417701a00d49455f8a0eda29c3407d1cc44c762b77118b692b1524f35b4015` |
| I | v1_owner_identity | **2 passed, 2 failed** = V1 clean capsule / `/scratch` absent, same `EVIDENCE_GAP` class as V2C record | `82eceaddb03be75c33e61252af6182b3ef493e14353c5ddbb50893ec336bdda2` |
| J | `ruff check` all 22 changed/new Python paths | **All checks passed** | — |
| K | `git diff --check` / staged pre-commit check | **clean** | — |
| L | `gitleaks dir --no-banner --redact .` | 1 finding = pre-existing canary `tests/gateway/test_telemetry.py:27` (`generic-api-key`), not a changed path; no V3A findings | `71a1ca6894519caac5eef40d1532239a7e46039594fc51428bb0a12a27f09d28` |

No live CMMS, no push/merge/deploy, no production migration. Stopped at DETAIL boundaries (no read-only path edited).
