# V5 implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE HEAD:** `5ebaba26bfd498df74c26129efa3f2c4ded28a13` (tree `2334a9c69f0dda036a63f178c93626959b8686a9`)
**IMPL product commit:** `c0974cf7b2792318345ba35a015c456340f160f3` (tree `42973cc76817a2b5e6e97566c024015acc97c69e`)
**Route:** `opencode-go / deepseek-v4.1-flash` (IMPL author)
**Caps:** 21 exact allowlisted paths (20 PLAN paths + V4A-landing amendment `tests/test_v4_entrypoint_eligibility.py`); 1317 insertions / 30 deletions = **1287 net LOC** (≤1400, includes contract JSON deltas); migration/head **0012**; active work well under the 6 h cap.
**Frozen card inputs preserved byte-identical:** `SPEC.md` `f24dfcad08ddaee8add896574756cf542f77ebcfbd41f80a375cf94ce41fff51`; `PLAN.md` `faac57601a3588c92e325333b11c4698df4820372c16f97c7c0904860171c1eb`; `DETAIL.md` `49dc02b5663af6fa3da9f2241883f0ccc4915fbb7c069db5ba0865fab113fb68`; `ORCHESTRATION_PLAN.md` `2051f8ca26a189cb13a0ed52b3ab6dbebbaf0c328c18a84f0a67d4224260a2ad`.
**Untouched pins:** `tests/fixtures/runtime_contracts.json`; native/plugin-dist schemas; `storage/models/fact.py`, `storage/repositories/fact_repo.py`; historical migrations `0001..0011` and `migrations/versions/*`; `api/reflect.py`; `application/*`; providers/plugins/native/gateway routes/DTOs.

## Changed paths (21 exact allowlist paths)

1. `alembic/versions/0012_pending_conflicts.py` (new, 140 lines) — revision `0012`/`down_revision 0011`; transactional `_begin`, `facts` prerequisite, exact-shape create/idempotent no-op/fail-closed `RuntimeError`, exact-shape downgrade, empty table (no backfill).
2. `storage/models/pending_conflict.py` (new, 40 lines) — `PendingConflictORM` with unique `(kind, common_record_id, profile_record_id, rule)`, profile-owner/status index, status CHECK, no foreign keys.
3. `storage/models/__init__.py` — import/export `PendingConflictORM`.
4. `storage/dedup.py` — `fact_boolean_value` strict textual boolean helper (case-insensitive `true`/`false`, otherwise `None`); no change to `normalize_spo_component`.
5. `storage/repositories/conflict_repo.py` (new, 201 lines) — `ConflictRepository` constants, `record_fact_write` (indexed `dedup_key` range over `uq_facts_spo_active`, active rows, normalized S/P equality, opposite boolean object, `ON CONFLICT DO NOTHING` lifetime unique), `list_conflicts` (caller profile only, joined fact projections, status filter), `resolve_conflict` (mark-only open→resolved with reason, no memory-row writes), `E_CONFLICT_INVALID`/`E_CONFLICT_NOT_FOUND`.
6. `storage/repositories/__init__.py` — export `ConflictRepository`.
7. `src/memory_server/services/ingestion_service.py` — `_record_fact_conflicts` helper and one call at each of the 9 fact-write outcomes in `remember_in_session` (existing-refenforce/race/create), `learn` (existing/race/create), `_remote_fact` (existing/race/create), inside the caller's existing session/transaction.
8. `src/memory_server/transports/mcp_stdio.py` — `conflicts_tool` appended after `tag_tool` (`list` own-profile by status; `resolve` mark-only id+reason; identity solely from `_request_identity`; no identity → empty list / `E_CONFLICT_NOT_FOUND`; no commit on list; commit only on resolve).
9. `src/memory_server/profile_migration.py` — head comment `0012`; `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0012"})`.
10. `contracts/conflicts.schema.json` (new, 97 lines) — exact tool/input/output/definitions schema with only `action,status,conflict_id,reason`; no identity/owner/all_owners.
11. `tests/test_v5_pending_conflicts.py` (new, 693 lines) — 7 V5 nodes: migration shape/idempotence/fail-closed/downgrade, conflict detection both write orders & both boolean directions across `remember`/`learn`/remote, no-conflict cases, repeat/race/lifetime/resolved-no-reopen, mark-only resolve preserves memory rows/owner/creator, MCP tool visibility/identity/validation, contract/public-surface/outbox absence.
12. `tests/test_pr3_migration_graph.py` — `HEAD="0012"`, `pending_conflicts` snapshot skip, `"0012 (head)"`.
13. `tests/test_profile_migration.py` — accepted heads `0012`, seeded revision `0012`, snapshot revision `0012`.
14. `tests/test_migration_decision_context.py` — `_HEAD="0012"`.
15. `tests/gateway/test_relation_versions.py` — accepted revision pin `0012`.
16. `tests/gateway/test_online_rebuild.py` — seeded revisions `0012`, observations revision `0012`.
17. `tests/test_mcp_contract_parity.py` — `EXPECTED_TOOLS` appends `"conflicts"`.
18. `tests/test_runtime_baseline.py` — `EXPECTED_MCP_TOOLS` 18, `CONFLICTS_TOOL_SCHEMA`, `happy.20.conflicts` happy/invalid pins, canonical dedent, current-tool/contract-inventory helpers, `MCP_INVALID_ARGS["conflicts"]`, provenance `[:-2]`, inventory slice `[:-2]`, snapshot key set + checks.
19. `tests/test_v1_owner_identity.py` — `_seed` matrix adds `"conflicts": {"action": "list"}`; `_CONTRACT_STRIPPED` adds `"conflicts"`.
20. `tests/test_v3_canonical_tags.py` — node 5: 18 tools/`["resolve_conflict","reflect","tag","conflicts"]`, contract list includes `conflicts.schema.json` (wrapped for E501).
21. `tests/test_v4_entrypoint_eligibility.py` — head node renamed `test_v4_head_0012_migration_delta`, accepted/head `0012`, version file list adds `0012_pending_conflicts.py`, migration-delta loop becomes allowed-only `{"alembic/versions/0012_pending_conflicts.py"}`.

## Deviations / implementation notes (honest record)

- **Two corrections inside the new DETAIL test file** (product behavior implemented exactly; only the test fixture/assertion needed to match real base behavior):
  - Fault-injection trigger matched `"CREATE INDEX uq_pending_conflicts_pair_rule"` while the migration emits `CREATE UNIQUE INDEX ...`; changed to `"CREATE UNIQUE INDEX uq_pending_conflicts_pair_rule"` so the injected 0012 DDL fault actually fires and rollback is exercised.
  - `_write_remote` now accepts optional `expected_versions` and the remote-reinforce case passes `{"rr-common": 1}`. Remote ingestion enforces the fact CAS precondition (`E_PRECONDITION_REQUIRED` at base); without this the remote-reinforce path cannot be exercised. Create-path remote calls remain `{}`.
- **Lint-only formatting:** wrapped the contract file list in `tests/test_v3_canonical_tags.py` node 5 to satisfy `ruff` E501 (120 cols; identical sorted contents); added the blank line between local imports in `tests/test_v5_pending_conflicts.py` to satisfy `ruff` I001. No assertions or production behavior changed.
- **No product STOP conditions triggered:** common rows/owners/creators untouched, no owner transfer, no backfill, no outbox/worker/settings/notification changes, no new facts index (`EXPLAIN`-confirmed range scan uses existing `uq_facts_spo_active`), migration idempotent/fail-closed/atomic at head `0012`, schema not widened beyond `action,status,conflict_id,reason`, only 21 paths changed, 1287 net LOC ≤1400.
- **Pre-existing / environment-gated observations** (compared against BASE `5ebaba26` targeted log `ba07d859...`):
  - `tests/test_application_memory.py::test_bulk_import_is_not_published_as_a_new_tool` fails identically on BASE (AST scanner returns `[]`; 0/16).
  - `tests/test_cmms_series_review_gates.py` f1 pair fails identically on BASE (same 2 failures, 27 passed).
  - `tests/test_profile_migration.py` `s204` fails identically on BASE (`E_SQLITE_SCHEMA` missing snapshot tables); `s304` fails identically on BASE (`ModuleNotFoundError: openai`); `s206`/`s306` are order/env `E_WRITER_STATE_UNKNOWN` flakes and pass when rerun isolated (2 passed; earlier isolated `s306[orphan_edge]` also passed).
  - `tests/gateway/test_relation_versions.py` 4 fails are missing `S16A_BASE_ROOT`/`S16A_C1_LEGACY_ROOT` capsule env, identical KeyErrors on BASE.
  - `tests/test_runtime_baseline.py` 46 errors are the C00 no-client-id fixture/oracle-env absence (44 at V4A + 2 new `conflicts` parametrized nodes); `CMMS_C00_ORACLE` absent skips oracle comparisons (`EVIDENCE_GAP`, not PASS), while gate (a) and V3 node 5 directly pin the new tool schema/inventory.
  - Gate (g) `tests/test_v1_owner_identity.py` clean capsule absent (`/inputs/base-wire-contract.json`, `/scratch/report/wire` do not exist): **`EVIDENCE_GAP`, not PASS**.
  - `gitleaks` 1 finding = pre-existing canary `tests/gateway/test_telemetry.py:27` (`generic-api-key`); no finding in changed paths.

## Verification evidence (isolated env)

Runner: `env -i HOME=<scratch>/v5-run/final-<group>/home TMPDIR=<scratch>/v5-run/final-<group>/tmp XDG_CACHE_HOME=<scratch>/v5-run/final-<group>/cache PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/v5-run/final-<group>/basetemp ...`, cwd candidate at product HEAD `c0974cf7`. BASE comparators ran from detached worktree at `5ebaba26` under `<scratch>/v5-base`.

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A | `tests/test_v5_pending_conflicts.py tests/test_v4_entrypoint_eligibility.py` | **13 passed** (7 V5 + 6 V4) | `d00660f1f1e71569d5a1c85d6293b83cdfb7d7168e61e6495dfae3d7c7d0ad1a` |
| B | application/learn/lifecycle/pr13/V2 owner suites/V3 `-k "not benchmark"` | **115 passed, 2 skipped, 1 failed** = pre-existing `bulk_import` BASE-identical | `1bc5d58420abe8ca02f4c0cfb872f24544148c612da7e869353909e1df0c90c2` |
| C | pr3/profile migration/decision-context/fact-dedup/decision-dedup | **309 passed, 1 skipped, 4 failed** = `s204`/`s304` BASE-identical + `s206`/`s306` `E_WRITER_STATE_UNKNOWN` flakes (isolated rerun **2 passed**) | `16c5dd3ad9610c76c246c77d520d42c83a2294d95cbb01bdf214b9e0cab98107`; iso `f1c25e5bc8cdd67fafb88b01b27f46a514cc3e328eba497c480d3fe77b4adf45` |
| D | gateway http-ingestion/mutation-uow/idempotency-crash/relation-versions/online-rebuild | **346 passed, 4 failed** = missing S16A capsule env, BASE-identical | `e6597a24cb7c2abae414976fa726b14c5e82df630f8055a1f258923fe74c7de5` |
| E | contract parity/runtime baseline/native schema contract | **50 passed, 41 skipped, 46 errors** = C00 no-client-id errors, oracle absent skips | `fe4b31624dfc9ef751df2cb74827d34b57c456638fc0b9a33d1ec87d627068bd` |
| F | `tests/test_cmms_series_review_gates.py` | **27 passed, 2 failed** = pre-existing f1 pair, BASE-identical | `8f6412b624c6f49baa7319a7f86119cfa0fa0af6ed938feac1429d9e0352008b` |
| G | BASE `5ebaba26` targeted comparator run | same 9 pre-existing failures; s306 isolated pass | `ba07d85972edd8964552ce8fe4ccfe9a8eabbc480700d5df849c620322d3b1b6` |
| H | `ruff check` exact 20 changed/new Python paths | **All checks passed** | `82b3e6a6c090a57601d22943bd23fca9218d1031dbe5a7b754092f9a156b4f18` |
| I | `git diff --check` / `contracts/validate_schemas.py` | clean / all schemas valid | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`; `172d5b68ef2ab6f17d16fb3cedb817b6b802456d4aa424557ad81f1a499c8b7f` |
| J | `gitleaks dir --no-banner --redact .` | 1 pre-existing canary finding (`tests/gateway/test_telemetry.py:27`), none in changed paths | `35341458afc76b9f20dff7725579337d4db71bc5e946428549c7d4a632f6c8bb` |
| K | V1 clean capsule gate (g) | **not run — capsule paths absent (`EVIDENCE_GAP`, not PASS)** | — |

No live CMMS, no push/merge/deploy, no production migration. Parent V5 acceptance does not imply S3/admin visibility, notification windows, or transfer of any common row/owner.
