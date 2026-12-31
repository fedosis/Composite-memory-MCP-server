# V7 implementation record

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**Base HEAD:** `39f1d1275dad50f153af3b929b9de978ee24fc8a` (tree `a64627c42a87c4f33b43a11b2663afe26c5ac725`, schema head `0013`)
**Product commit (single):** `88be38d689f43525dabcf67e34fb4204c75d5d4d` (tree `c04ca0e6fc896c046f1f744cb1d5c07cf67a9bbc`)
**Route:** `opencode-go / deepseek-v4.1-flash` (IMPL author)
**Caps:** **19 changed product/test paths** (8 product, 11 tests; allowlisted `storage/repositories/conflict_repo.py` untouched as expected); **2220 insertions / 31 deletions = 2189 net LOC** (≤2200); **schema head `0014`**; no dependency, live CMMS, install, push or deploy; one implementation session (≤8h cap respected).
**Frozen card inputs:** `DETAIL.md` `12dfd39105eb7d6ee8dc33c8ecbb5ed9f376532bc94a8ef0c2ae4be331605b2d`; `SPEC.md` `eef7dc5d7b930da855006beeace6915f50c166901dc97446f324202f11cab1b5`; `PLAN.md` `67cc20aa9ef4ec1704914d9893ce9be972ff5c0db6d6af1c7947772ad09bc441`; `ORCHESTRATION_PLAN.md` `96cad560bb4953eb26bc390ea537d25de492eea8243a871d7886a3c4875516b4`; `THREAT_MODEL.md` `16a57a95424d8506bbd6ef632107fa90f0304e02d0ad1c566edd9b10327ffad4`.

## Changed paths (19)

Product (8):
1. `alembic/versions/0014_admin_audit.py` (new) — `admin_audit` DDL/indexes/two append-only triggers, exact-shape fail-closed upgrade, missing-table checks (`facts`/`decisions`/`beliefs`/`pending_conflicts`), downgrade refusal while audit rows exist.
2. `storage/models/admin_audit.py` (new) — `AdminAuditORM` parity (columns/CHECKs/indexes) and `after_create` DDL listeners installing both triggers on SQLite `create_all`/table create.
3. `storage/models/__init__.py` — imports/exports `AdminAuditORM`.
4. `storage/repositories/admin_repo.py` (new) — closed-table record load, target-partition collisions (facts/decisions active states; beliefs active + normalized proposition), open-pending lookup, owner-only CAS `UPDATE`, 12-column audit `INSERT`, cross-owner conflict list/payload/resolve SQL, `audit_schema_ok`.
5. `src/memory_server/application/admin_service.py` (new) — closed request parsing/validation, actor/reason bounds, concrete known_identity owner token checks, CAS/`str(version)` normalization (belief INTEGER), unchanged no-op, collision/pending preflights (collision before pending), atomic batch with shared `batch_id`/timestamp audit rows, conflict preview/apply resolve, schema re-check inside apply transactions.
6. `src/memory_server/admin_cli.py` (new) — lightweight `typer` sub-app (`owner-transfer`, `conflicts-list`, `conflicts-resolve`), exact flags, mode/ack rules, no-follow path/request checks, read-only `mode=ro&immutable=1` with WAL/journal sidecar refusal, exclusive lock only on confirm, closed JSON success/error envelopes, exit 1 handled errors / Typer 2 usage.
7. `src/memory_server/cli.py` — registers `admin` sub-app only.
8. `src/memory_server/profile_migration.py` — accepted schema revision/comment `0013` → `0014`.

Tests (11):
9. `tests/test_v7_admin_transfer.py` (new) — exact six DETAIL §6.1 nodes covering migration parity/fail-closed/downgrade/triggers/CHECKs, owner-only transfer/audit/dry-run purity/lock/schema guard, CAS/collisions/batch atomicity, idempotence/version/caps, admin conflict list/resolve/pending block, audit immutability/no ordinary surface/hash pins.
10. `tests/test_pr3_migration_graph.py` — `HEAD=0014`, snapshot skip set adds `admin_audit`, history head assertion `0014`.
11. `tests/test_profile_migration.py` — accepted head, stamped fixture and snapshot revision → `0014`.
12. `tests/test_migration_decision_context.py` — `_HEAD=0014`.
13. `tests/test_v4_entrypoint_eligibility.py` — accepted head, heads, file list adds `0014_admin_audit.py`, migration-diff allowlist → `0014`.
14. `tests/test_v4b_projection_ownership.py` — stamped fixture `0014`, accepted/heads/last-file `0014`, absence glob flips to `0015*.py`.
15. `tests/test_v4b2_graph_ownership.py` — accepted/heads/last-file `0014`, both absence globs flip to `0015*.py`, migrations/versions count remains 5.
16. `tests/test_v4b2b_gateway_identity.py` — accepted head/heads → `0014`.
17. `tests/test_v3b_fact_decision_tags.py` — accepted head/heads/`0014_admin_audit.py`; historical explicit `0013` target nodes unchanged.
18. `tests/gateway/test_relation_versions.py` — head revision constant `0014`.
19. `tests/gateway/test_online_rebuild.py` — stamped fixtures/observed revision `0014`.

## Deviations / notes

- **No scope deviations.** `storage/repositories/conflict_repo.py` was not modified (19 of 20 allowlisted paths used). No historical migrations, contracts, native/plugin schemas, MCP tools/routes/DTOs, visibility predicates or projection mappings were touched; node 6 asserts the §1.1 read-only hashes.
- **Admin repo constants:** `_AUDIT_TABLE_SQL`, `_AUDIT_COLUMNS`, `_AUDIT_TRIGGERS`, `_AUDIT_INDEX_SQL` in `admin_repo.py` are byte-equal to migration constants; node 1 asserts parity. Active fact/decision states are bound from `storage.dedup.ACTIVE_LIFECYCLE_STATES` (same three values as the frozen literal).
- **No new index/version bump:** belief collision remains preflight SELECT + Python `strip().lower()`; facts/decisions retain existing DB unique-index backstop; product version is unchanged.
- **Test additions only:** extra assertions inside the six frozen nodes cover mode-flag both/neither, Typer usage exit 2, actor/reason non-echo, 100-item success/101 rejection, and explicit colliding IDs. No allowlisted test file outside the declared list was edited.
- **Gate B/C/D/E timing note:** Gate A was re-run at the final product commit. Gate B/C/D/E ran on the same tree content for all exercised paths before a LOC-capping packaging refactor that touched only `admin_cli.py`, `admin_service.py`, `admin_repo.py` and `test_v7_admin_transfer.py`; the head-pin subset `test_v4_entrypoint_eligibility.py`, `test_pr3_migration_graph.py`, `test_migration_decision_context.py` was re-run at HEAD (24 passed) and Gate A (V7+V5+V2C) re-ran 19 passed.

## Verification evidence (isolated scratch env, disposable synthetic DBs only)

Runner: `env -i HOME=<scratch>/home TMPDIR=<scratch>/tmp XDG_CACHE_HOME=<scratch>/cache PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/...`, cwd `/home/shtorm/projects/cmms-owner-tags-candidate`.

| Group | Scope | Result | Log SHA-256 |
|---|---|---|---|
| A (final HEAD) | `tests/test_v7_admin_transfer.py` (6 new nodes) + `tests/test_v5_pending_conflicts.py` + `tests/test_v2c_owner_retrieval.py` | **19 passed** | `d29624bcf6ef54e22b45c7de2874cc373612cdbc4edbe27fc244d086aa549b71` |
| B | Write/security/regression 11 files per DETAIL §6.2 | **217 passed, 3 skipped, 1 failed** = known `bulk_import` baseline (`test_bulk_import_is_not_published_as_a_new_tool`) | `2bf0fbc3d7fb01eca9898cb527d9f9c0367f452cd6187766abd215b6aba17e2e` |
| C | Migration/head pins 10 files per DETAIL §6.2 | **607 passed, 1 skipped, 6 failed** = known baseline (`s204`, `s304` openai absent, 4 `test_relation_versions.py` S16A env) | `0fe35eecf9ce186e220a58f949761ae167eb9ee4c3aa0dcae30bc70c1b42aef3` |
| D | `test_mcp_contract_parity.py`, `test_runtime_baseline.py`, `test_native_schema_contract.py` | **50 passed, 41 skipped, 46 errors** = C00 no-client-id runtime-baseline baseline (never claimed pass) | `cea6713fe20be05412cffe0f4a407f3fdd2dd8c67b9cbae66c929a5b78701834` |
| E | `test_cmms_series_review_gates.py` | **27 passed, 2 failed** = recorded f1 pair baseline | `3d101fb1632822ac4e54e0a82c031ba49241d722a195b3a8526cd74f8785639e` |
| F | `test_v1_owner_identity.py` | **2 passed, 2 failed** (capsule/scratch wire inputs absent; env-gated V1 baseline) = **EVIDENCE_GAP** for full clean capsule, not PASS | `34f8ad945cd0e5d99b21db3dd32ca96c8791c1beb35da05728d61e2a2df879c1` |
| Recheck at HEAD | head-pin subset `test_v4_entrypoint_eligibility.py`, `test_pr3_migration_graph.py`, `test_migration_decision_context.py` | **24 passed** | `32503185dfb055ec87f02f50d0c0d8105c9ebf4acf0ca391187a5c1eb43cbd55` |
| Quality | `ruff check` all 18 changed Python paths; `git diff --check` | **clean / pass** | inline |
| gitleaks | `gitleaks dir --no-banner --redact .` | 2 pre-existing findings: `tests/gateway/test_telemetry.py:27` (`CANARY_SECRET`) and `.dev/cards/CMMS-OWNER-TAGS-V4C/IMPLEMENTATION.md:51`; triaged, neither in V7 changes | `584eb82add75f8f7368b1fecde0cd536948494f6d19d6d2a202f89c62c1c5740` |

## S3 governance and residual risk

- **Owner authorization / rulings (2026-12-31):** Option A local-only CLI over one SQLite store, concrete non-NULL `known_identity` owner tokens only (no common/ownerless transfer, no visibility/projection mapping change), reject-whole-batch collision, open-pending block + audited resolve, no automatic projection refresh (explicit `--acknowledge-projection-rebuild` + operator rebuild), batch ≤100, idempotent no-op without audit, dry-run read-only. Implemented without widening.
- **S3 gates:** DETAIL/THREAT_MODEL frozen inputs are recorded above; independent code review and separate S3 security review remain required before READY; human owner approval remains required before any production migration/release; no live CMMS or production migration was performed.
- **THREAT_MODEL residual acceptance recorded:** same-UID/file-level actor can bypass local integrity controls (including triggers/audit and CLI authorization); actor/reason are self-attested without non-repudiation; `INSERT OR REPLACE`/`DROP TRIGGER`/`DROP TABLE`/`PRAGMA writable_schema`/direct file edit bypass the append-only triggers (SQLite default `recursive_triggers=OFF`, probed); legacy lock-ignoring writers/direct DB writers are outside the lock guarantee; belief collision has no DB unique index (exclusive lock + preflight is the race guard); projections remain stale until operator rebuild after confirmed transfer; read-only admin refuses WAL/journal sidecars rather than opening them writable; rejected batches and no-ops create no audit rows and atomicity is the enforceable property.

READY locally only; independent review/security review and production authorization are outside this implementation record.

## Final-HEAD gate re-run (HEAD `1743fdea6c81a2028d043fb7450a7d3b343f2ff3`)

Re-ran full DETAIL §6.2 groups against the final product tree in the isolated runner (`env -i HOME=<scratch>/home TMPDIR=<scratch>/tmp XDG_CACHE_HOME=<scratch>/cache PATH=/usr/bin:/bin PYTHONPATH=<candidate>/src:<candidate> PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/...`, cwd `/home/shtorm/projects/cmms-owner-tags-candidate`).

| Group | Result at final HEAD | Log SHA-256 |
|---|---|---|
| A | **19 passed** (`test_v7_admin_transfer.py`, `test_v5_pending_conflicts.py`, `test_v2c_owner_retrieval.py`) | `ff99cb8705cb2794d8c8ed8f95dc0352489da9893488d210686968516c1a7091` |
| B | **217 passed, 3 skipped, 1 failed** = `test_bulk_import_is_not_published_as_a_new_tool` (known baseline only) | `0c07c33bd49aa566af46fa7a626d55542776056eff1de05ef35091525182e1c6` |
| C | **605 passed, 1 skipped, 8 failed** (run C4; deterministic known baseline 6 = `s204`, `s304` openai absent, 4 `test_relation_versions.py` S16A env; plus 2 transient writer-inventory failures `s208_fix1...` and `s306_a_refusal...`, both pass isolated) | `1018b4f1bc4f75506d176ae256ec61d3c69a4e794fce8af6eb4afe9cfd273d36` |
| D | **50 passed, 41 skipped, 46 errors** = C00 no-client-id runtime-baseline baseline only | `3e6993b1d071e4986273763592ea394beaf1919d0432a5155ac7ed08052eb712` |
| E | **27 passed, 2 failed** = known f1 pair baseline only | `476d4fe43be5c91f1fd852ee9563a71c34e95e1fbb10fd11c12e758f463e2e0f` |

Gate C flake evidence at final HEAD (no new red attributable to V7): four full Gate C runs produced 7, 10, 7 and 8 failures (`final_C.log` `2757102e4ee4782d5c73a3df5919a0195169dbbac9d08e691562948b4b07d23d`, `final_C2.log` `5e016fab00a16b234ddebf5b063ecbb5518733af0faa8d3b40faae63fde5916e`, `final_C3.log` `0f87802adbe73fcd27381d67daebe6647d4a793ab49835f582dbf86dbe051ba3`, `final_C4.log` `1018b4f1bc4f75506d176ae256ec61d3c69a4e794fce8af6eb4afe9cfd273d36`), every one containing the same deterministic 6 baseline failures and only varying extra failures in untouched `profile_migration.py` storage-lock writer-inventory paths (`E_WRITER_STATE_UNKNOWN`/`StorageLockError`). Isolated re-runs of every extra failure passed: `s207`/`s208`/`s306` probe 13 passed (`probe.log` `76aa9a2218635d4771c2d985f76a973c42700cbd8c9828989f9909c17aec5a9d`), `s206` 1 passed (`probe2.log` `7df0990ba734c4d21a197a18d75bd8f023747f01240ca90adadf71dc3c1166cd`), `s208_fix1`/`s306_a_refusal` 2 passed (`probe3.log` `ef39f7df9e29d98f05d2dee0de33baf88e66b5f1111621c6fd5935348ff73395`). No V7 test or head-pin test failed in any Gate C run.
