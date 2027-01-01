# V2A implementation record (review candidate)

**Subject:** `/home/shtorm/projects/cmms-owner-tags-candidate`
**BASE:** `79bc779648ef4336f160d35f3dea3b7926ab9fa7` (tree `9177bedf5282f052c61bbb4eb4206cf27a6a4c7f`)
**IMPL commit (review candidate):** `22a61bc` (one commit over BASE; 13 product/test files, +648 net LOC)
**Author route (observed):** `opencode-go / deepseek-v4.1-flash` (owner directive "Продолжай пока на deepseek")

## Changed paths (13 of 14 allowed)

1. `storage/models/fact.py` — old index name kept, now non-unique; two partial unique owner indexes added.
2. `alembic/versions/0009_owner_fact_dedup.py` (new) — shapes (a) old→new swap and (b) exact new trio no-op;
   strict anchored DDL + PRAGMA validation; transactional; downgrade refuses cross-owner active collisions.
3. `migrations/versions/b2f3a4c5d6e7_add_fact_dedup_key.py` — only `upgrade()` ORM-precreated bridge: recognises the
   exact new index trio (DDL, `index_list` unique/origin/partial, `index_xinfo` key columns) before old validation;
   no new `assert`, no annotated empty-list declarations.
4. `storage/repositories/fact_repo.py` — `find_existing(..., *, owner: str | None = None)` filters `owner IS NULL` / `owner = :owner`.
5. `src/memory_server/services/ingestion_service.py` — `remember_in_session` derives `owner` from `caller_identity`,
   passes it to first lookup and race reload; IntegrityError dedup branch only on exact
   `SQLITE_CONSTRAINT_UNIQUE` + exact message for the partition, reload/keeper-owner/key match, else bare `raise`.
6. `src/memory_server/profile_migration.py` — head literal/comment `0008` → `0009`.
7. `tests/test_pr3_migration_graph.py` — HEAD pin 0009, `_assert_head` asserts the exact index trio.
8. `tests/test_profile_migration.py` — S203 head pin `{"0009"}`, S305 synthetic stamp and expected revision `0009`.
9. `tests/test_migration_decision_context.py` — `_HEAD="0009"`.
10. `tests/gateway/test_relation_versions.py` — accepted-revision trio pin `{"0009"}`.
11. `tests/gateway/test_online_rebuild.py` — both head fixture stamps and the s20a observation `("ok","0009",[])`.
12. `tests/test_v1_owner_identity.py` — only `_check_remember_transaction` / `_check_remember_caller_uow`:
    upgrade target `head`, `find(self, *args, **kwargs)` patch stubs, V2A semantics (winner desk-a kept,
    loser desk-b gets own row, reinforces only own row). Search-before-cutoff section and `/inputs` wire
    contract usage untouched.
13. `tests/test_v2_owner_fact_dedup.py` (new) — 10 test nodes: upgrade/create_all parity + forced resolver;
    precreated bridge exact trio and fail-closed variants; DDL fault atomicity; malformed old index rejection;
    downgrade collision atomicity; safe downgrade restore; owner-partitioned remember + inactive reuse;
    same-owner race / cross-owner writes; non-dedup IntegrityError propagation (same object);
    FTS + LIKE scoped SQL-before-limit under a high-rank distractor.

## Deviation from DETAIL (honest record)

**Allowed path 14 (`tests/test_cmms_series_review_gates.py`) left unmodified.**
Before editing, the two f1 nodes were already failing on BASE `79bc779` in the isolated environment:
`test_f1_fresh_and_upgraded_schema_have_same_fact_contract` and
`test_f1_real_provider_upgrade_remember_learn_and_reinforce` fail because the shared fixture is upgraded
only to `b2f3a4c5d6e7` (no `owner`/`creator_kind` columns) while the ORM model (V1 candidate) already has them;
upgrading that fixture to head is not supported (0006 wants `skills`, absent in the b2-era fixture).
A trio-assertion edit would not turn the node green and the fixture path is out of V2A scope; the file was
therefore left byte-identical to BASE. After V2A the same two nodes fail identically (same failure, no new red).
This is a **pre-existing V1 candidate test debt**, recorded here for a separate fix.

## Verification (isolated env: `HOME/TMPDIR/XDG_CACHE_HOME` under scratch, `PYTHONPATH` = candidate `src:repo`, PYTHONDONTWRITEBYTECODE=1)

Commands run from `/home/shtorm/projects/cmms-owner-tags-candidate` with the system venv python (`/home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>`).

| Run | Scope | Result |
|---|---|---|
| A | `tests/test_v2_owner_fact_dedup.py` | **10 passed** |
| B | `tests/test_fact_dedup.py tests/test_pr3_migration_graph.py tests/test_migration_fact_dedup.py tests/test_migration_decision_context.py tests/test_get_context.py tests/gateway/test_context_equivalence.py` | **123 passed, 1 skipped** (combined with A: 133 passed, 1 skipped) |
| C | `tests/test_profile_migration.py -k "s203 or s305"` + `tests/gateway/test_online_rebuild.py -k "s20a"` | **83 passed** (224 deselected) |
| D | `tests/test_storage_layer.py tests/test_learn.py tests/gateway/test_http_ingestion.py tests/test_fact_dedup.py tests/test_pr3_migration_graph.py tests/test_retrieval_filter.py tests/test_application_retrieval.py` | **168 passed, 1 skipped** |
| E | `tests/test_cmms_series_review_gates.py` | 27 passed, **2 pre-existing failures** identical on BASE (see Deviation) |
| F | `tests/gateway/test_relation_versions.py` (+ get_context/context_equivalence) | 277 passed, **4 env-gated failures (KeyError S16A_BASE_ROOT / S16A_C1_LEGACY_ROOT)** — capsule env vars unavailable here |
| G | `tests/test_v1_owner_identity.py` | 2 passed; `test_no_id_wire_matrix` fails `FileNotFoundError: /scratch/report/wire`; `test_identified_remember_sqlite_search` fails at the worker stage exactly on BASE (`child.returncode == -15`) — needs the clean V1 capsule; my amended helpers verified separately: `_check_remember_transaction(fault=True)` passed, and `_check_remember_caller_uow` harness returned **UOW HELPER PASS** |

- `ruff check` on all 13 changed Python paths: **All checks passed**.
- `git diff --check`: clean.
- `gitleaks`: not run here (no gitleaks binary observed in the isolated env).

## Known gaps / not claimed

- No production/live DB, no install, no push, no merge, no schema migration on any live store.
- Full `tests/gateway/test_online_rebuild.py` / `tests/test_profile_migration.py` full files not run (only the pinned subsets above); `tests/test_v1_owner_identity.py` full capsule gate remains EVIDENCE_GAP here.
- Rollback rehearsal performed only on synthetic DBs by the new tests.
