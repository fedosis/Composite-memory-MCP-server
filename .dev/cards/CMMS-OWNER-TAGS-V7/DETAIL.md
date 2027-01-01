# CMMS-OWNER-TAGS-V7 DETAIL — administrative owner transfer, append-only audit and admin pending-conflict CLI (S3)

**Status:** DETAIL + THREAT_MODEL authoring only. No product/test/contract writes, no commits. **Subject:** clean `/home/shtorm/projects/cmms-owner-tags-candidate` at HEAD `39f1d1275dad50f153af3b929b9de978ee24fc8a`, tree `a64627c42a87c4f33b43a11b2663afe26c5ac725`, schema head `0013` (`alembic/versions/0013_fact_decision_tags.py:7-8`; `src/memory_server/profile_migration.py:374` accepts only `0013`). Working tree has only the untracked V7 planning card dir; product/test tree is clean at 39f1d12 (V4C commits 4042c288 + 4b47af6a + docs 07f60a3/439aa91/39f1d12 landed; head stays 0013). **Card inputs:** SPEC `eef7dc5d7b930da855006beeace6915f50c166901dc97446f324202f11cab1b5`, PLAN `67cc20aa9ef4ec1704914d9893ce9be972ff5c0db6d6af1c7947772ad09bc441`, ORCH `96cad560bb4953eb26bc390ea537d25de492eea8243a871d7886a3c4875516b4`. **Risk:** S3. **IMPL route:** `opencode-go / deepseek-v4.1-flash` after PLAN APPROVE + DETAIL APPROVE + THREAT_MODEL APPROVE and the recorded owner authorization of the new local admin contract (2026-12-31). **Caps (SPEC rev 1 and ORCH 96cad560 agree):** 20 editable paths, ≤2200 net product+test LOC, ≤8 active-work hours. V7 is approved at e83b2e3 and re-based to V4C HEAD 39f1d12 without scope change.

This DETAIL freezes the exact mechanisms left open by PLAN: migration/ORM DDL and trigger parity, repository/service APIs and SQL, CLI flags/schema/output/exit codes, head-pin diffs, test nodes and gate commands. All cites below were re-verified at HEAD `39f1d12` (V7 approved at `e83b2e3`; V4C landed as 4042c288 + 4b47af6a + docs 07f60a3/439aa91/39f1d12; scope unchanged).

## 1. Verified baseline at HEAD 39f1d12 (re-based from approved e83b2e3)

### 1.1 Frozen source hashes (SHA256)

| File | SHA256 |
| --- | --- |
| `pyproject.toml` | `0c378e9d38c9bce6973036d6d696550b7cff421a127fef9396cc04fb1b3305a1` |
| `src/memory_server/cli.py` | `f4b9b2b2d0738bc4afdc2d34f19f8952c34e4f2e76fc349a6aea864036b0aa99` |
| `src/memory_server/profile_migration.py` | `3dcf0d3a051c8cdac139f6cbf8c072901c1e4039e47ee1cbf20b3cddd3c63f69` |
| `src/memory_server/storage_lock.py` | `b4091a8acf95cc1b3c45a34eb31195e1fa5ef3c89d353c78f5ff41e8e7d0a31d` |
| `storage/repositories/conflict_repo.py` | `395e5e68e0b12a0f0731b3cb505f3213ccc506cba6a2e7a4739ca820cee56035` |
| `storage/models/fact.py` | `63f8d121d8d0d2f0ac7f54840e007b689345e4c1eb4ce63970a89c89ecaae9ee` |
| `storage/models/decision.py` | `13cfae97ee7ff94a15b85cd491cd57aba391dee144f0931395113758787a7cbf` |
| `storage/models/belief.py` | `bf72d847e7f5adf8c5ad5e9a189ba9951e529764bf133193d2f9f7fbbb6b8502` |
| `storage/models/skill.py` | `9dfecdcbecf908f171f78ea8076c39bc604f620179b422607700255c4bd251dc` |
| `storage/models/__init__.py` | `6226b3c91fe4f8f4ee254926df717bd609180adabd527cd3379166c52e6acc52` |
| `storage/outbox.py` | `a182ad9e4573f624d9e11a86dea71e16c677dcaff7dfa9ab07776bd37f01947b` |
| `storage/dedup.py` | `e5660edf003401301571fa617806bcddafb1c9789f07c29935b4d15d24e91a47` |
| `src/memory_server/transports/mcp_stdio.py` | `cee60f7c617499a1d725a8a82e83e6876886e774a794b8b8e9042e91af3167e1` |
| `src/memory_server/application/owner_identity.py` | `405ae62f5b265b4fdf2093f4d63428b076c87e68b7dda1e501dde8ba728c5bc9` |
| `alembic/versions/0012_pending_conflicts.py` | `f0fc4cff54af246558b5adb6e146a764cc4e0ca025599a39cccf8ab460c348ea` |
| `alembic/versions/0013_fact_decision_tags.py` | `911d777dfd671e65b71e2dce2c0de8c7082ea6786faa8ff831b9ad3d8152f128` |
| `storage/repositories/fact_repo.py` | `f68921356f8c4f5fe0ea657bfe18025899b2662fd4d6f11f243594959742c029` |
| `storage/repositories/decision_repo.py` | `0a5f182ae5ebe63bb23714df6b65b6919354fb72d48867bea386ffd0ff9ecb42` |
| `storage/repositories/belief_repo.py` | `ca8b7e8f37ef2106545eaa9621b5797d65e8d6a2ad77e194a7b44ed156945df3` |
| `src/memory_server/providers/sqlite_provider.py` | `575af16c84faa93109cd1c988b3216396ff4b7cd97cff0ad79545306fbd41602` |
| `src/memory_server/application/remote_beliefs.py` | `6d6bf8bd49a422a343bf3eb0d2ffaed305f8c09fcf9f16b41491796ae4047e9f` |
| `tests/test_v2c_owner_retrieval.py` | `d46fa578b017b4148d99fdd3e5df5cf387a70cc99f1721bb0ac6685ea9665858` |
| `tests/fixtures/runtime_contracts.json` | `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b` |

Read-only visibility/projection files above MUST hash identically after V7 (asserted in new test node 6). V4C (4042c288 + 4b47af6a) changed two of the V7 read-only baseline files, `sqlite_provider.py` and `remote_beliefs.py`; their new 39f1d12 hashes are above, and V7 must keep them byte-identical from 39f1d12. All other table hashes are unchanged from e83b2e3. V4C also changed non-cited gateway/lifecycle/relation/trace files (`graph_read_service`, `inspection_service`, `lifecycle_service`, `memory_read_service`, `remote_lifecycle`, `remote_relations`, `retrieval_trace`, `graph_provider`, `services/lifecycle_service`, `routes/diagnostics`, `relation_repo`); V7 does not edit them.

### 1.2 Verified mechanism facts (reviewer notes (a)–(j) folded in)

- **(a) CLI entrypoint/sub-app.** `pyproject.toml:52-53` defines `memory-server = "memory_server.cli:app"`. `src/memory_server/cli.py:52` creates `app = typer.Typer()`; `:54-56` imports `memory_server.control.token_cli.app` as `token_app` and registers `app.add_typer(token_app, name="token")`; `:58-60` registers `daemon`; `:753-762` root callback plus `serve`. The new `admin` sub-app is imported lazily at module level from a lightweight module (only stdlib/typer/`storage_lock`; heavy storage/application imports stay inside command bodies) and registered with `app.add_typer(admin_app, name="admin")` immediately after line 60.
- **(b) Beliefs version is INTEGER.** `storage/models/belief.py:34` `version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)`. Facts and decisions use `String` (`storage/models/fact.py:52`, `storage/models/decision.py:72`). CAS and audit `old_version` therefore compare `str(row_value)` for every record type: facts/decisions unchanged strings, beliefs int rendered via `str()` (`"1"`, `"2"`, ...). Request `expected_version` is a JSON string only; numeric JSON values are rejected `E_ADMIN_INVALID`. No `int()` parse of arbitrary strings; compare `str(stored) == expected_version`.
- **(c) Beliefs have no unique index.** `storage/models/belief.py:20-23` has only `ix_beliefs_created_type_id`. Exact active belief dedup is `BeliefRepository.find_active_exact` (`storage/repositories/belief_repo.py:332-356`): owner partition (`owner IS NULL` or `owner = owner`), `lifecycle_state == "active"`, Python `proposition.strip().lower()`. Facts/decisions have active partial unique indexes (`storage/models/fact.py:25-37` `uq_facts_spo_common_active`/`uq_facts_owner_spo_active`; `storage/models/decision.py:30-48` `uq_decisions_context_dedup_active`/`uq_decisions_owner_context_dedup_active`). No new index is added by V7; belief collision is preflight SELECT + Python normalization only; facts/decisions additionally have the existing DB unique index as a backstop. Active fact/decision states are `("candidate","validated","active")` (`storage/dedup.py` `ACTIVE_LIFECYCLE_STATES`); belief active collision uses only `lifecycle_state = 'active'` to mirror `find_active_exact`.
- **(d) Lock/path primitives.** `src/memory_server/storage_lock.py:53-58` `StorageLockError(code)`, `:94-154` `open_directory_nofollow` (rejects symlink parents `E_PATH_SYMLINK_PARENT`, special components `E_PATH_SPECIAL_FILE`, identity changes `E_ARTIFACT_IDENTITY_CHANGED`), `:157-185` `open_file_nofollow` (rejects final symlink `E_PATH_SYMLINK_FINAL`, non-regular `E_PATH_SPECIAL_FILE`, hardlink `nlink != 1` `E_ARTIFACT_IDENTITY_CHANGED`; rejects `O_TRUNC|O_CREAT`), `:262-300` `_acquire`, `:303-339` `RuntimeStorageLock.acquire_exclusive` (`LOCK_EX | LOCK_NB` loop on `.cmms-storage.lock`, identity recheck, no SH→EX fallback), `:395-430` `release`/`release_exclusive`, `:614-657` `inspect_existing_lock_readonly` (never creates). CLI reuses these directly; no new lock primitive.
- **(e) Head pins.** Head `0013` appears at pin sites across 11 files (12 location groups counting `profile_migration.py` comment + set separately; full table in §2.4). No `0014` file exists; `tests/test_v4b_projection_ownership.py:597` and `tests/test_v4b2_graph_ownership.py:1472-1473` assert absence of `0014*.py`, which flips to absence of `0015*.py`. Tool inventory is exactly 18 tools (`tests/test_mcp_contract_parity.py:28-47`), contracts hashes pinned in `tests/test_v4b_projection_ownership.py:598-609`; untouched.
- **(f) S3 governance.** THREAT_MODEL.md must be independently APPROVED on frozen bytes before IMPL; independent code review + separate S3 security review before READY; human approval before production/release. Owner rulings (Option A, concrete owners only, collision/pending/projection/batch defaults) are fixed and cannot be widened by implementation.
- **(g) ORM/trigger parity.** `Base.metadata.create_all` alone would emit no SQLite triggers. Fix: `storage/models/admin_audit.py` registers `event.listen(AdminAuditORM.__table__, "after_create", DDL(<trigger>).execute_if(dialect="sqlite"))` for both triggers at import. Verified by probe (SQLAlchemy 2.1.4): both `Base.metadata.create_all(engine)` and `AdminAuditORM.__table__.create(engine)` emit `admin_audit`, the two indexes and both triggers; the precreated-then-`upgrade 0014` path therefore sees the exact shape and no-ops.
- **(h) Caps.** 20 paths / ≤2200 net product+test LOC (SPEC rev 1) / ≤8 h; this design uses 19 editable paths (§7).
- **(i) SQLite validity probe.** Executed in scratch with stdlib sqlite3 + SQLAlchemy: hand-written 0014 table DDL token-normalizes identically to `Base.metadata.create_all` output; both trigger DDLs match; `UPDATE`/`DELETE` on `admin_audit` raise `admin_audit is append-only`; action-shape CHECK rejects bad rows; `INSERT OR REPLACE` bypasses the DELETE trigger (SQLite default `recursive_triggers=OFF`) — recorded as residual risk in THREAT_MODEL, not a trigger guarantee.
- **(j) CLI/domain details** are frozen in §3–§5.
- **(k) V4C baseline delta (read-only for V7; landed after PLAN/approval at e83b2e3).** V4C (`4042c288` + `4b47af6a`) closes the remaining unscoped gateway reads with the same canonical predicate `((creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:owner_scope))`: `sqlite_provider.py:405-445` `read_memory(..., owner_scope=...)` hides skills/foreign rows, `:447-471` `visible_memory_ids`, `:495-628` scoped pages; `remote_beliefs.py:602-611` module-level `_owned_read` seam bound at `:663` (`BeliefsReadHandler._read = _owned_read`); `storage/repositories/relation_repo.py:119-146` `_validate_owner_scope`/`_EL_SCOPED`; `application/retrieval_trace.py` contribution filter; S10 diagnostics gateway routes fail closed; lifecycle/relations gateway mutations own-only. **No V7 assumption is invalidated:** admin transfer remains a local SQL `owner` change under exclusive lock, uses none of these read seams, and V4C changes neither the visibility predicate nor projection mapping nor adds an admin surface; after confirmed transfer, existing owner-scoped gateway reads naturally show the new owner (and projections remain stale until operator rebuild per T15). V7 still leaves every V4C file byte-identical. V4C also updated `tests/test_v4b2_graph_ownership.py:1460` `gateway_paths` tree SHA to `e6c1888ff05df99ccb00f91879ea834519c8dc06448872aaa9e8be71b48eb0d3`; V7 adds only `admin_service.py` (not matching `gateway_*.py`/`remote_*.py`), so that pin stays green.

### 1.3 Existing ownership/conflict/visibility facts (read-only)

- Facts/decisions/beliefs have nullable `owner` Text and `creator_kind` CHECK `unclassified|legacy_label|known_identity` (`fact.py:54-58`, `decision.py:74-78`, `belief.py:42-46`). Skills have no `owner`/`creator_kind` (`skill.py:13-36`; `alembic/versions/0008_owner_identity.py:12` names only facts/decisions/beliefs).
- Pending conflicts: `pending_conflicts` model `storage/models/pending_conflict.py:13-40` (status CHECK `open|resolved`, unique `(kind,common_record_id,profile_record_id,rule)`), migration `alembic/versions/0012_pending_conflicts.py`. `ConflictRepository.list_conflicts` filters `profile_owner == caller` and returns `[]` for `profile_owner is None` (`storage/repositories/conflict_repo.py:146-166`); `resolve_conflict` requires that owner (`:168-188`). V5 MCP tool `conflicts` (`src/memory_server/transports/mcp_stdio.py:1727-1752`) exposes only caller-profile actions. `conflict_repo.py` is kept **unmodified** by V7; cross-owner admin reads/writes live in `admin_repo.py` with an identical payload builder (frozen in §3.5).
- Visibility predicate is `(creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:scope)`: `fact_repo.py:77,338`, `decision_repo.py:161`, `belief_repo.py:59,322`, `sqlite_provider.py:431-432,466-467,523-524,683-684,813-814` (all five scoped read sites at 39f1d12; V4C shifted these line numbers), `remote_beliefs.py:542-545,1279-1287,1524-1525` (V4C shifted the latter two). Projection mapping `storage/outbox.py:89-101` maps `legacy_label`+NULL→`"all"`, `known_identity`+nonblank owner (not `all`, no `~`)→owner, else `~unclassified`. V7 changes neither.
- Owner token formats: direct `direct:` + `[a-z0-9][a-z0-9._-]{0,63}` (`mcp_stdio.py:1755-1758`), gateway `gateway:` + `[A-Za-z0-9][A-Za-z0-9_-]{0,63}` (`application/owner_identity.py:10-17`). Combined concrete-owner regex (ASCII, anchored `\Z`): `^(?:direct:[a-z0-9][a-z0-9._-]{0,63}|gateway:[A-Za-z0-9][A-Za-z0-9_-]{0,63})$`.
- Read-only SQLite precedent: `profile_migration.py:333,1277` uses `mode=ro&immutable=1` when sidecars are absent; V7 read-only URI selection is frozen in §5.4 to guarantee dry-run leaves the DB directory byte-identical (probe: plain `mode=ro` on a clean WAL DB creates `-shm`/`-wal`).

## 2. Schema, migration 0014, ORM and head pins

### 2.1 `admin_audit` DDL (frozen, exact token sequence)

`alembic/versions/0014_admin_audit.py` defines `revision = "0014"`, `down_revision = "0013"`, `branch_labels = None`, `depends_on = None`. Constants:

```python
_TABLE = "admin_audit"
_TABLE_DDL = {
    "admin_audit": (
        "CREATE TABLE admin_audit (\n"
        "\tid TEXT NOT NULL, \n"
        "\tbatch_id TEXT NOT NULL, \n"
        "\tcreated_at DATETIME NOT NULL, \n"
        "\taction TEXT NOT NULL, \n"
        "\tactor TEXT NOT NULL, \n"
        "\treason TEXT NOT NULL, \n"
        "\trecord_type TEXT, \n"
        "\trecord_id TEXT, \n"
        "\told_owner TEXT, \n"
        "\tnew_owner TEXT, \n"
        "\told_version TEXT, \n"
        "\tconflict_id TEXT, \n"
        "\tPRIMARY KEY (id), \n"
        "\tCONSTRAINT ck_admin_audit_action CHECK (action IN ('owner_transfer','conflict_resolve')), \n"
        "\tCONSTRAINT ck_admin_audit_shape CHECK ((action = 'owner_transfer' AND record_type IN ('fact','decision','belief') AND record_id IS NOT NULL AND old_owner IS NOT NULL AND new_owner IS NOT NULL AND old_version IS NOT NULL AND conflict_id IS NULL) OR (action = 'conflict_resolve' AND record_type IS NULL AND record_id IS NULL AND old_owner IS NULL AND new_owner IS NULL AND old_version IS NULL AND conflict_id IS NOT NULL)), \n"
        "\tCONSTRAINT ck_admin_audit_record_type CHECK (record_type IS NULL OR record_type IN ('fact','decision','belief')), \n"
        "\tCONSTRAINT ck_admin_audit_actor CHECK (length(actor) BETWEEN 1 AND 128), \n"
        "\tCONSTRAINT ck_admin_audit_reason CHECK (length(reason) BETWEEN 1 AND 1024)\n"
        ")"
    ),
}
_INDEX_DDL = {
    "ix_admin_audit_record": "CREATE INDEX ix_admin_audit_record ON admin_audit (record_type, record_id)",
    "ix_admin_audit_conflict": "CREATE INDEX ix_admin_audit_conflict ON admin_audit (conflict_id)",
}
_INDEX_ORDER = ("ix_admin_audit_record", "ix_admin_audit_conflict")
_TRIGGER_DDL = {
    "admin_audit_no_update": "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",
    "admin_audit_no_delete": "CREATE TRIGGER admin_audit_no_delete BEFORE DELETE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",
}
_TRIGGER_ORDER = ("admin_audit_no_update", "admin_audit_no_delete")
_COLUMNS = {
    "admin_audit": (
        ("id", "TEXT", 1, 1), ("batch_id", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0),
        ("action", "TEXT", 1, 0), ("actor", "TEXT", 1, 0), ("reason", "TEXT", 1, 0),
        ("record_type", "TEXT", 0, 0), ("record_id", "TEXT", 0, 0),
        ("old_owner", "TEXT", 0, 0), ("new_owner", "TEXT", 0, 0),
        ("old_version", "TEXT", 0, 0), ("conflict_id", "TEXT", 0, 0),
    )
}
_TABLE_INDEXES = {"admin_audit": {"sqlite_autoindex_admin_audit_1", "ix_admin_audit_record", "ix_admin_audit_conflict"}}
_TABLE_TRIGGERS = set(_TRIGGER_DDL)
```

No FKs, no foreign-key list. `created_at` written as naive UTC text `"YYYY-MM-DD HH:MM:SS.ffffff"`; `id`/`batch_id` UUID4 strings. Probe confirmed this exact normalized table SQL matches SQLAlchemy `create_all` output for the model in §2.3 (column order, constraints order, spacing token-equivalence under `_norm_sql`).

### 2.2 Migration shape check and upgrade/downgrade (frozen)

Copy the structural pattern of `0012_pending_conflicts.py:67-140` and `0013_fact_decision_tags.py:36-132` (`_norm_sql`, `_begin`, `_table_sql`, `_table_exists`, `_shape_ok`). Additional helpers:

- `_require_tables(conn)`: for `table in ("facts","decisions","beliefs","pending_conflicts")`, missing raises `RuntimeError(f"0014 requires {table} table")`.
- `_shape_ok(conn) -> bool` for `admin_audit`:
  1. table exists and `_norm_sql(_table_sql(conn,"admin_audit")) == _norm_sql(_TABLE_DDL["admin_audit"])`;
  2. `PRAGMA foreign_key_list('admin_audit') == []`;
  3. `{r[1] for r in PRAGMA index_list('admin_audit')} == _TABLE_INDEXES["admin_audit"]`, and each non-`sqlite_autoindex_` index's `sqlite_master.sql` normalizes equal to `_INDEX_DDL[name]`;
  4. `[(str(r[1]), str(r[2]), int(r[3]), int(r[5])) for PRAGMA table_xinfo('admin_audit')] == list(_COLUMNS["admin_audit"])`;
  5. trigger names from `SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='admin_audit'` equal exactly `_TABLE_TRIGGERS`, and each `sqlite_master.sql` normalizes equal to `_TRIGGER_DDL[name]` (extra or malformed triggers fail closed).
- `upgrade()`: `conn = op.get_bind(); _begin(conn); _require_tables(conn)`. If `not _table_exists(conn, "admin_audit")`: execute `_TABLE_DDL`, then `_INDEX_ORDER` each, then `_TRIGGER_ORDER` each. Else if `not _shape_ok(conn)`: `raise RuntimeError("0014 incompatible admin audit schema")`. Finally `if not _shape_ok(conn): raise RuntimeError("0014 failed to install admin audit schema")`. Absent path creates all in the one transaction; exact present shape (including ORM-precreated with triggers) is a no-op; partial/wrong shape raises before any DDL; an injected DDL fault aborts/rolls back the whole transaction (no table/index/trigger left, version stays `0013`).
- `downgrade()`: `conn = op.get_bind(); _begin(conn)`. If `not _table_exists(conn, "admin_audit") or not _shape_ok(conn)`: `raise RuntimeError("0014 incompatible admin audit schema")`. If `conn.exec_driver_sql("SELECT 1 FROM admin_audit LIMIT 1").first() is not None`: `raise RuntimeError("0014 cannot downgrade with existing admin audit rows")` (no mutation). Otherwise drop triggers in reverse order (`DROP TRIGGER admin_audit_no_delete`, `DROP TRIGGER admin_audit_no_update`), then `DROP TABLE admin_audit`; if table still exists raise `RuntimeError("0014 downgrade did not remove admin audit table")`. Dropping leaves facts/decisions/beliefs/pending_conflicts/tags/outbox rows untouched; empty-table downgrade is re-upgradeable to the identical shape.

Exact error strings frozen above. `tests/test_v3b_fact_decision_tags.py`-style `_run` subprocess returns non-zero and stderr contains the message.

### 2.3 `storage/models/admin_audit.py` (frozen)

`AdminAuditORM(Base)` with `__tablename__ = "admin_audit"`, `__table_args__` in this exact order:
1. `CheckConstraint("action IN ('owner_transfer','conflict_resolve')", name="ck_admin_audit_action")`
2. `CheckConstraint(<same normalized text as ck_admin_audit_shape in §2.1>, name="ck_admin_audit_shape")`
3. `CheckConstraint("record_type IS NULL OR record_type IN ('fact','decision','belief')", name="ck_admin_audit_record_type")`
4. `CheckConstraint("length(actor) BETWEEN 1 AND 128", name="ck_admin_audit_actor")`
5. `CheckConstraint("length(reason) BETWEEN 1 AND 1024", name="ck_admin_audit_reason")`
6. `Index("ix_admin_audit_record", "record_type", "record_id")`
7. `Index("ix_admin_audit_conflict", "conflict_id")`

Columns (order matters for `table_xinfo` parity): `id: Mapped[str] = mapped_column(Text, primary_key=True)`; `batch_id: Mapped[str] = mapped_column(Text, nullable=False)`; `created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)`; `action/actor/reason: Mapped[str] = mapped_column(Text, nullable=False)`; `record_type/record_id/old_owner/new_owner/old_version/conflict_id: Mapped[str | None] = mapped_column(Text, nullable=True)`.

Trigger parity (verified probe): module-level after class definition:
```python
event.listen(
    AdminAuditORM.__table__, "after_create",
    DDL("CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END").execute_if(dialect="sqlite"),
)
event.listen(
    AdminAuditORM.__table__, "after_create",
    DDL("CREATE TRIGGER admin_audit_no_delete BEFORE DELETE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END").execute_if(dialect="sqlite"),
)
```
Trigger strings must equal `_TRIGGER_DDL`. `storage/models/__init__.py` imports `AdminAuditORM` from `storage.models.admin_audit` and adds `"AdminAuditORM"` to `__all__`. `Base.metadata.create_all` must now produce table+indexes+triggers; `AdminAuditORM.__table__.create(engine)` must also produce triggers.

### 2.4 Head pins (11 files, 12 pin-location groups)

| # | File:line (HEAD) | Current | Frozen V7 change |
| --- | --- | --- | --- |
| 1 | `src/memory_server/profile_migration.py:359,374` | comment `single head ``0013`` after the ``0005`` merge`; `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0013"})` | comment `single head ``0014`` after the ``0005`` merge`; `frozenset({"0014"})` |
| 2 | `tests/test_pr3_migration_graph.py:20,139,291` | `HEAD = "0013"`; `_snapshot` skip set without admin_audit; `assert "0013 (head)" in run.stdout` | `HEAD = "0014"`; add `"admin_audit"` to `_snapshot` skip set; `assert "0014 (head)" in run.stdout` |
| 3 | `tests/test_profile_migration.py:2145,7119,7261` | `heads == frozenset({"0013"})`; `INSERT ... VALUES ('0013')`; `snapshot_revision == "0013"` | `frozenset({"0014"})`; `'0014'`; `"0014"` |
| 4 | `tests/test_migration_decision_context.py:38` | `_HEAD = "0013"` | `_HEAD = "0014"` (fixture `0005` creates beliefs and `0012` creates pending_conflicts, satisfying 0014 requirements) |
| 5 | `tests/test_v4_entrypoint_eligibility.py:548-576` | accepted `{"0013"}`, heads `["0013"]`, file list ending `0013_fact_decision_tags.py`, `allowed = {"alembic/versions/0013_fact_decision_tags.py"}` | accepted `{"0014"}`, heads `["0014"]`, append `"0014_admin_audit.py"` after `0013_fact_decision_tags.py`, `allowed = {"alembic/versions/0014_admin_audit.py"}` |
| 6 | `tests/test_v4b_projection_ownership.py:419,592-597` | stamp `'0013'`; accepted `{"0013"}`; heads `["0013"]`; last file `0013_fact_decision_tags.py`; `assert not any(...glob("0014*.py"))` | stamp `'0014'`; accepted `{"0014"}`; heads `["0014"]`; last file `0014_admin_audit.py`; assert `not any(...glob("0015*.py"))` |
| 7 | `tests/test_v4b2_graph_ownership.py:1465-1474` | accepted `{"0013"}`; heads `["0013"]`; last file `0013_fact_decision_tags.py`; no `0014*.py` in both locations | accepted `{"0014"}`; heads `["0014"]`; last file `0014_admin_audit.py`; no `0015*.py` in `alembic/versions` and `migrations/versions`; `len(migrations/versions/*.py)==5` stays |
| 8 | `tests/test_v4b2b_gateway_identity.py:1398-1400` | accepted `{"0013"}`; heads `["0013"]` | accepted `{"0014"}`; heads `["0014"]` |
| 9 | `tests/test_v3b_fact_decision_tags.py:401-404` | accepted `{"0013"}`; heads `["0013"]`; `"0013_fact_decision_tags.py" in ...` | accepted `{"0014"}`; heads `["0014"]`; `"0014_admin_audit.py" in ...` (lines 47,276-399 remain explicit historical `0013` targets) |
| 10 | `tests/gateway/test_relation_versions.py:1156` | `frozenset({"0013"})` | `frozenset({"0014"})` |
| 11 | `tests/gateway/test_online_rebuild.py:29,470,890` | stamped `'0013'` (two inserts); expected `("ok","0013",[])` | `'0014'`; `("ok","0014",[])` |

No other `0013` literal changes; historical explicit-target migration tests and `migrations/versions/*` stay untouched.

### 2.5 Migration/ORM trigger parity acceptance

`tests/test_v7_admin_transfer.py` node 1 must prove `Base.metadata.create_all` shape (including triggers) equals `alembic upgrade 0014` shape, precreated `AdminAuditORM.__table__.create` + `upgrade 0014` is a no-op, and both trigger SQL strings match `_TRIGGER_DDL`.

## 3. Repository layer — `storage/repositories/admin_repo.py` (frozen)

Module imports only stdlib (`sqlite3`, `uuid`, `datetime`, `typing`) and `storage.dedup` (`ACTIVE_LIFECYCLE_STATES`) — no ORM sessions, no async. `storage/repositories/conflict_repo.py` is **not modified**.

### 3.1 Errors

```python
class AdminError(ValueError):
    def __init__(self, code: str, message: str = "", details: dict[str, Any] | None = None) -> None:
        super().__init__(code if not message else f"{code}: {message}")
        self.code = code
        self.message = message or _MESSAGES.get(code, "admin operation failed")
        self.details = {} if details is None else details

_MESSAGES = {
    "E_ADMIN_INVALID": "invalid admin request",
    "E_ADMIN_COMMON_UNSUPPORTED": "owner transfer supports concrete known_identity owners only",
    "E_ADMIN_NOT_FOUND": "record not found",
    "E_ADMIN_RECORD_NOT_ELIGIBLE": "record is not eligible for owner transfer",
    "E_ADMIN_OWNER_MISMATCH": "current owner does not match expected_owner",
    "E_ADMIN_VERSION_MISMATCH": "current version does not match expected_version",
    "E_ADMIN_COLLISION": "target owner partition has an active collision",
    "E_ADMIN_PENDING_CONFLICT": "record has an open pending conflict",
    "E_ADMIN_CONFLICT_NOT_FOUND": "pending conflict not found",
    "E_ADMIN_SCHEMA": "store schema is not 0014 or admin audit schema is incompatible",
    "E_ADMIN_CONFIRM_REQUIRED": "exactly one of --dry-run or --confirm is required; confirmed transfer requires --acknowledge-projection-rebuild",
    "E_ADMIN_LOCKED": "store is locked by an active runtime or writer",
}
```
All codes are stable; CLI prints `error.message` for the code (never raw exception text, SQL, paths, or actor/reason-value leakage). `details` is always a JSON object.

### 3.2 Closed table mapping and SQL

```python
_TABLES = {"fact": "facts", "decision": "decisions", "belief": "beliefs"}
```
Table name is selected only from this closed dict; no SQL identifier ever comes from request data. All values use `?` placeholders. Connection is `sqlite3.Connection` with `row_factory = sqlite3.Row` created by the CLI. `AdminRepository.__init__(self, conn: sqlite3.Connection)`.

### 3.3 Schema/audit shape methods

- `schema_revisions(self) -> tuple[str, ...]`: `SELECT version_num FROM alembic_version ORDER BY 1`; on `sqlite3.OperationalError` raise `AdminError("E_ADMIN_SCHEMA")`; returns tuple of `str(row[0])`.
- `audit_schema_ok(self) -> bool`: verify `sqlite_master` has table `admin_audit`, exact index set `{"sqlite_autoindex_admin_audit_1","ix_admin_audit_record","ix_admin_audit_conflict"}` and normalized index SQL equal §2.1; `PRAGMA foreign_key_list('admin_audit') == []`; `PRAGMA table_xinfo('admin_audit')` projected to `(name,type,notnull,pk)` equals the 12 `_COLUMNS` tuples in §2.1; trigger names on `admin_audit` equal exactly `{"admin_audit_no_update","admin_audit_no_delete"}` and normalized SQL equal §2.1. Any mismatch or unexpected `sqlite3.Error` returns `False`; service maps `False` to `AdminError("E_ADMIN_SCHEMA")`.
- `_AUDIT_COLUMNS`, `_AUDIT_TRIGGERS`, `_AUDIT_INDEX_SQL` constants in `admin_repo.py` must equal §2.1 strings (node 1 asserts parity by importing the migration module).

### 3.4 Record load / collision / pending / update / audit

- `load_record(self, record_type: str, record_id: str) -> sqlite3.Row | None`:
  - fact: `SELECT id, owner, creator_kind, version, dedup_key FROM facts WHERE id = ?`
  - decision: `SELECT id, owner, creator_kind, version, context, dedup_key FROM decisions WHERE id = ?`
  - belief: `SELECT id, owner, creator_kind, version, proposition FROM beliefs WHERE id = ?`
- `find_existing_collisions(self, record_type: str, source_row: sqlite3.Row, to_owner: str) -> list[str]`:
  - fact: `SELECT id FROM facts WHERE owner = ? AND lifecycle_state IN ('candidate','validated','active') AND dedup_key = ? AND id <> ? ORDER BY id`
  - decision: `SELECT id FROM decisions WHERE owner = ? AND lifecycle_state IN ('candidate','validated','active') AND context = ? AND dedup_key = ? AND id <> ? ORDER BY id`
  - belief: `SELECT id, proposition FROM beliefs WHERE owner = ? AND lifecycle_state = 'active' AND id <> ? ORDER BY id`; Python filter `str(row["proposition"]).strip().lower() == str(source_row["proposition"]).strip().lower()`; return sorted matching ids.
  Never filters on creator_kind (matches existing partial unique index scope for facts/decisions; beliefs match `find_active_exact`). Inactive states never block. Excludes only the source id; rows also scheduled elsewhere in the batch still count as existing (conservative swap rejection).
- `find_open_pending_conflicts(self, record_id: str) -> list[str]`: `SELECT id FROM pending_conflicts WHERE status = 'open' AND (common_record_id = ? OR profile_record_id = ?) ORDER BY id`; returns ids.
- `update_owner(self, record_type: str, record_id: str, expected_owner: str, to_owner: str) -> int`: `UPDATE <closed table> SET owner = ? WHERE id = ? AND owner = ?` with `(to_owner, record_id, expected_owner)`; returns `cursor.rowcount` (must be 1; 0 -> `AdminError("E_ADMIN_OWNER_MISMATCH")`). Updates **only** `owner`; never `version`, `updated_at`, `creator*`, `source`, `lifecycle_state`, tags or receipts.
- `insert_audit(self, row: Mapping[str, Any]) -> None`: `INSERT INTO admin_audit (id, batch_id, created_at, action, actor, reason, record_type, record_id, old_owner, new_owner, old_version, conflict_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`; exact 12 positional values; no `OR REPLACE`/`OR IGNORE`. `sqlite3.IntegrityError` -> `AdminError("E_ADMIN_INVALID", "audit row rejected", {"constraint": "admin_audit"})` (unreachable after validation).

### 3.5 Admin conflict queries (identical payload to V5)

Return dict exactly matching `storage/repositories/conflict_repo.py:47-64` `_row_payload`: keys `id, kind, rule, status, common_record_id, profile_record_id, profile_owner, subject, predicate, common_object, profile_object, created_at, resolved_at, reason`, values strings except `reason` `None`/str and timestamps `None`/ISO with `+00:00` via helper:
```python
def _stamp_value(value):
    if value is None: return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None: value = value.replace(tzinfo=timezone.utc)
    else: value = value.astimezone(timezone.utc)
    return value.isoformat()
```
(For stored `"2026-01-01 00:00:00.000000"` this yields `"2026-01-01T00:00:00+00:00"`, identical to V5 `_stamp` on a zero-microsecond datetime.) Missing fact join fields use `str(row[...])`, matching V5.

- `list_conflict_rows(self, status: str) -> list[dict[str, Any]]`: validate `status in ("open","resolved","all")` else `E_ADMIN_INVALID`. SQL:
  ```sql
  SELECT p.id, p.kind, p.rule, p.status, p.common_record_id, p.profile_record_id, p.profile_owner,
         c.subject, c.predicate, c.object AS common_object,
         f.object AS profile_object, p.created_at, p.resolved_at, p.reason
  FROM pending_conflicts AS p
  LEFT JOIN facts AS c ON c.id = p.common_record_id
  LEFT JOIN facts AS f ON f.id = p.profile_record_id
  [WHERE p.status = ?]
  ORDER BY p.created_at ASC, p.id ASC
  ```
  No `profile_owner` filter (cross-owner). Returns payloads.
- `get_conflict_payload(self, conflict_id: str) -> dict[str, Any] | None`: same SELECT with `WHERE p.id = ?`.
- `get_conflict_status(self, conflict_id: str) -> str | None`: `SELECT status FROM pending_conflicts WHERE id = ?`.
- `resolve_conflict_admin(self, conflict_id: str, reason: str, resolved_at: str) -> int`: `UPDATE pending_conflicts SET status = 'resolved', resolved_at = ?, reason = ? WHERE id = ? AND status = 'open'` with `(resolved_at, reason, conflict_id)`; returns rowcount. Never touches facts/decisions/beliefs/receipts/outbox.

## 4. Service layer — `src/memory_server/application/admin_service.py` (frozen)

Transport-free sync orchestrator. Public symbols: `AdminError` (imported from `admin_repo` and re-exported for callers), `TransferItem` frozen dataclass (`record_type`, `record_id`, `expected_owner`, `to_owner`, `expected_version` all str), `AdminService`.

### 4.1 Validation helpers

- `_OWNER_RE = re.compile(r"(?:direct:[a-z0-9][a-z0-9._-]{0,63}|gateway:[A-Za-z0-9][A-Za-z0-9_-]{0,63})\Z", re.ASCII)`.
- `validate_owner_token(value: object, *, field: str) -> str`:
  - `value is None` -> `AdminError("E_ADMIN_COMMON_UNSUPPORTED", details={"field": field, "value": None})`.
  - non-`str` -> `E_ADMIN_INVALID`.
  - `value in {"", "common", "all", "ownerless", "~unclassified"}` -> `E_ADMIN_COMMON_UNSUPPORTED` with `{"field": field, "value": value}`.
  - `_OWNER_RE.fullmatch(value) is None` -> `E_ADMIN_INVALID` with `{"field": field}`.
  - return value unchanged (no trimming/case folding).
- `validate_actor_reason(actor: object, reason: object) -> tuple[str, str]`: both `str`; `a = actor.strip()`, `r = reason.strip()`; `1 <= len(a) <= 128`, `1 <= len(r) <= 1024`; reject any char with `ord(ch) < 32 or ord(ch) == 127`; return `(a, r)`; failures `E_ADMIN_INVALID` details `{"field": "actor"|"reason"}`. Stored/audited values are stripped forms.
- `_valid_id(value: object) -> bool`: `isinstance(value, str)`, `1 <= len <= 128`, no `ord < 32 or == 127`.
- `parse_transfer_request(raw: bytes | str) -> tuple[TransferItem, ...]`:
  - bytes -> `len(raw) <= 65536` and strict UTF-8 decode; else `E_ADMIN_INVALID` (`{"reason":"request_size"|"encoding"}`).
  - `json.loads`; non-dict or top-level keys != `{"transfers"}` -> `E_ADMIN_INVALID`.
  - `transfers` must be list with `1 <= len <= 100` (empty is invalid) else `E_ADMIN_INVALID` `{"reason":"batch_size","max":100}`.
  - each item dict exact keys `{"record_type","record_id","expected_owner","to_owner","expected_version"}`; extra/missing -> `E_ADMIN_INVALID` `{"index": idx}`.
  - `record_type`: `"skill"` -> `E_ADMIN_RECORD_NOT_ELIGIBLE` `{"index":idx,"record_type":"skill"}`; not in `{"fact","decision","belief"}` -> `E_ADMIN_INVALID`.
  - `record_id`: `_valid_id` else `E_ADMIN_INVALID`.
  - `expected_version`: `isinstance(str)`, `1 <= len <= 64`, `value.strip() != ""`, no control chars, `value == value.strip()`; else `E_ADMIN_INVALID`. Stored/compared verbatim.
  - `expected_owner`/`to_owner`: `validate_owner_token(..., field=...)`.
  - duplicate `(record_type, record_id)` -> `E_ADMIN_INVALID` `{"reason":"duplicate","record_type":...,"record_id":...}`.
  - returns tuple in request order.

### 4.2 Transfer classification and plan (used by preview and apply)

`_classify(items)` iterates `enumerate(items)` in order and returns plan entries `{index, item, source_row, current_owner, current_version, action}` where `action` is `"transfer"` or `"unchanged"`:
1. `row = repo.load_record(...)`; `None` -> `E_ADMIN_NOT_FOUND` details `{"index":i,"record_type":...,"record_id":...}`.
2. Eligibility: `row["creator_kind"] == "known_identity"` AND `isinstance(row["owner"], str)` AND `_OWNER_RE.fullmatch(row["owner"]) is not None` AND `row["owner"] != ""`. Else `E_ADMIN_RECORD_NOT_ELIGIBLE` details `{"index":i,"record_type":...,"record_id":...,"creator_kind":row["creator_kind"]}`.
3. `current_version = str(row["version"])` (belief INTEGER -> `str()`; facts/decisions string unchanged). If `current_version != item.expected_version`: `E_ADMIN_VERSION_MISMATCH` details `{"index":i,"record_type":...,"record_id":...,"expected_version":...,"current_version":...}`.
4. If `row["owner"] == item.to_owner`: action `"unchanged"` (no-op; `expected_owner` intentionally ignored so replay of an applied request is idempotent). Continue.
5. If `row["owner"] != item.expected_owner`: `E_ADMIN_OWNER_MISMATCH` details `{"index":i,"record_type":...,"record_id":...,"expected_owner":...,"current_owner":...}`.
6. action `"transfer"`.

After classification, preflight over `changed = [p for p in plan if action=="transfer"]`:
- Existing-partition collision: for each changed item in order, `existing = repo.find_existing_collisions(rt, row, to_owner)`. Intra-batch key per changed item: fact `(rt,to_owner,dedup_key)`, decision `(rt,to_owner,context,dedup_key)`, belief `(rt,to_owner,str(proposition).strip().lower())`; any key with >1 item yields batch ids. Gather offending entries; if any raise `AdminError("E_ADMIN_COLLISION", details={"collisions":[{"record_type":..., "record_id":..., "target_owner":..., "existing_record_ids":[...sorted], "batch_record_ids":[...sorted]}]})`. Common/ownerless partition never queried; inactive rows never returned; no merge/update/delete of existing rows.
- Pending-conflict blocker: for each changed item in order, `conflicts = repo.find_open_pending_conflicts(record_id)`; gather non-empty. If any raise `AdminError("E_ADMIN_PENDING_CONFLICT", details={"pending_conflicts":[{"record_type":...,"record_id":...,"conflict_ids":[...sorted]}]})`. Resolved rows ignored; transfer never creates/reopens conflicts.
- Order: collision error precedes pending error when both exist. No UPDATE occurs before both preflights pass.

### 4.3 Service methods (exact signatures)

`AdminService.__init__(self, repo: AdminRepository) -> None`.
- `preview_transfer(self, items: Sequence[TransferItem], *, actor: str, reason: str) -> dict[str, Any]`: validate actor/reason; `BEGIN`; `_classify` + preflight; `ROLLBACK`. Returns body fields `changed`, `unchanged`, `items`, `batch_id=None`; no writes. Item object: `{"index","record_type","record_id","expected_owner","to_owner","expected_version","current_owner","current_version","action"}`.
- `apply_transfer(self, items: Sequence[TransferItem], *, actor: str, reason: str) -> dict[str, Any]`: validate actor/reason; `BEGIN IMMEDIATE` (locked/busy -> `E_ADMIN_LOCKED`); `_classify` + preflight; changed list; if empty `COMMIT` and return `batch_id=None, changed=0, unchanged=len(items)`; else `batch_id = str(uuid.uuid4())`, `stamp = _utc_stamp()`, for each changed item in request order: `rc = repo.update_owner(...)`; `rc != 1` -> `E_ADMIN_OWNER_MISMATCH`; `repo.insert_audit({id: str(uuid.uuid4()), batch_id, created_at: stamp, action: "owner_transfer", actor: act, reason: rs, record_type: rt, record_id: rid, old_owner: current_owner, new_owner: to_owner, old_version: current_version, conflict_id: None})`; then `COMMIT`. On `AdminError` or `sqlite3.IntegrityError` -> `ROLLBACK`; map `IntegrityError` to `E_ADMIN_COLLISION` `{"reason":"storage_unique_index"}`; on `sqlite3.OperationalError` locked/busy -> `E_ADMIN_LOCKED`, missing table/column -> `E_ADMIN_SCHEMA`, else `E_ADMIN_INVALID`. Return body with `batch_id` (null if no changes), `changed`, `unchanged`, `items`.
- `list_conflicts(self, *, status: str = "open") -> list[dict[str, Any]]`: validate status; return `repo.list_conflict_rows(status)`.
- `preview_resolve_conflict(self, conflict_id: str, *, actor: str, reason: str) -> dict[str, Any]`: validate actor/reason; validate `conflict_id` `_valid_id`; `BEGIN`/`ROLLBACK`; status = `repo.get_conflict_status`; `None` -> `E_ADMIN_CONFLICT_NOT_FOUND`; payload = `repo.get_conflict_payload`; action `"resolve"` if status == `"open"` else `"unchanged"`; return `{"action", "changed": status=="open", "conflict": payload}`.
- `apply_resolve_conflict(self, conflict_id: str, *, actor: str, reason: str) -> dict[str, Any]`: same validation; `BEGIN IMMEDIATE`; load status; missing -> rollback + `E_ADMIN_CONFLICT_NOT_FOUND`; if `"resolved"`: fetch payload, `COMMIT`, return `changed=False, action="unchanged", batch_id=None` no audit/no field changes; if `"open"`: `stamp = _utc_stamp()`, `batch_id = str(uuid.uuid4())`, `rc = repo.resolve_conflict_admin(conflict_id, rs, stamp)` (0 -> rollback + `E_ADMIN_CONFLICT_NOT_FOUND`), `repo.insert_audit({id: uuid, batch_id, created_at: stamp, action: "conflict_resolve", actor: act, reason: rs, record_type: None, record_id: None, old_owner: None, new_owner: None, old_version: None, conflict_id: conflict_id})`, `COMMIT`, payload after update; return `action="resolve", changed=True, batch_id, conflict=payload`.
- `_utc_stamp(now: datetime | None = None) -> str`: `(now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")` (naive UTC text; one stamp per invocation).

No service method writes outbox, receipts, tags, facts/decisions/beliefs except `owner` via `update_owner`, or pending rows except admin resolve. No method reads/writes projections.

## 5. CLI — `src/memory_server/admin_cli.py` and `cli.py` registration (frozen)

### 5.1 Module and registration

`admin_cli.py` top-level imports only stdlib (`json`, `os`, `re`, `sqlite3`, `urllib.parse`, `pathlib`) and `typer` plus `from memory_server import storage_lock` (light). Heavy imports (`AdminService`, `AdminRepository`, `AdminError`, parse helpers) occur inside command functions so `import memory_server.cli` and `memory-server --help` do not import SQLAlchemy/storage models. Module defines `app = typer.Typer(help="Local-only CMMS store administration (S3).", no_args_is_help=True)`. `cli.py` adds after line 60:
```python
from memory_server.admin_cli import app as admin_app  # noqa: E402

app.add_typer(admin_app, name="admin")
```
No other `cli.py` change.

### 5.2 Commands and flags (exact)

1. `owner-transfer`
   `--db PATH` (required), `--data-root PATH` (required), `--request PATH` (required), `--actor TEXT` (required), `--reason TEXT` (required), `--dry-run` flag default False, `--confirm` flag default False, `--acknowledge-projection-rebuild` flag default False.
2. `conflicts-list`
   `--db PATH` (required), `--data-root PATH` (required), `--status TEXT` default `"open"` (must be `open|resolved|all`).
3. `conflicts-resolve`
   `--db PATH` (required), `--data-root PATH` (required), `--conflict-id TEXT` (required), `--actor TEXT` (required), `--reason TEXT` (required), `--dry-run` flag, `--confirm` flag.

Mode rules: for `owner-transfer` and `conflicts-resolve`, exactly one of `--dry-run`/`--confirm` must be set; both or neither -> `E_ADMIN_CONFIRM_REQUIRED` exit 1. For `owner-transfer`, `--confirm` additionally requires `--acknowledge-projection-rebuild` (else same `E_ADMIN_CONFIRM_REQUIRED`); `--acknowledge-projection-rebuild` with `--dry-run` is accepted and ignored. `conflicts-list` has no mode flags; unknown flags are Typer usage errors (exit 2).

### 5.3 Execution order (no-mutation guarantee)

1. Validate mode flags and actor/reason (`validate_actor_reason`) / status / conflict-id syntax; for `owner-transfer` read `--request` with `storage_lock.open_file_nofollow(request_path)` (no create/truncate; symlink/hardlink/special -> `E_ADMIN_INVALID`), read at most 65537 bytes, reject >65536, then `parse_transfer_request`.
2. Validate paths `_validate_paths(db, root)` (§5.4); failure `E_ADMIN_INVALID`; before any lock or DB open; never mutates.
3. **Confirm writes only** (`--confirm`): open read-only connection and check schema revision `0014` + `audit_schema_ok` before acquiring the lock. This guarantees wrong-schema/malformed-schema failures create no lock file and touch no files. Close ro connection.
4. **Confirm writes only**: acquire `lock = RuntimeStorageLock.acquire_exclusive(data_root, timeout=0.0)` (no wait; held -> `StorageLockError` -> `E_ADMIN_LOCKED`; never creates a second lock file or replaces entry). Then open writable connection; service begins `BEGIN IMMEDIATE`; re-check schema revision + audit shape inside the transaction (TOCTOU guard; mismatch -> rollback `E_ADMIN_SCHEMA`). `finally`: `lock.release()` and close connection before exit.
5. **Dry-run / list**: open read-only connection (never lock, never write, no lock file creation); check schema revision `0014` and `audit_schema_ok`; run service preview/list; close. Dry-run transfer validates audit shape too so preview matches apply.
6. Emit exactly one JSON object on **stdout**. Exit 0 on success; exit 1 on any `AdminError`/`StorageLockError`/mapped sqlite error; exit 2 only for Typer/Click argument parsing errors (missing option/unknown flag), which perform no work. Handled errors never print traceback.

Ordering: flags -> actor/reason/status/conflict-id -> request file parse -> path validation -> (confirm precheck schema) -> lock -> DB. Malformed input never creates lock file/touches DB; wrong schema never creates lock file; active lock never changes DB/audit; dry-run never writes.

### 5.4 Path validation, connections and URI policy

`_validate_paths(db_raw: str, root_raw: str) -> tuple[Path, Path]`:
- require both absolute (`Path.is_absolute()`), reject NUL/blank; lexically normalize with `Path(os.path.abspath(os.path.expanduser(str(raw))))` (no symlink resolution);
- `os.path.commonpath([str(root), str(db)]) == str(root)` and `db != root`; else `E_ADMIN_INVALID`;
- `with storage_lock.open_directory_nofollow(root): pass` (root exists as real dir, no symlink component);
- `with storage_lock.open_file_nofollow(db): pass` (db exists, regular, single link, no symlink in chain); any `StorageLockError` -> `E_ADMIN_INVALID` details `{"reason": exc.code}`;
- lock root is exactly `data_root`; lock entry is `data_root/.cmms-storage.lock` (no alternative name).

Connections:
- writable: `sqlite3.connect(str(db), isolation_level=None)`, `row_factory = sqlite3.Row`, `PRAGMA busy_timeout = 5000`.
- read-only: if `Path(str(db) + "-wal").exists()` or `Path(str(db) + "-journal").exists()`: reject `E_ADMIN_LOCKED` (`"store has WAL/journal sidecars; stop runtime/checkpoint before read-only admin"`) — guarantees dry-run/list never create or modify SQLite sidecars and never read a hot/uncheckpointed state. Otherwise URI `"file:" + urllib.parse.quote(str(db), safe="/") + "?mode=ro&immutable=1"` (precedent `profile_migration.py:333,1277`), `uri=True`, `isolation_level=None`, `row_factory = sqlite3.Row`, `PRAGMA busy_timeout = 5000`. Probe proved `mode=ro` alone creates `-shm`/`-wal` on a clean WAL-mode DB, while `mode=ro&immutable=1` creates no files; tests snapshot directory entries/bytes around dry-run/list and require equality.
- Schema check: `repo.schema_revisions() == ("0014",)` else `E_ADMIN_SCHEMA`; `repo.audit_schema_ok()` must be true for all three commands (transfer/resolve dry-run and confirm; list too) to fail closed on tampered 0014 stores.

### 5.5 Closed JSON request/output envelopes

Request file (owner-transfer) exact schema:
```json
{"transfers": [
  {"record_type": "fact|decision|belief", "record_id": "string",
   "expected_owner": "direct:... or gateway:...", "to_owner": "direct:... or gateway:...",
   "expected_version": "string"}
]}
```
No extra keys at any level; 1..100 items; max 65536 bytes; UTF-8; JSON only. `expected_version` must be a JSON string (integers rejected). Duplicate `(record_type, record_id)` rejected. Skills/unknown types per §4.1.

Success output (`typer.echo(json.dumps(payload, sort_keys=True, ensure_ascii=False))`, one line on stdout):
- owner-transfer: `{"ok":true,"command":"owner-transfer","mode":"dry-run"|"confirm","dry_run":bool,"schema_revision":"0014","batch_id":str|null,"projection_rebuild_required":true,"changed":int,"unchanged":int,"items":[{"index":int,"record_type":str,"record_id":str,"expected_owner":str,"to_owner":str,"expected_version":str,"current_owner":str,"current_version":str,"action":"transfer"|"unchanged"}]}`. `projection_rebuild_required` always `true` for this command (both modes, even all-unchanged). `batch_id` non-null only when confirm wrote ≥1 audit row (UUID shared by all audit rows in invocation); null for dry-run and all-no-op.
- conflicts-list: `{"ok":true,"command":"conflicts-list","schema_revision":"0014","status":"open"|"resolved"|"all","conflicts":[<V5 payload objects>]}`; empty allowed; ordered `(created_at ASC, id ASC)` across all owners.
- conflicts-resolve: `{"ok":true,"command":"conflicts-resolve","mode":"dry-run"|"confirm","dry_run":bool,"schema_revision":"0014","conflict_id":str,"action":"resolve"|"unchanged","changed":bool,"batch_id":str|null,"conflict":<V5 payload>}`. Dry-run `changed` reflects would-change; `batch_id` null; payload current row. Confirm on open: `changed=true`, `batch_id` UUID, payload status resolved/resolved_at/reason updated. Confirm already-resolved: `changed=false`, `action="unchanged"`, `batch_id=null`, payload unchanged (original reason/timestamp preserved).

Error output (stdout, exit 1): `{"ok":false,"command":"owner-transfer"|"conflicts-list"|"conflicts-resolve","error":{"code":"E_ADMIN_*","message":<stable table>,"details":{...}}}`. No traceback, no raw SQL, no filesystem contents. Actor/reason values never echoed in error/success output.

Error code map (`AdminError` service/repo; `StorageLockError` mapped in CLI):
- `E_ADMIN_INVALID`: malformed JSON/UTF-8/size/keys/types/batch size/duplicates/record id/version/status/flags syntax/paths, invalid owner token non-reserved, fallback unknown error.
- `E_ADMIN_COMMON_UNSUPPORTED`: `expected_owner`/`to_owner` null/empty/`common`/`all`/`ownerless`/`~unclassified`. (Stored NULL/non-concrete source is `E_ADMIN_RECORD_NOT_ELIGIBLE`.)
- `E_ADMIN_NOT_FOUND`: fact/decision/belief id absent.
- `E_ADMIN_RECORD_NOT_ELIGIBLE`: `creator_kind != 'known_identity'`, stored owner NULL/non-concrete, or `record_type == 'skill'`.
- `E_ADMIN_OWNER_MISMATCH`: current owner != expected_owner (after unchanged/target check), or UPDATE rowcount !=1.
- `E_ADMIN_VERSION_MISMATCH`: `str(stored_version) != expected_version`.
- `E_ADMIN_COLLISION`: active target-partition collision (existing or intra-batch) or DB unique-index backstop; details include source id, target owner and both colliding id lists.
- `E_ADMIN_PENDING_CONFLICT`: open pending conflict references record (`common_record_id` or `profile_record_id`); details list conflict IDs.
- `E_ADMIN_CONFLICT_NOT_FOUND`: conflicts-resolve id absent.
- `E_ADMIN_SCHEMA`: revision missing/not exactly `("0014",)`, or `admin_audit` table/indexes/columns/triggers/FKs missing or mismatched; missing required tables mapped from SQLite errors.
- `E_ADMIN_CONFIRM_REQUIRED`: neither/both mode flags, or transfer confirm without `--acknowledge-projection-rebuild`.
- `E_ADMIN_LOCKED`: exclusive lock unavailable/active runtime, lock errors, SQLite locked/busy, or read-only command sees WAL/journal sidecars.
`StorageLockError` mapping in CLI: lock codes `E_LOCK_TIMEOUT`/`E_LOCK_PERMISSION`/`E_LOCK_ENTRY_UNSAFE`/`E_ARTIFACT_IDENTITY_CHANGED`/`E_LOCK_UNSUPPORTED` -> `E_ADMIN_LOCKED` (details `{"lock": code}`); path codes during `_validate_paths` -> `E_ADMIN_INVALID`; path codes during lock acquisition other than symlink/special/identity -> `E_ADMIN_LOCKED`, `E_PATH_SYMLINK_*`/`E_PATH_SPECIAL_FILE`/`E_ARTIFACT_IDENTITY_CHANGED` -> `E_ADMIN_INVALID`.

No secrets are read or logged: CLI never reads env credentials, tokens, or control store; actor/reason are operator-attested text only.

## 6. Tests and gates (frozen)

### 6.1 New `tests/test_v7_admin_transfer.py`

Reuse pattern helpers from `tests/test_pr3_migration_graph.py` (`_ini`, `_run`) and `tests/test_v3b_fact_decision_tags.py` style. Frozen helpers:
- `_sub(tmp_path, name)` -> `(db, ini)`; `_version(db)`; CLI tests use alembic `_run(ini, "upgrade", "0014")` then direct sqlite seeding helpers `_seed_fact(db, id, *, owner, kind="known_identity", version="1", subject=None, predicate="rel", object_=None, lifecycle="active")`, `_seed_decision(...)` with context/dedup_key/version, `_seed_belief(...)` with proposition, version int, lifecycle active; `_seed_conflict(...)` pending row. Helpers insert explicit NOT NULL columns (facts/decisions include all 15 columns; beliefs include `source_ids`/`tags` `'[]'` JSON and integer version).
- `_audit_shape(db)` returns `(normalized table sql, sorted index tuples, columns via table_xinfo projected (name,type,notnull,pk), sorted fk list, {trigger name: normalized sql})` for `admin_audit`.
- `_audit_rows(db)` returns list of dicts ordered `created_at, id`; `_run_cli(args)` uses `typer.testing.CliRunner()` on `memory_server.cli.app`; `_json(result)` parses `json.loads(result.output.strip().splitlines()[-1])`; `_assert_err(result, code)` asserts exit 1 and parsed `ok is False`, `error.code == code`.
- `_dir_snapshot(root)` returns sorted `(relative_path, sha256 bytes)` of all files under root (db + lock + sidecars) for dry-run/list purity.

Six nodes (names exact):
1. `test_v7_migration_0014_shape_idempotent_failclosed_and_downgrade(tmp_path)`:
   - load migration via `importlib.util.spec_from_file_location("v7_migration_0014", PROD/"alembic/versions/0014_admin_audit.py")`; assert `revision=="0014"`, `down_revision=="0013"`.
   - upgrade `0013`; seed core rows in facts/decisions/beliefs/pending_conflicts/tags/fact_tags/decision_tags; snapshot core rows + DDL; upgrade `0014`; assert version `["0014"]`, core rows/DDL unchanged; fresh `Base.metadata.create_all` includes admin_audit + triggers and `_audit_shape(db)==_audit_shape(fresh)`; assert trigger names/SQL normalized equal migration constants and `PRAGMA foreign_key_list('admin_audit')==[]`.
   - second `upgrade 0014` no-op; precreated: upgrade `0013`, `AdminAuditORM.__table__.create(engine)` (fires model triggers), upgrade `0014` succeeds shape equal; partial (only table DDL, no triggers/indexes) fails `0014 incompatible admin audit schema`, version stays `0013`, shape unchanged; malformed trigger (valid table/indexes + altered or extra trigger) fails closed unchanged; injected DDL fault on `CREATE TRIGGER admin_audit_no_delete` raises, version stays `0013`, no admin_audit objects left, core rows unchanged; missing-table cases for each of facts/decisions/beliefs/pending_conflicts fail `0014 requires <table> table`, version `0013`.
   - empty downgrade `0014→0013`: version `0013`, admin_audit table/indexes/triggers absent, core rows intact, integrity ok; re-upgrade restores identical shape; non-empty downgrade: insert valid audit row directly, snapshot, downgrade `0013` -> non-zero stderr contains `0014 cannot downgrade with existing admin audit rows`, version `0014`, table/shape/audit row unchanged.
   - trigger immutability direct SQL: `UPDATE admin_audit SET actor='x'` and `DELETE FROM admin_audit` raise sqlite error containing `admin_audit is append-only`, row unchanged; invalid shape inserts rejected by CHECK (`owner_transfer` with NULL old_owner; `conflict_resolve` with record_id non-NULL); pins: `ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0014"})`, `graph.get_heads()==["0014"]`, `0014_admin_audit.py` exists, no `0015` in both locations.
2. `test_v7_transfer_only_owner_changes_and_audit_rows(tmp_path)`: seed owned known_identity fact/decision/belief (belief version int 1) + skills + common/legacy/unclassified/known_identity-NULL rows; capture full row snapshots (all columns) and dir snapshot; dry-run 3-item transfer request -> exit 0, `dry_run=true`, `projection_rebuild_required=true`, `batch_id=null`, actions transfer, no audit rows, directory snapshot unchanged (no lock file/sidecars); confirm without ack -> `E_ADMIN_CONFIRM_REQUIRED` no change; confirm with ack -> exit 0, 3 changed, `batch_id` uuid; three rows changed ONLY in `owner` (all other columns exact incl. version/updated_at/created_at/creator/source/tags); three audit rows share batch_id and created_at (regex `^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{6}$`), action owner_transfer, actor/reason stripped, record_type/id, old/new concrete owners, old_version ("1" for belief); skills-only request -> `E_ADMIN_RECORD_NOT_ELIGIBLE`; per-item legacy_label/NULL, unclassified, known_identity+NULL rejected `E_ADMIN_RECORD_NOT_ELIGIBLE`; `null`/`"common"`/`"all"`/`"~unclassified"` targets and source -> `E_ADMIN_COMMON_UNSUPPORTED`; wrong schema DB at `0013` confirm -> `E_ADMIN_SCHEMA` with directory snapshot/DB unchanged and no lock file; active lock held via `RuntimeStorageLock.acquire_exclusive(data_root, timeout=0.0)` (release in finally) confirm -> `E_ADMIN_LOCKED` no DB/audit change.
3. `test_v7_cas_collision_batch_atomicity(tmp_path)`: wrong expected_owner -> OWNER_MISMATCH; wrong version -> VERSION_MISMATCH; numeric expected_version -> INVALID; belief stored version 2 accepts `"2"` rejects `"1"`; missing id -> NOT_FOUND; ineligible id -> NOT_ELIGIBLE; duplicate `(record_type,id)`; >100 items (101) -> INVALID; malformed JSON/UTF-8/extra key/missing key/wrong type -> INVALID; blank/overlong/control actor/reason -> INVALID; collisions: target partition active collision for fact same dedup_key, decision same (context,dedup_key), belief proposition `.strip().lower()` equal -> `E_ADMIN_COLLISION` details include source id, colliding id and target owner; common-partition row with same key does not block; inactive target duplicate (archived/stale) does not block; belief inactive `validated`/`candidate` does not block (only lifecycle active); intra-batch two sources same key same target -> COLLISION lists both ids; batch atomicity: batch [valid transfer item, colliding item] fails whole with zero owner changes and zero audit rows; pre-existing target row unchanged.
4. `test_v7_idempotence_repeat_version_and_batch_caps(tmp_path)`: apply transfer; snapshot DB; repeat identical request confirm -> exit 0 `changed=0`, `unchanged=1`, `batch_id=null`, zero new audit rows, row unchanged; direct SQL bump source row version to `'2'` then retry expected_version `"1"` -> VERSION_MISMATCH; target already current with matching version and mismatched expected_owner -> unchanged no-op; exactly 100 items succeeds (seed 100 facts distinct keys in one target? avoid intra-batch collisions), 101 -> INVALID; empty transfers list -> INVALID; dry-run returns action plan for changed/unchanged without writes.
5. `test_v7_admin_pending_conflicts_visibility_resolve_and_transfer_block(tmp_path)`: seed facts/conflicts for direct:desk-a and direct:desk-b plus common side, statuses open/resolved; `conflicts-list --status open` (no actor) returns all owners ordered; `all`/`resolved` filters; payload key set exactly V5 14 keys; `conflicts-list --status bogus` -> INVALID; resolve dry-run open conflict: exit 0 action resolve changed true batch_id null, DB/dir snapshot unchanged, no audit; confirm open: exit 0 changed true batch_id uuid, pending row only status/resolved_at/reason changed (reason trimmed), audit row action conflict_resolve with all record/owner/version fields NULL and conflict_id set, shared timestamp/payload; facts/decisions/beliefs/receipts/outbox snapshots unchanged; repeat confirm already-resolved -> exit 0 action unchanged changed false batch_id null, no new audit, original resolved_at/reason preserved; missing id -> CONFLICT_NOT_FOUND; transfer record referenced as `common_record_id` or `profile_record_id` by open pending -> `E_ADMIN_PENDING_CONFLICT` details conflict_ids list, no owner change/audit; after admin resolve that conflict, same transfer succeeds; resolved conflict history untouched; V5 `ConflictRepository.list_conflicts` caller filter behavior unchanged (existing V5 tests gate).
6. `test_v7_audit_immutability_and_no_ordinary_surface(tmp_path)`: after successful transfer/resolve, direct SQL UPDATE/DELETE on admin_audit raise `admin_audit is append-only`; failed validation/dry-run/no-op writes create zero audit rows; MCP inventory unchanged: `from tests.test_runtime_baseline import expected_current_mcp_tools` equals the 18 names and no name contains `"admin"`; `schema_v1.tool_schemas()` has no `owner`/`all_owners`/admin tool; read-only surface hashes equal §1.1 constants at 39f1d12 (`storage/outbox.py`, `storage/repositories/{fact_repo,decision_repo,belief_repo}.py`, `storage/dedup.py`, `sqlite_provider.py`, `remote_beliefs.py`, `tests/test_v2c_owner_retrieval.py`, `tests/fixtures/runtime_contracts.json`, contracts three schemas); no new admin route/tool file outside `admin_cli.py`/`admin_service.py`/`admin_repo.py`.

### 6.2 Gate commands (isolated scratch env; synthetic disposable DBs only; record argv/cwd/exit/HEAD/tree/log hashes; no live CMMS, no installs, no push)

```bash
# focused V7 + V5 + V2C
.venv/bin/python -m pytest -q tests/test_v7_admin_transfer.py tests/test_v5_pending_conflicts.py tests/test_v2c_owner_retrieval.py
# write/security/regression
.venv/bin/python -m pytest -q tests/test_application_memory.py tests/test_learn.py tests/test_lifecycle_p3.py tests/test_pr13_atomicity.py tests/test_v2_owner_fact_dedup.py tests/test_v2b_owner_decision_belief.py tests/test_v3_canonical_tags.py tests/test_v3b_fact_decision_tags.py tests/test_v4b2b_gateway_identity.py tests/gateway/test_http_ingestion.py tests/gateway/test_http_security.py
# migration/head pins
.venv/bin/python -m pytest -q tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py tests/test_migration_fact_dedup.py tests/test_migration_decision_dedup.py tests/test_v4_entrypoint_eligibility.py tests/test_v4b_projection_ownership.py tests/test_v4b2_graph_ownership.py tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py
# contract/parity/native (record pre-existing C00 baseline; never claim pass)
.venv/bin/python -m pytest -q tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/test_native_schema_contract.py
# review-gate confirmation only (baseline BASE f1 pair remains; no new red)
.venv/bin/python -m pytest -q tests/test_cmms_series_review_gates.py
# V1 capsule only if authorized clean capsule present; absence = EVIDENCE_GAP, not PASS
.venv/bin/python -m pytest -q tests/test_v1_owner_identity.py
# static/hygiene
.venv/bin/python -m ruff check <changed python paths>
git diff --check
gitleaks dir --no-banner --redact .   # absence of binary = evidence gap; triage findings
```
(`.venv/bin/python` matches `tests/test_pr3_migration_graph.py:16-18`; if absent use `sys.executable`; do not install dependencies.) No modification to `tests/test_v2c_owner_retrieval.py` or `tests/test_v5_pending_conflicts.py`.

## 7. Scope lock / stop conditions

Editable paths used by V7 (19 of 20 allowlisted; `storage/repositories/conflict_repo.py` remains unmodified):
`alembic/versions/0014_admin_audit.py` (new), `storage/models/admin_audit.py` (new), `storage/models/__init__.py`, `storage/repositories/admin_repo.py` (new), `src/memory_server/application/admin_service.py` (new), `src/memory_server/admin_cli.py` (new), `src/memory_server/cli.py`, `src/memory_server/profile_migration.py`, `tests/test_v7_admin_transfer.py` (new), `tests/test_pr3_migration_graph.py`, `tests/test_profile_migration.py`, `tests/test_migration_decision_context.py`, `tests/test_v4_entrypoint_eligibility.py`, `tests/test_v4b_projection_ownership.py`, `tests/test_v4b2_graph_ownership.py`, `tests/test_v4b2b_gateway_identity.py`, `tests/test_v3b_fact_decision_tags.py`, `tests/gateway/test_relation_versions.py`, `tests/gateway/test_online_rebuild.py`.

No changes to historical migrations `0001..0013`, `migrations/versions/*`, `storage/models/{fact,decision,belief,skill,pending_conflict,tag}.py`, `storage/outbox.py`, `storage/dedup.py`, `storage/repositories/{fact_repo,decision_repo,belief_repo,conflict_repo}.py`, `sqlite_provider.py`, `remote_beliefs.py`, `relation_repo.py`, `graph_provider.py`, `application/{graph_read_service,inspection_service,lifecycle_service,memory_read_service,remote_lifecycle,remote_relations,retrieval_trace}.py`, `services/lifecycle_service.py`, `transports/http/routes/diagnostics.py`, `tests/test_v4c_gateway_owner_scope.py`, `contracts/*`, `tests/fixtures/runtime_contracts.json`, `native/schema_v1.py`, `plugin-dist/*`, MCP tool definitions, gateway routes/DTOs, tests/test_v5_pending_conflicts.py, tests/test_v2c_owner_retrieval.py, `/home/shtorm/memory-server-dev`, live stores. STOP for any deviation from recorded owner rulings, any transfer to common/ownerless or visibility/projection change, automatic projection refresh/outbox write, ordinary connector owner input/transfer, cross-store move, admin network/MCP/gateway surface, non-idempotent/non-fail-closed/unsafe 0014, downgrade dropping audit rows, head != 0014/pin missed, mutable audit, transfer writing any field other than owner, dry-run writing/sidecar creation, lock/path/schema guard bypass, visibility/projection regression, read-only suite edit outside allowlist, V1 capsule absence treated as PASS, pre-existing C00/BASE failures claimed as pass, cap/path/time breach, or scope ambiguity.

## 8. DETAIL acceptance checklist

- [ ] Entrypoint/sub-app structure locked (§5.1, `pyproject.toml:53`, `cli.py:52-60`).
- [ ] Belief `str()` version normalization locked (§1.2(b), §4.2 step 3).
- [ ] Belief collision only via preflight normalized-proposition SELECT, no new index (§1.2(c), §3.4).
- [ ] Lock/no-follow reuse and read-only immutable policy locked (§1.2(d), §5.4).
- [ ] 0014 DDL/indexes/triggers/CHECK/downgrade refusal + ORM trigger parity locked (§2).
- [ ] 11 files/12 head-pin location groups and no-0014→no-0015 flips locked (§2.4).
- [ ] V4C baseline delta re-verified at 39f1d12: moved cites/hashes updated, no V7 assumption invalidated, gateway_pin remains green.
- [ ] 18-tool inventory/contracts/native untouched (§1.2(e), §6.1 node 6).
- [ ] CLI flags/JSON schemas/outputs/exit codes/error map locked (§5).
- [ ] 20-path/≤2200 LOC/≤8h caps respected; 19 paths used (§7).
