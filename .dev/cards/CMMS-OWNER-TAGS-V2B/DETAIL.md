# CMMS-OWNER-TAGS-V2B — S2 DETAIL (review candidate)

**Subject/authority.** `/home/shtorm/projects/cmms-owner-tags-candidate`, detached HEAD `6a2a53b93882d33733905d0460ee1a1e2ba277b9`, tree `9c142c04a4635eb6d1465caa318f03a0c5b452ca` (product tree of V2A commit `22a61bc`). Independently APPROVED PLAN, frozen inputs (SHA-256): `SPEC.md` `d53d229bd3f9be718828bfa7f6479287aa6b1d7359511975ed512eac7143fae1`; `PLAN.md` `7f95224a2f623ee9dc9ac9509a59c5d8cf5dc0d28818ed95a2071ea70b6880d0`; `ORCHESTRATION_PLAN.md` `c90140425b19d1d1a63745c90bd8b252ad8d812a2b2d9bf26671b7fe76b6e87b`. Parent authority is SPEC's pinned parent. This file is **not** IMPL approval: freeze/hash it, independently review exact bytes and route, then implement. No product/test/migration writes or execution in DETAIL stage. `tools: graph=none (no index in subject; build writes forbidden) context7=not-needed (local SQLite/SQLAlchemy patterns verified in source; SQLite uniqueness strings probed on local driver: common `UNIQUE constraint failed: decisions.context, decisions.dedup_key`, owner `UNIQUE constraint failed: decisions.owner, decisions.context, decisions.dedup_key`, both `sqlite_errorname='SQLITE_CONSTRAINT_UNIQUE'`)`.

**Route after DETAIL APPROVE:** IMPL and every FIX code/test writer = `opencode-go / deepseek-v4.1-flash` (delegation option `ds-flash`); independent DETAIL/code/delta reviewer = `opencode-go / glm-5.3` via OpenCode, verify observed provider/model before gated review. Any route change needs re-freezing and review of this block; never substitute silently. This tier is sufficient for prescribed migration/check/retry hunks and bounded tests; no unscripted design is delegated. A leaky seam means STOP/DETAIL correction, not an unreviewed route swap. Budget: **≤20 editable paths, ≤1000 net product+test LOC, ≤6 active-work hours**; waits/reviews excluded. Card `.dev/cards/CMMS-OWNER-TAGS-V2B/{SPEC.md,PLAN.md,ORCHESTRATION_PLAN.md,DETAIL.md}` are non-product artifacts: preserve frozen bytes; commit separately after gates if authorized; never blanket-stage untracked files.

## Exact editable paths and boundaries

1. `storage/models/decision.py`  2. `alembic/versions/0010_owner_decision_dedup.py` (**new**)  3. `storage/repositories/decision_repo.py`  4. `storage/repositories/belief_repo.py`  5. `src/memory_server/services/ingestion_service.py`  6. `src/memory_server/api/learn.py`  7. `src/memory_server/application/contracts.py`  8. `src/memory_server/application/memory_service.py`  9. `src/memory_server/application/belief_service.py`  10. `src/memory_server/transports/mcp_stdio.py`  11. `src/memory_server/profile_migration.py`  12. `tests/test_pr3_migration_graph.py`  13. `tests/test_profile_migration.py`  14. `tests/test_migration_decision_context.py`  15. `tests/gateway/test_relation_versions.py`  16. `tests/gateway/test_online_rebuild.py`  17. `tests/test_learn.py` (**only the gated `find_existing` stub signature/forwarding**)  18. `tests/test_v2b_owner_decision_belief.py` (**new**)  19. `tests/test_graph_provider.py` (**conditional stamp-only**)  20. `tests/test_lancedb_provider.py` (**conditional stamp-only**).

All other product/test paths are read-only, especially historical `migrations/versions/*` including `6a7b8c9d0e1f_add_decision_unique_constraint.py` and `7a1b2c3d4e5f_canonical_decision_context.py`, `alembic/versions/0001..0009`, `migrations/versions/b2f3a4c5d6e7_add_fact_dedup_key.py`, `storage/models/fact.py`, `storage/models/belief.py`, `storage/repositories/fact_repo.py`, `src/memory_server/providers/sqlite_provider.py`, `src/memory_server/api/get_context.py`, `tests/test_v1_owner_identity.py`, `tests/test_mcp_contract_parity.py`, `tests/test_application_memory.py`, `tests/test_get_context.py`, `tests/gateway/test_context_equivalence.py`, `tests/test_cmms_series_review_gates.py`, `tests/test_application_beliefs.py`, beliefs tests, skills, adapters, tags, runtime config. No retrieval/`all_owners`/secondary-lane change, no new public tool parameter, no identity in remote/plugin/bulk/background/skills writers, no `replace_belief_id` owner gating, no dependency addition. No live repos `/home/shtorm/memory-server-dev` or `/home/shtorm/memory-server`, no live DB/tests. 6a/7a are **not** edited: `6a7b8c9d0e1f` early-returns as soon as `decisions.dedup_key` exists (line 87) without validating the index, and `7a1b2c3d4e5f` is data-only; on ORM-precreated tables the new decision shape survives both, `0009` owns facts only, and `0010` recognizes the exact new decision shape as a no-op. Nothing forces the decision index (`INDEXED BY`/consumer trap exists only for facts), so reusing `uq_decisions_context_dedup_active` for the common partition keeps `tests/test_get_context.py:21-31`'s drop helper and existing name-only checks working without weakening them.

## 1. Migration `0010`, one SQLite transaction

`alembic.ini` combines both catalogs. New file literal metadata: `revision = "0010"`, `down_revision = "0009"`, `branch_labels = None`, `depends_on = None`. Active predicate verbatim for both new indexes: `lifecycle_state IN ('candidate', 'validated', 'active')`. Old shape at 0009 is the single global unique index `CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) WHERE lifecycle_state IN ('candidate', 'validated', 'active')`. New shape is exactly:

```sql
CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key)
  WHERE lifecycle_state IN ('candidate', 'validated', 'active') AND owner IS NULL;
CREATE UNIQUE INDEX uq_decisions_owner_context_dedup_active ON decisions (owner, context, dedup_key)
  WHERE lifecycle_state IN ('candidate', 'validated', 'active') AND owner IS NOT NULL;
```

`storage/models/decision.py:DecisionORM.__table_args__` (lines 27-37) becomes the two `Index` entries below (same names/column order/`unique=True`/`sqlite_where=text(...)`; keep `ix_decisions_created_type_id` and all columns untouched):

```python
Index("uq_decisions_context_dedup_active", "context", "dedup_key", unique=True,
      sqlite_where=text("lifecycle_state IN ('candidate', 'validated', 'active') AND owner IS NULL")),
Index("uq_decisions_owner_context_dedup_active", "owner", "context", "dedup_key", unique=True,
      sqlite_where=text("lifecycle_state IN ('candidate', 'validated', 'active') AND owner IS NOT NULL")),
```

Implement `0010` with `op.get_bind().exec_driver_sql`, no `IF NOT EXISTS` and no row mutation, following `0009_owner_fact_dedup.py` structure. At top of each direction: `if not conn.connection.driver_connection.in_transaction: conn.exec_driver_sql("BEGIN")` (`0008`/`0009` `_begin` pattern); never `commit`. Before DDL validate `decisions` columns `dedup_key`, `owner`, `lifecycle_state` via `PRAGMA table_xinfo('decisions')`, and inspect `sqlite_master` (`type='index'`, `tbl_name='decisions'`), `PRAGMA index_list('decisions')` (unique/origin/partial), `PRAGMA index_xinfo('<fixed name>')` (key=1 rows ordered, ignoring auxiliary key=0). Use fixed names only and the same whole-string anchored parser as 0009: strip outer whitespace/at most one terminal `;`, then `re.fullmatch` of `CREATE\s+UNIQUE\s+INDEX <escaped name> ON decisions (<escaped ordered columns>) WHERE lifecycle_state\s+IN\s*\(\s*'candidate'\s*,\s*'validated'\s*,\s*'active'\s*\)` plus exactly ` AND owner IS NULL`, ` AND owner IS NOT NULL`, or nothing for the old shape; case-insensitive tokens and whitespace only around punctuation; never `startswith`/whitespace deletion. Exact module shape (all names literal; helpers are the 0009 helpers with table `decisions`):

```python
def _begin(conn):
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")

def _require_columns(conn):
    columns = {str(r[1]) for r in conn.exec_driver_sql("PRAGMA table_xinfo('decisions')")}
    missing = sorted({"dedup_key", "owner", "lifecycle_state"} - columns)
    if missing:
        raise RuntimeError("0010 requires decisions columns: " + ", ".join(missing))

def _index_sql(conn, name):
    return conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name='decisions' AND name=?", (name,)
    ).scalar_one_or_none()

def _ddl_matches(sql, name, unique, columns, owner_predicate):
    if not sql:
        return False
    text = sql.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    unique_sql = r"UNIQUE\s+" if unique else ""
    columns_sql = r"\s*,\s*".join(re.escape(column) for column in columns)
    suffix = rf"\s+AND\s+{re.escape(owner_predicate)}" if owner_predicate else ""
    pattern = re.compile(
        rf"CREATE\s+{unique_sql}INDEX\s+{re.escape(name)}\s+ON\s+decisions\s*\(\s*{columns_sql}\s*\)\s+"
        rf"WHERE\s+lifecycle_state\s+IN\s*\(\s*'candidate'\s*,\s*'validated'\s*,\s*'active'\s*\){suffix}",
        flags=re.IGNORECASE,
    )
    return pattern.fullmatch(text) is not None

def _index_state(conn):
    return {str(row[1]): (int(row[2]), str(row[3]), int(row[4]))
            for row in conn.exec_driver_sql("PRAGMA index_list('decisions')")}

def _key_columns(conn, name):
    return [(str(row[2]), int(row[3]), str(row[4]))
            for row in conn.exec_driver_sql(f"PRAGMA index_xinfo('{name}')") if int(row[5]) == 1]

def _shape_ok(conn, shape, *, other_names_absent):
    state = _index_state(conn)
    if any(name in state for name in other_names_absent):
        return False
    for name, (unique, columns, owner_predicate) in shape.items():
        item = state.get(name)
        if item is None or item != (int(unique), "c", 1):
            return False
        if not _ddl_matches(_index_sql(conn, name), name, unique, columns, owner_predicate):
            return False
        if _key_columns(conn, name) != [(column, 0, "BINARY") for column in columns]:
            return False
    return True

revision = "0010"; down_revision = "0009"; branch_labels = None; depends_on = None
_ACTIVE_WHERE = "lifecycle_state IN ('candidate', 'validated', 'active')"
_COMMON_WHERE = f"{_ACTIVE_WHERE} AND owner IS NULL"
_OWNER_WHERE = f"{_ACTIVE_WHERE} AND owner IS NOT NULL"
_NEW_SHAPE = {
    "uq_decisions_context_dedup_active": (True, ("context", "dedup_key"), "owner IS NULL"),
    "uq_decisions_owner_context_dedup_active": (True, ("owner", "context", "dedup_key"), "owner IS NOT NULL"),
}
_OLD_SHAPE = {"uq_decisions_context_dedup_active": (True, ("context", "dedup_key"), None)}

def upgrade():
    conn = op.get_bind(); _begin(conn); _require_columns(conn)  # dedup_key, owner, lifecycle_state
    if _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        return  # exact new shape (ORM create_all): no-op
    if not _shape_ok(conn, _OLD_SHAPE, other_names_absent=("uq_decisions_owner_context_dedup_active",)):
        raise RuntimeError("0010 incompatible decision indexes")  # fail closed, no mutation
    conn.exec_driver_sql("DROP INDEX uq_decisions_context_dedup_active")
    conn.exec_driver_sql(f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) WHERE {_COMMON_WHERE}")
    conn.exec_driver_sql(f"CREATE UNIQUE INDEX uq_decisions_owner_context_dedup_active ON decisions (owner, context, dedup_key) WHERE {_OWNER_WHERE}")
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0010 failed to install the owner-partitioned decision indexes")

def downgrade():
    conn = op.get_bind(); _begin(conn); _require_columns(conn)
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0010 incompatible decision indexes")
    collision = conn.exec_driver_sql(
        f"SELECT context, dedup_key FROM decisions WHERE {_ACTIVE_WHERE} "
        "GROUP BY context, dedup_key HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if collision is not None:
        raise RuntimeError("0010 cannot downgrade: active decision dedup_key collision across owners")
    conn.exec_driver_sql("DROP INDEX uq_decisions_context_dedup_active")
    conn.exec_driver_sql(f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) WHERE {_ACTIVE_WHERE}")
    conn.exec_driver_sql("DROP INDEX uq_decisions_owner_context_dedup_active")
    if not _shape_ok(conn, _OLD_SHAPE, other_names_absent=("uq_decisions_owner_context_dedup_active",)):
        raise RuntimeError("0010 downgrade did not restore the 0009 decision index")
```

Accepted upgrade shapes only: **(a)** exact old global unique index and both owner index names absent (replace with displayed DDL); **(b)** both exact new indexes (old name is now common unique with `AND owner IS NULL`, owner index exists) => no-op. Any partial/mixed/malformed index (missing, wrong unique, wrong columns/order, wrong predicate, owner index present with old global shape) => `RuntimeError('0010 incompatible decision indexes')` before any DDL, including no `0010` stamp. Downgrade requires exact new shape first, then the global active-key preflight above; collision refuses atomically with no deletes/merges and no schema/stamp change; inactive duplicates do not block. Otherwise restore the 0009 global unique index and drop the owner index, verifying the old shape; DDL failure rolls back all DDL and the revision stamp. Never delete/collapse rows in `0010`; preserve IDs, source, creator, owner, receipts, outbox, FTS and lifecycle — only indexes/stamp change. `0010` data path has no active duplicate cleanup need because old global `(context, dedup_key)` uniqueness already forbade active duplicates; creating the two partition indexes is looser, never stricter.

## 2. Decision lookup, identity plumbing, and race discrimination

`storage/repositories/decision_repo.py:find_existing` (current lines 50-96) signature becomes:

```python
async def find_existing(
    self, context: str, choice: str, *, owner: str | None = None
) -> Optional[Decision]:
```

Add `DecisionORM.owner.is_(None) if owner is None else DecisionORM.owner == owner` to `.where(...)` **before** `.order_by(...)`/`.limit(1)`; preserve `decision_dedup_key`, active predicate, and confidence/created/id ordering. Default `None` means common/null partition, not wildcard. Callers audited: `ingestion_service.learn` passes derived `owner`; `_remote_decision` (line 1321) stays default common (no identity, non-goal); tests pass default where anonymous. Any newly found identity-bearing caller is STOP, not silently unpartitioned.

Identity threading (exact placement):
- `application/contracts.py`: `LearnCommand` gains `caller_identity: DirectCallerIdentity | None = None` as the **last** field after `llm_confidence_gate`; `SetBeliefCommand` gains `caller_identity: DirectCallerIdentity | None = None` as the **last** field after `replace_belief_id`. Both classes already follow `DirectCallerIdentity` (line 102).
- `api/learn.py:learn` (line 16): after the keyword-only `native_submitter=None` (index 9) append keyword-only `caller_identity: DirectCallerIdentity | None = None` (**index 10**); import `DirectCallerIdentity` from `memory_server.application.contracts`. Pass `caller_identity=caller_identity` into `LearnCommand`. First ten parameter names/defaults/kinds and `native_submitter` stay unchanged; `tests/test_application_memory.py:696-707` pins `params[:9]`/`params[9]` and remains untouched and green; tool input schemas are unchanged because identity is out-of-band (`tests/test_mcp_contract_parity.py`, `tests/test_v1_owner_identity.py::_contract`). Do not edit `tests/test_application_memory.py`.
- `application/memory_service.py:MemoryService.learn` (line 256): after the four conditional `llm_*` forwards, add **only when non-None**: `if command.caller_identity is not None: kwargs["caller_identity"] = command.caller_identity`, before `service.learn(**kwargs)`. This preserves the exact five-key MCP call shape asserted by `tests/test_provider_wiring.py::test_mcp_path_unchanged_five_args_only` when identity is omitted.
- `services/ingestion_service.py:MemoryIngestionService.learn` (line 501): append trailing `caller_identity: DirectCallerIdentity | None = None` (after `llm_confidence_gate`); derive `owner = caller_identity.canonical if caller_identity is not None else None` before writes. Pass `owner=owner` to fact `find_existing` (line 696) and race reload (line 740), decision `find_existing` (line 810), and `_extract_and_store_beliefs(..., owner=owner)` (call at line 956); stamp identified new facts/decisions/beliefs with `creator = caller_identity.canonical`, `_owner = caller_identity.canonical`, `_creator_kind = "known_identity"`. No-identity path keeps `creator=source`, `_owner`/`_creator_kind` unset (exact old SQL/result behavior). Do not change skills.

Decision IntegrityError discrimination (replace unconditional `except IntegrityError: continue` at lines 848-860): use exact probed strings by partition —

```python
except IntegrityError as exc:
    expected = ("UNIQUE constraint failed: decisions.owner, decisions.context, decisions.dedup_key"
                if owner is not None else
                "UNIQUE constraint failed: decisions.context, decisions.dedup_key")
    if (getattr(exc.orig, "sqlite_errorname", None) != "SQLITE_CONSTRAINT_UNIQUE"
            or str(exc.orig) != expected):
        raise
    keeper = await decision_repo.find_existing(context=context, choice=choice, owner=owner)
    if (keeper is None or keeper._owner != owner
            or decision_dedup_key(keeper.context, keeper.choice) != decision_dedup_key(context, choice)):
        raise
    continue
```

Facts loop (line 731 `except IntegrityError`) mirrors V2A `remember_in_session` exactly: only `SQLITE_CONSTRAINT_UNIQUE` plus exact `UNIQUE constraint failed: facts.dedup_key` (common) or `UNIQUE constraint failed: facts.owner, facts.dedup_key` (owner), else bare `raise`; reload `find_existing(..., owner=owner)`, require keeper non-None, `keeper._owner == owner`, `keeper.dedup_key == fact.dedup_key`, else bare `raise`; then existing reinforce. Decisions stay skip behavior (no receipt/outbox on loser); facts keep reinforce behavior. Bare `raise` preserves the original exception object (including injected outbox/PK/unrelated constraint failures). Remote `_remote_decision`/`_extract_and_store_beliefs_in_session` at lines 1315/1378 stay unchanged common.

## 3. Belief owner-partition dedup and `set_belief` identity chain

**Explicit seam choice (reviewer note c):** add one dedicated exact-partition active lookup; **do not** change `FTS5_SEARCH_SQL`, `BeliefRepository.search` or `_apply_filters`. `storage/repositories/belief_repo.py` adds after `search` (line ~259):

```python
async def find_active_exact(
    self, proposition: str, *, owner: str | None = None, limit: int | None = None
) -> Optional[Belief]:
```

SQL is `select(BeliefORM).where(BeliefORM.lifecycle_state == "active", BeliefORM.owner.is_(None) if owner is None else BeliefORM.owner == owner).order_by(BeliefORM.created_at.desc(), BeliefORM.id.desc())`, with `.limit(limit)` applied **after** the WHERE clauses only when `limit is not None`; then Python matches `row.proposition.strip().lower() == proposition.strip().lower()` and returns `row.to_pydantic()` (first match). This preserves the existing Unicode-space/case-insensitive exact match and preserves limit semantics: `reinforce_belief_item` passes no limit (old all-active scan), `_extract_and_store_beliefs` passes `limit=100` (old `search(..., limit=100)` cap). `search` and FTS SQL stay byte-identical; no owner argument is added to read APIs.

`reinforce_belief_item` (line 155) signature becomes `async def reinforce_belief_item(session, *, proposition, new_confidence, source, parsed_sources=None, parsed_tags=None, owner: str | None = None)`; replace its all-active `select(BeliefORM)` block with `match = await belief_repo.find_active_exact(proposition, owner=owner)`; keep confidence/version/receipt/evidence/outbox tail unchanged. Callers: `BeliefService.set_belief` and (via delegation) MCP tool pass owner; plugin call at `plugins/hermes/provider.py:1616` keeps default `owner=None` (common), non-goal.

`_extract_and_store_beliefs` (line 974) signature adds keyword-only `owner: str | None = None`; replace `belief_repo.search(proposition=..., limit=100)` + `_find_exact_match` with `match = await belief_repo.find_active_exact(eb.proposition, owner=owner, limit=100)`; on create, if `owner is not None` set `belief.creator = owner`, `belief._owner = owner`, `belief._creator_kind = "known_identity"` (else keep `creator=source`); existing reinforcement path unchanged. Soft limit check (`search(lifecycle_state="active", limit=0)`) stays global. `_find_exact_match` remains for the untouched remote helper.

`set_belief` chain: `mcp_stdio.set_belief_tool` (line 978) keeps its exact signature/decorators (`@_register_tool`, `@_stable_projection_errors`, `@_runtime_admitted`) and JSON parsing, but replaces its hand-written reinforce/create body with:

```python
command = SetBeliefCommand(
    proposition=proposition, confidence=confidence, sources=parsed_sources,
    tags=parsed_tags, source=source, replace_belief_id=replace_belief_id,
    caller_identity=_request_identity.get(),
)
service = BeliefService(provider, get_graph=_get_graph)
return json.dumps(await service.set_belief(command))
```

Import `BeliefService` and add `SetBeliefCommand` to the contracts import; remove only imports made unused by this body (notably top-level `reinforce_belief_item`; keep names used by `resolve_conflict`/other tools). `BeliefService.set_belief` (line 51): derive `owner = command.caller_identity.canonical if command.caller_identity is not None else None`; pass `owner=owner` to `reinforce_belief_item`; on create, if `owner is not None` stamp `belief.creator = owner`, `belief._owner = owner`, `belief._creator_kind = "known_identity"`; leave `replace_belief_id` by-ID supersede lifecycle unchanged. `set_belief_tool` signature remains `(proposition, confidence=0.5, sources="[]", tags="[]", source="system", replace_belief_id="")`; `learn_tool` (line 719) keeps its signature and adds `"caller_identity": _request_identity.get()` to its `learn_fn(...)` kwargs. **No belief unique index and no belief IntegrityError branch**; same-partition concurrent belief writes are an explicitly documented residual race (no DB guarantee claimed).

## 4. Head pins, test amendments, new nodes

Change `0009` -> `0010` only in head-labelled pins: `src/memory_server/profile_migration.py:359` comment and `:374` `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0010"})`; `tests/test_pr3_migration_graph.py:20` `HEAD = "0010"`, `:278` `"0010 (head)"`, and `:163` replace name-only decision check in `_assert_head` with exact new two-index assertions (both index_list `(1,"c",1)`, exact `sqlite_master` DDL with `AND owner IS NULL` / `AND owner IS NOT NULL`, ordered `index_xinfo` key columns `context,dedup_key` and `owner,context,dedup_key`); `tests/test_profile_migration.py:2142` `frozenset({"0010"})`, `:7116` `INSERT ... VALUES ('0010')`, `:7258` `verdict.snapshot_revision == "0010"`; `tests/gateway/test_relation_versions.py:1156` `frozenset({"0010"})`; `tests/gateway/test_online_rebuild.py:29,470` fixture stamps and `:890` observation `("ok", "0010", [])`. Keep all explicit historical 0008/0009/6a/7a tests and read-only V1 tests frozen. `tests/test_migration_decision_context.py`: set `_HEAD = "0010"` (line 38) and amend the duplicate-block node `test_index_blocks_active_duplicate_after_canonicalization` (lines 280-315) to run `target=_HEAD` (currently defaults to `_NEW_REV=7a`) and assert after upgrade that both new decision indexes exist with exact DDL/flags/key order (common has `AND owner IS NULL`), plus the duplicate-active `sqlite3.IntegrityError` exact message `UNIQUE constraint failed: decisions.context, decisions.dedup_key`; keep archived insert allowed. Thus the duplicate-block node exercises the new common index shape at head 0010. `tests/test_learn.py` is the only read-only amend besides pins: only `test_learn_concurrent_same_decision_creates_single_row` gated `find_existing` stub (node at :233, `original_find` at :267, stub at :269-270) changes to `async def gated_find(self, *args, **kwargs): ... result = await original_find(self, *args, **kwargs)`; no other edits. Conditional S305: edit `tests/test_graph_provider.py:824` and `tests/test_lancedb_provider.py:923` `'0008' -> '0010'` **only** if those suites are run and fail solely on revision admission; otherwise leave and record. `tests/test_v2_owner_fact_dedup.py` imports `HEAD` and follows automatically; do not edit. `tests/test_v2b_owner_decision_belief.py` is new and uses only `tmp_path` SQLite and existing `_ini/_run/_fixture/_seed/_snapshot` helpers where useful.

Required new nodes in `tests/test_v2b_owner_decision_belief.py` (synthetic only; assert DB rows, receipts, outbox, schema DDL/flags/xinfo, exact error strings and same exception object; never claim a belief race PASS):
- `test_v2b_upgrade_create_all_parity_and_decision_indexes` — fresh `Base.metadata.create_all` vs migrated `6a` fixture to head: identical two decision index DDL/flags/xinfo; `integrity_check`, FK, stamp `0010`; active same key common/A/B coexist, duplicates within each exact partition fail with the probed common/owner messages, archived/rejected exempt.
- `test_v2b_upgrade_0009_to_0010_preserves_rows_and_precreated_noop` — build 0009 DB from legacy fixture + seed (common and non-null-owner rows distinct keys, receipts/outbox); upgrade head preserves rows/receipts/outbox and stamp; second upgrade no-op; ORM-precreated fresh DB (`create_all` new shape) official upgrade to head reaches 0010 with unchanged indexes/rows (6a early-returns; 0010 no-op).
- `test_v2b_upgrade_ddl_fault_atomic_and_malformed_reject` — mirror `tests/test_v2_owner_fact_dedup.py:182-221`: inject fault after first `DROP INDEX uq_decisions_context_dedup_active` in in-process Alembic command; assert schema/rows/stamp rollback to 0009 old unique shape. Malformed copies (missing index, wrong unique/columns/predicate/table, owner index already present, partial new shape, mixed) => exact `RuntimeError("0010 incompatible decision indexes")`, no mutation/stamp.
- `test_v2b_downgrade_collision_atomic_and_safe_restore` — after 0010 insert same active `(context,dedup_key)` for common and A (coexist at 0010): downgrade fails with `RuntimeError("0010 cannot downgrade: active decision dedup_key collision across owners")` and exact schema/rows/stamp unchanged; remove one fixture row, downgrade succeeds restoring 0009 global unique index and removing owner index with rows/receipts/outbox preserved; inject fault after first downgrade DDL to prove rollback; inactive same-key collisions do not block.
- `test_v2b_decision_dedup_partitions_and_inactive_reuse` — `api_learn` decision text with identity None/A/B creates three active rows (owners NULL/A/B, identified creator=owner, kind `known_identity`, common creator=source); repeated per-partition learn skips (`decisions == []`, no new receipt/outbox, other partitions untouched); `DecisionRepository.find_existing(..., owner=...)` returns only exact partition; rejected/archived row allows fresh active row in that partition.
- `test_v2b_decision_same_owner_race_and_cross_owner_rows` — two providers on one file; gate `DecisionRepository.find_existing` (**must accept `*args, **kwargs` and forward**) with two-party barrier after SELECT before insert; same owner A => one active row, one receipt/outbox, results counts [0,1], loser no receipt/outbox; A vs B => two rows each partition; bounded timeout, no sleeps; if SQLite lock/snapshot error occurs record coverage gap, not fake PASS.
- `test_v2b_decision_nondedup_integrity_error_propagates` — monkeypatch `DecisionRepository.create` to raise a captured `IntegrityError` wrapping `sqlite3.IntegrityError("UNIQUE constraint failed: receipts.id")` (also plain driver error without `sqlite_errorname`); assert the identical exception object propagates out of `api_learn` and existing row/receipt/outbox unchanged; wrong partition message (e.g. common string for non-null owner) also propagates.
- `test_v2b_learn_identity_partitions_facts_decisions_beliefs` — monkeypatch `BeliefExtractor` to return one `ExtractedBelief`; one text yielding fact+decision, `api_learn(..., extract_beliefs=True, min_belief_confidence=0.1, caller_identity=...)` for None/A/B; assert owner/creator/kind stamping across facts, decisions and beliefs; repeat A reinforces only A fact/belief, skips A decision, leaves common/B unchanged; no-identity keeps common/null and old fields.
- `test_v2b_set_belief_partitioned_reinforce` — `BeliefService.set_belief(SetBeliefCommand(..., caller_identity=None/A/B))` same proposition with case/whitespace variants => three rows owners NULL/A/B; identified metadata; repeat each partition reinforces only its row (confidence/version/receipt history/evidence changed only there), common/B untouched; no belief unique index in `PRAGMA index_list('beliefs')`; `find_active_exact` SQL uses owner predicate before LIMIT, no FTS call.
- `test_v2b_learn_extracted_beliefs_partitioned` — fake extractor + `api_learn(... extract_beliefs=True, caller_identity=...)` None/A/B => three belief rows; repeated A case/whitespace variant reinforces only A (version/confidence/receipt/evidence), common/B untouched; inspect emitted SQL for `find_active_exact` owner predicate before LIMIT and `limit=100` from learn; soft limit stays global.
- `test_v2b_direct_tool_identity_forwarding` — using `seam02_composition` or equivalent disposable runtime: assert `learn_tool`/`set_belief_tool` signatures unchanged with no `caller_identity`/`owner` parameters; set `mcp_stdio._request_identity` to `DirectCallerIdentity("direct:desk-a")`, call both tools, assert rows owner/creator/kind `direct:desk-a`/`known_identity` and (with wrapper around `mcp_stdio.BeliefService`) captured `SetBeliefCommand.caller_identity` equals that identity; reset ContextVar afterwards; tool schemas remain byte-unchanged.

**Runner, in order (after approval only):** isolated environment (`HOME`, `TMPDIR`, `XDG_CACHE_HOME`, pytest `--basetemp` under authorized scratch; no live data root/credentials; no installs; DB paths under `tmp_path`). Run from candidate: (a) `python3 -m pytest -q tests/test_v2b_owner_decision_belief.py`; (b) `python3 -m pytest -q tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py tests/test_migration_decision_dedup.py tests/test_migration_fact_dedup.py tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py`; (c) `python3 -m pytest -q tests/test_learn.py tests/test_fact_dedup.py tests/test_v2_owner_fact_dedup.py tests/test_application_memory.py tests/test_provider_wiring.py tests/test_llm_extraction.py tests/test_belief_bridge.py tests/test_belief_tools.py tests/test_belief_integration.py tests/test_belief_provider.py tests/test_belief_repo.py tests/test_application_beliefs.py tests/gateway/test_http_beliefs.py tests/test_get_context.py tests/gateway/test_context_equivalence.py tests/test_storage_layer.py tests/test_remember.py`; (d) `python3 -m pytest -q tests/test_cmms_series_review_gates.py` only to compare against BASE (two known pre-existing f1 failures remain baseline, no new red); (e) `tests/test_v1_owner_identity.py` only in the authorized clean V1 capsule with `/inputs/base-wire-contract.json` and `/scratch/report/wire`; if absent record `EVIDENCE_GAP`/`BLOCKED`, never synthesize the oracle or claim PASS; (f) `python3 -m pytest -q tests/test_graph_provider.py tests/test_lancedb_provider.py -k s305` only if dependencies present; apply conditional stamp edits only per above and record otherwise. Also run `ruff check` on every changed Python path, `git diff --check`, `gitleaks dir --no-banner --redact .` in candidate and triage findings. Record argv/cwd/exit/HEAD/tree/log hashes, changed-path/LOC/time audit, and baseline failures separately. Then independent cross-provider review on frozen exact diff/revision; no push/merge/deploy/live migration.

**STOP** for: any needed belief unique index/normalized column/data collapse; needing `0010` to collapse existing decision rows or delete references; inability to prove SQLite DDL/stamp atomicity, exact-shape rejection, or downgrade safety; retrieval/`get_context`/`get_belief`/`all_owners`/secondary-lane change; any new public tool parameter/schema or `api/learn` first-ten-parameter change; identity needed in remote/plugin/bulk/background writers or skills; `replace_belief_id` owner gating; no-identity behavior drift; read-only suite requiring edits beyond the `test_learn.py` stub (or conditional stamps needing edits beyond lines 824/923); mandatory clean V1 capsule unavailable (`EVIDENCE_GAP`, not PASS); unexpected provider route; cap/path/time breach; or any scope ambiguity. Amend/re-review rather than widening silently.
