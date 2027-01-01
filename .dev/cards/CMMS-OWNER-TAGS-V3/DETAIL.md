# CMMS-OWNER-TAGS-V3A — S2 DETAIL (review candidate)

**Subject/authority.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `9ba7ee050d7334e65b4a8a08a9348275e06e023a`, tree `f6660816609346a5c7e3e2001460b59ecec16e6b` (V2C product commit `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`; V1 BASE `79bc779`). Frozen inputs (SHA-256): `SPEC.md` `0e3bddb1f2ee7bf6b1e1801bac0f1c739495e8e5f81951b1f78c199648b3518e`; `PLAN.md` `f63b56239ed52b0d825d5048d83dc3b7cd05ecfe28a5b11b13939dbaaab59771`; `ORCHESTRATION_PLAN.md` `03c667fc481d7d866efa71e3ad110aa71fc156cc8cdca9260981f2bf1bf2125a`. Plan independently APPROVED (opencode-go/glm-5.3). This file is **not** IMPL approval: freeze exact bytes, independently review, then implement. No product/test/contract/migration writes or execution in DETAIL stage except scratch probes under `/home/shtorm/.hermes/cache/scratch/v3-probe`.

**Route after DETAIL APPROVE:** IMPL and every FIX code/test writer = `opencode-go / deepseek-v4.1-flash` (delegation option `ds-flash`); reviewer = `opencode-go / glm-5.3`; verify observed provider/model before gated review; never substitute silently. Budget/caps: **23 editable paths, ≤1600 net product+test LOC incl. contract JSON deltas, ≤10 active-work hours**; waits/reviews excluded. Card files under `.dev/cards/CMMS-OWNER-TAGS-V3/` are non-product artifacts; preserve frozen bytes. Migration/head becomes **`0011`** only. No dependency addition, no live CMMS, no push/deploy/commit, no production migration.

## Verified base findings and reviewer folds (checked at subject)

- **Migration shape probe (scratch, SQLAlchemy 2.1.4 / SQLite JSON1):** exact `Base.metadata.create_all` DDL for the three new ORM tables below normalizes (whitespace-collapsed) to the strings in §1; indexes are `CREATE INDEX ix_tags_normalized_name ON tags (normalized_name)`, `CREATE UNIQUE INDEX uq_tag_aliases_alias ON tag_aliases (alias)`, `CREATE INDEX ix_tag_aliases_normalized_alias ON tag_aliases (normalized_alias)`, `CREATE INDEX ix_belief_tags_tag_id_belief_id ON belief_tags (tag_id, belief_id)`, plus SQLite autoindexes (`sqlite_autoindex_tags_1` PK, `sqlite_autoindex_tags_2` UNIQUE canonical_name, `sqlite_autoindex_tag_aliases_1` PK, `sqlite_autoindex_belief_tags_1` PK). Migration must create exactly these.
- **Current source pins.** `storage/repositories/belief_repo.py` FTS SQL `:42-66`, tag helper `:69-81`, `_fts_belief` `:84-94`, `search` `:193-287`, `get_by_id` `:181-184`; `src/memory_server/transports/mcp_stdio.py` tool registrations `:599-1587` (reflect last at `:1516`), `set_belief_tool` `:987-1133`, `get_belief_tool` `:1135-1198`; `src/memory_server/providers/sqlite_provider.py` `diagnostics_reflect_beliefs` `:1076-1106`, `search_beliefs` `:1487-1517`, `create_in_transaction` `:1592-1650`; `src/memory_server/services/ingestion_service.py` `reinforce_belief_item` `:154-267`, `_extract_and_store_beliefs` `:1010-1173`, `_extract_and_store_beliefs_in_session` `:1415-1490`; `src/memory_server/profile_migration.py:374`; `tests/test_pr3_migration_graph.py:20,135-145,291`; `tests/test_profile_migration.py:2142,7116,7258`; `tests/test_migration_decision_context.py:38`; `tests/gateway/test_relation_versions.py:1156`; `tests/gateway/test_online_rebuild.py:29,470,890`; `tests/test_v2b_owner_decision_belief.py:22,102-262`; `tests/test_lifecycle_p3.py:578-592`; `tests/test_pr13_atomicity.py:237-240`; `tests/test_mcp_contract_parity.py:28-48,299-311,557`; `tests/test_runtime_baseline.py:69-75,142-186,233-266,681,704-714,722-755`; `tests/test_v1_owner_identity.py::_wire` `:445-513`, `_contract` `:411-432`, `_seed` `:120-202`, `_matrix` `:662-760`.
- **Reviewer fold (1) — `_snapshot` skip-list:** `tests/test_pr3_migration_graph.py::_snapshot` (used by V2A/V2B/V3 tests) now ignores `tags`, `tag_aliases`, `belief_tags` alongside `alembic_version`/`_fts`/`sqlite_`; mixed-revision downgrade comparisons stay like-for-like.
- **Reviewer fold (2) — new tool position/pins:** historical fixture has 16 tools ending `reflect`; live/registry tuple becomes 17 with `tag` **appended after `reflect`**. Frozen fixture `tests/fixtures/runtime_contracts.json` is **not edited** (fixture SHA pin stays `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`): `EXPECTED_MCP_TOOLS`/`EXPECTED_TOOLS` gain `tag`; runtime `MCP_HAPPY_ARGS` appends `("tag", {"action": "resolve", "name": "v3-missing-tag"})` **at the end** (index 19, preserving frozen keys `happy.0..18`); `MCP_INVALID_ARGS["tag"] = {"action": 7}`; provenance historical `tool_names` remains 16 ending `reflect` and the assertion compares `EXPECTED_MCP_TOOLS[:-1]`; synthetic `tag` tool schema and synthetic `happy.19.tag`/`invalid.tag` expectations live in `test_runtime_baseline.py`.
- **Reviewer fold (3) — AND predicate/V2C literal compatibility:** resolved-term predicate uses `belief_tags` join OR legacy JSON branch guarded by `NOT EXISTS (belief_tags)`; unresolved-term predicate is the legacy-only branch whose text contains the literal substring `json_each(beliefs.tags)` and binds `:rawN` to the requested string. `tests/test_v2c_owner_retrieval.py:524-604` has no registry tags in its fixture, so every term takes the unresolved branch: `json_each(beliefs.tags)` and `"prod"` in params remain true; `tags=None/[]` emits no tag clause; owner predicate remains pre-`ORDER BY`/`LIMIT` in both FTS and LIKE.
- **Reviewer fold (4) — benchmark:** node `test_v3_benchmark_tags_vs_scope_column` is CI-excluded by env gate (`V3_RUN_BENCHMARK=1` required; skipped node is not PASS/EVIDENCE_GAP for benchmark judging), scale 20,000 beliefs + 20,000 facts / 4 partitions / 8 tags / Q1–Q4 / 3 warm-ups + 21 alternating measured runs, threshold in §10.7.
- **Reviewer fold (5) — pins:** `_assert_head` table check is subset `<=`; `_S305_CANONICAL_TABLES`/`verdict.snapshot_revision` use `"0011"`; `tests/test_sqlite_provider.py:425` derives head from `alembic.ini` (no edit); `tests/test_graph_provider.py:824` and `tests/test_lancedb_provider.py:923` keep stale `'0008'` stamps (not allowlisted; only run if explicitly selected under gate (j) and stale stamp is sole failure → STOP/amend, not silent edit).
- **Reviewer fold (6) — byte pins:** `src/memory_server/application/belief_service.py` remains untouched (pin `646b87f`; `tests/gateway/test_http_beliefs.py::test_native_belief_observable_parity`); `src/memory_server/api/reflect.py`, `application/remote_beliefs.py`, `application/diagnostics_service.py`, `transports/http/routes/beliefs.py`, `plugins/hermes/provider.py`, `storage/models/belief.py`, `alembic/versions/0001..0010.py`, `migrations/versions/*` untouched. Live gateway/plugin/remote readers keep legacy `beliefs.tags` JSON mirror.
- **Reviewer fold (7) — allowlist/caps:** exactly 23 paths in §0; ≤1600 net LOC; ≤10h; head pins enumerated in §9.

## Exact editable paths and boundaries (23; zero slack)

1. `alembic/versions/0011_canonical_tags.py` (**new**)  2. `storage/models/tag.py` (**new**)  3. `storage/models/__init__.py`  4. `storage/repositories/tag_repo.py` (**new**)  5. `storage/repositories/belief_repo.py`  6. `storage/repositories/__init__.py`  7. `src/memory_server/providers/sqlite_provider.py`  8. `src/memory_server/services/ingestion_service.py`  9. `src/memory_server/transports/mcp_stdio.py`  10. `src/memory_server/profile_migration.py`  11. `contracts/tag.schema.json` (**new**)  12. `tests/test_v3_canonical_tags.py` (**new**)  13. `tests/test_pr3_migration_graph.py`  14. `tests/test_profile_migration.py`  15. `tests/test_migration_decision_context.py`  16. `tests/gateway/test_relation_versions.py`  17. `tests/gateway/test_online_rebuild.py`  18. `tests/test_v2b_owner_decision_belief.py`  19. `tests/test_lifecycle_p3.py` (narrow tag fixture registration only)  20. `tests/test_pr13_atomicity.py` (narrow tag fixture registration only)  21. `tests/test_mcp_contract_parity.py`  22. `tests/test_runtime_baseline.py`  23. `tests/test_v1_owner_identity.py` (clean-capsule allowance only).

All other paths read-only, especially the byte-pinned/legacy paths listed above and `storage/repositories/fact_repo.py`, `storage/repositories/decision_repo.py`, `storage/models/decision.py`, `storage/models/fact.py`, `api/get_context.py`, `api/search.py`, `application/retrieval_service.py`, `tests/test_v2c_owner_retrieval.py`, `tests/test_belief_*.py` (existing), `tests/test_apply_*.py`, `tests/fixtures/runtime_contracts.json`, `contracts/common.schema.json` and all existing `contracts/*.schema.json`.

## 1. Migration `0011_canonical_tags.py`

Literal metadata: `revision = "0011"`, `down_revision = "0010"`, `branch_labels = None`, `depends_on = None`. Self-contained imports: `json`, `re`, `unicodedata`, `uuid`, `datetime/timezone`, `from alembic import op`. No `IF NOT EXISTS`; no `commit()`; follow 0010 `_begin`. Exact normalized DDL constants (paste from ORM probe; raw SQL may use these exact CREATE statements so `sqlite_master.sql` matches ORM):

```python
_TABLE_DDL = {
    "tags": "CREATE TABLE tags (\n\tid TEXT NOT NULL, \n\tcanonical_name TEXT NOT NULL, \n\tnormalized_name TEXT NOT NULL, \n\tcreated_at DATETIME NOT NULL, \n\tupdated_at DATETIME NOT NULL, \n\tPRIMARY KEY (id), \n\tUNIQUE (canonical_name)\n)",
    "tag_aliases": "CREATE TABLE tag_aliases (\n\ttag_id TEXT NOT NULL, \n\talias TEXT NOT NULL, \n\tnormalized_alias TEXT NOT NULL, \n\tcreated_at DATETIME NOT NULL, \n\tPRIMARY KEY (tag_id, alias), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",
    "belief_tags": "CREATE TABLE belief_tags (\n\tbelief_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (belief_id, tag_id), \n\tFOREIGN KEY(belief_id) REFERENCES beliefs (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",
}
_INDEX_DDL = {
    "ix_tags_normalized_name": "CREATE INDEX ix_tags_normalized_name ON tags (normalized_name)",
    "uq_tag_aliases_alias": "CREATE UNIQUE INDEX uq_tag_aliases_alias ON tag_aliases (alias)",
    "ix_tag_aliases_normalized_alias": "CREATE INDEX ix_tag_aliases_normalized_alias ON tag_aliases (normalized_alias)",
    "ix_belief_tags_tag_id_belief_id": "CREATE INDEX ix_belief_tags_tag_id_belief_id ON belief_tags (tag_id, belief_id)",
}
_TAG_TABLES = ("tags", "tag_aliases", "belief_tags")
_TABLE_INDEXES = {
    "tags": {"sqlite_autoindex_tags_1", "sqlite_autoindex_tags_2", "ix_tags_normalized_name"},
    "tag_aliases": {"sqlite_autoindex_tag_aliases_1", "uq_tag_aliases_alias", "ix_tag_aliases_normalized_alias"},
    "belief_tags": {"sqlite_autoindex_belief_tags_1", "ix_belief_tags_tag_id_belief_id"},
}
_COLUMNS = {
    "tags": (("id", "TEXT", 1, 1), ("canonical_name", "TEXT", 1, 0), ("normalized_name", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0), ("updated_at", "DATETIME", 1, 0)),
    "tag_aliases": (("tag_id", "TEXT", 1, 1), ("alias", "TEXT", 1, 2), ("normalized_alias", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0)),
    "belief_tags": (("belief_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
}
```

Shape helpers: `_norm_sql(sql)` returns `" ".join(sql.split())`; `_begin(conn)` is 0010's exact body (`if not conn.connection.driver_connection.in_transaction: conn.exec_driver_sql("BEGIN")`); `_table_sql(conn, name)` reads `SELECT sql FROM sqlite_master WHERE type='table' AND name=?`; `_table_exists(conn, name)` counts sqlite_master; `_shape_ok(conn, name)` returns true iff table exists, `_norm_sql(_table_sql(conn, name)) == _norm_sql(_TABLE_DDL[name])`, `sorted(index names from PRAGMA index_list(name)) == sorted(_TABLE_INDEXES[name])`, every named index sql exists with `_norm_sql(sql) == _norm_sql(_INDEX_DDL[name])`, and `[(r[1], r[2], int(r[3]), int(r[5])) for r in PRAGMA table_xinfo(name)] == list(_COLUMNS[name])` (verify xinfo order is columns order). `_all_shape_ok(conn)` true iff all three tables exist and each passes `_shape_ok`; `_foreign_keys_ok(conn)`: `{(r[2],r[3],r[4]) for r in PRAGMA foreign_key_list('tag_aliases')} == {('tags','tag_id','id')}` and for `belief_tags` `== {('beliefs','belief_id','id'), ('tags','tag_id','id')}`.

Pre-DDL validation (`_require_beliefs`, `_validate_belief_tags`):
```python
def _require_beliefs(conn):
    if not _table_exists(conn, "beliefs"):
        raise RuntimeError("0011 requires beliefs table")
    cols = {str(r[1]) for r in conn.exec_driver_sql("PRAGMA table_xinfo('beliefs')")}
    if "tags" not in cols:
        raise RuntimeError("0011 requires beliefs.tags column")

def _parse_legacy_tags(raw):
    if not isinstance(raw, str):
        raise RuntimeError("0011 malformed beliefs.tags")
    try:
        value = json.loads(raw)
    except (ValueError, TypeError):
        raise RuntimeError("0011 malformed beliefs.tags") from None
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise RuntimeError("0011 malformed beliefs.tags")
    return value

def _validate_belief_tags(conn):
    for _belief_id, raw in conn.exec_driver_sql("SELECT id, tags FROM beliefs ORDER BY id").fetchall():
        _parse_legacy_tags(raw)
```

Backfill:
```python
def _normalize_tag_name(name: str) -> str:
    return " ".join(unicodedata.normalize("NFC", name).split()).casefold()

def _backfill(conn):
    now = datetime.now(timezone.utc).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
    rows = conn.exec_driver_sql("SELECT id, tags FROM beliefs ORDER BY id").fetchall()
    parsed = [(str(belief_id), list(dict.fromkeys(_parse_legacy_tags(raw)))) for belief_id, raw in rows]
    names = sorted({name for _, tags_for_belief in parsed for name in tags_for_belief})
    ids = {}
    for name in names:
        existing = conn.exec_driver_sql("SELECT id, canonical_name FROM tags WHERE canonical_name = ?", (name,)).first()
        if existing is not None:
            if str(existing[1]) != name:
                raise RuntimeError("0011 incompatible tag schema")
            ids[name] = str(existing[0]); continue
        tag_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "cmms-tag:" + name))
        collision = conn.exec_driver_sql("SELECT canonical_name FROM tags WHERE id = ?", (tag_id,)).first()
        if collision is not None:
            raise RuntimeError("0011 incompatible tag schema")
        conn.exec_driver_sql(
            "INSERT INTO tags (id, canonical_name, normalized_name, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (tag_id, name, _normalize_tag_name(name), now, now),
        )
        ids[name] = tag_id
    for belief_id, tags_for_belief in parsed:
        for name in tags_for_belief:
            tag_id = ids[name]
            found = conn.exec_driver_sql(
                "SELECT 1 FROM belief_tags WHERE belief_id = ? AND tag_id = ?", (belief_id, tag_id)
            ).first()
            if found is None:
                conn.exec_driver_sql("INSERT INTO belief_tags (belief_id, tag_id) VALUES (?, ?)", (belief_id, tag_id))
```

`upgrade()` sequence (all in transaction; no commit):
1. `_begin(conn)`; `_require_beliefs(conn)`; parse every `beliefs.tags` via `_validate_belief_tags(conn)` before any DDL (malformed → `RuntimeError("0011 malformed beliefs.tags")`).
2. `present = {t for t in _TAG_TABLES if _table_exists(conn, t)}`.
3. If `present` is empty: execute `_TABLE_DDL` and `_INDEX_DDL` in order (tags, tag_aliases, belief_tags then indexes), then `_backfill(conn)`.
4. If `present != set(_TAG_TABLES)`: raise `RuntimeError("0011 incompatible tag schema")`.
5. All three present: if not `_all_shape_ok(conn)` or not `_foreign_keys_ok(conn)`: raise `RuntimeError("0011 incompatible tag schema")`. Then counts: `tag_count`, `alias_count`, `membership_count`.
   - If `tag_count == 0 and alias_count == 0 and membership_count == 0`: `_backfill(conn)` (precreated empty DB → no rows; precreated/legacy mirror with tags → deterministic backfill).
   - Else: no data mutation (idempotent second run / precreated populated state). If `tag_count == 0` but `alias_count` or `membership_count` > 0: raise `RuntimeError("0011 incompatible tag schema")`.
6. Post-check `_all_shape_ok(conn)` and `_foreign_keys_ok(conn)`; failure → `RuntimeError("0011 failed to install canonical tag schema")`.

`downgrade()`: `_begin`; if not all three tables exist or not `_all_shape_ok`/`_foreign_keys_ok` → `RuntimeError("0011 incompatible tag schema")`; execute `DROP TABLE belief_tags`, `DROP TABLE tag_aliases`, `DROP TABLE tags` in that order; verify none exist (`SELECT name FROM sqlite_master WHERE type='table' AND name IN (...)` empty) else `RuntimeError("0011 downgrade did not remove canonical tag tables")`. Do not alter `beliefs` rows/mirror; tag IDs created after 0011 lost by design; re-upgrade re-invents legacy-name deterministic IDs.

## 2. ORM models `storage/models/tag.py` and exports

`from __future__ import annotations`; `datetime`; `from sqlalchemy import DateTime, ForeignKey, Index, Text`; `from sqlalchemy.orm import Mapped, mapped_column`; `from storage.base import Base, utcnow`. Exact classes (defaults `utcnow`):
```python
class TagORM(Base):
    __tablename__ = "tags"
    __table_args__ = (Index("ix_tags_normalized_name", "normalized_name"),)
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    canonical_name: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    normalized_name: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)

class TagAliasORM(Base):
    __tablename__ = "tag_aliases"
    __table_args__ = (
        Index("uq_tag_aliases_alias", "alias", unique=True),
        Index("ix_tag_aliases_normalized_alias", "normalized_alias"),
    )
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)
    alias: Mapped[str] = mapped_column(Text, primary_key=True)
    normalized_alias: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)

class BeliefTagORM(Base):
    __tablename__ = "belief_tags"
    __table_args__ = (Index("ix_belief_tags_tag_id_belief_id", "tag_id", "belief_id"),)
    belief_id: Mapped[str] = mapped_column(Text, ForeignKey("beliefs.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)
```
`storage/models/__init__.py`: add `from storage.models.tag import BeliefTagORM, TagAliasORM, TagORM  # noqa: F401, E402`; append `"BeliefTagORM", "TagAliasORM", "TagORM"` to `__all__`.
`storage/repositories/__init__.py`: add `from storage.repositories.tag_repo import TagRepository`; append `"TagRepository"` to `__all__`.

## 3. `storage/repositories/tag_repo.py` exact API

Imports: `json`, `unicodedata`, `uuid`, `dataclass`, `datetime/timezone`, `Iterable/Sequence`, `from sqlalchemy import select`, `AsyncSession`, `storage.models.tag`, models. Constants `TAG_NAME_MAX_LENGTH = 128`; `TAG_ID_PREFIX = "cmms-tag:"`; `TAG_ID_NAMESPACE = uuid.NAMESPACE_URL`.

```python
def normalize_tag_name(name: str) -> str:
    return " ".join(unicodedata.normalize("NFC", name).split()).casefold()

@dataclass(frozen=True)
class TagRecord:
    id: str
    canonical_name: str
    aliases: tuple[str, ...] = ()
    def as_dict(self) -> dict:
        return {"id": self.id, "canonical_name": self.canonical_name, "aliases": list(self.aliases)}

@dataclass(frozen=True)
class TagResolution:
    status: str  # "match" | "ambiguous" | "none"
    tag: TagRecord | None = None
    candidates: tuple[TagRecord, ...] = ()

class TagRepository:
    def __init__(self, session: AsyncSession): self._session = session
    @staticmethod
    def normalize_name(name: str) -> str: return normalize_tag_name(name)
    async def _record(self, orm: TagORM) -> TagRecord
    async def _aliases_for(self, tag_ids: Iterable[str]) -> dict[str, tuple[str, ...]]
    async def resolve(self, name: str) -> TagResolution
    async def get(self, tag_id: str) -> TagRecord | None
    async def resolve_required(self, name: str) -> TagRecord
    async def create(self, name: str) -> tuple[TagRecord, bool]
    async def rename(self, tag_id: str, new_name: str) -> TagRecord
    async def add_alias(self, tag_id: str, alias: str) -> TagRecord
    async def set_membership(self, belief_id: str, tag_ids: Sequence[str]) -> None
    async def add_membership(self, belief_id: str, tag_id: str) -> None
    async def load_tag_names(self, belief_ids: Iterable[str]) -> dict[str, list[str]]
```

Validation/error strings (all `ValueError`):
- `_validate_lookup(name)`: `if not isinstance(name, str) or not name.strip(): raise ValueError("E_TAG_INVALID: tag name must be a non-empty string")`.
- `_validate_name(name)`: non-str / empty after strip / `len(name) > 128` → `ValueError("E_TAG_INVALID: tag name must be a non-empty string of at most 128 characters")`.
- `_validate_alias(alias)`: non-str / empty after strip / `len(alias) > 128` → `ValueError("E_TAG_INVALID: alias must be a non-empty string of at most 128 characters")`.
- `_validate_tag_id(tag_id)`: non-str / empty → `ValueError("E_TAG_INVALID: tag_id must be a non-empty string")`.
- Not found: `ValueError(f"E_TAG_NOT_FOUND: tag not found: {tag_id}")`.
- Conflict: `ValueError(f"E_TAG_ALIAS_CONFLICT: {detail}")` where detail e.g `alias collides with existing tag: {other.canonical_name}`.
- Ambiguous helper:
```python
def _ambiguous(name: str, candidates: Sequence[TagRecord]) -> ValueError:
    return ValueError(
        "E_TAG_AMBIGUOUS: " + name + ": candidates=" + json.dumps([c.as_dict() for c in candidates], sort_keys=True)
    )
```

`resolve(name)`: `_validate_lookup(name)`; tier 0 `await self._session.get(TagORM, name)` → match (aliases loaded). Tier 1 `select(TagORM).where(TagORM.canonical_name == name)` unique → match. Tier 2 `select(TagAliasORM).where(TagAliasORM.alias == name)` → fetch target tag → match. Tier 3 `normalized = normalize_tag_name(name)`: collect distinct tag ids from `TagORM.normalized_name == normalized` and `TagAliasORM.normalized_alias == normalized`, fetch `TagORM` rows, sort by `(canonical_name, id)`; if 0 → `TagResolution("none")`; if 1 → match; if >1 → `TagResolution("ambiguous", None, tuple(records))`. First non-empty tier wins; candidates/aliases always sorted aliases ascending. Tier 0 exact id lookup does not normalize; tier 1/2 exact string compare (no strip); tier 3 normalizes.

`resolve_required(name)`: resolution; ambiguous → `raise _ambiguous(name, res.candidates)`; none → `raise ValueError(f"E_TAG_NOT_FOUND: tag not found: {name}")`; match → `res.tag`.

`create(name)`: `_validate_name(name)`; `res = await self.resolve(name)`; ambiguous → `raise _ambiguous(name, res.candidates)`; match → `return res.tag, False`; none → insert `TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name=normalize_tag_name(name), created_at=now, updated_at=now)`, `await self._session.flush()`, return `await self._record(orm), True`. `canonical_name` is verbatim input.

`rename(tag_id, new_name)`: `_validate_tag_id`; `orm = await session.get(TagORM, tag_id)` else not found; `_validate_name(new_name)`; `res = await self.resolve(new_name)`; if res.status == "ambiguous" → `_ambiguous(new_name, res.candidates)`; if res.status == "match" and res.tag.id != tag_id → `E_TAG_ALIAS_CONFLICT: new name resolves to another tag: {res.tag.canonical_name}`; update `orm.canonical_name = new_name`, `orm.normalized_name = normalize_tag_name(new_name)`, `orm.updated_at = now`; flush; return record. Never touch `belief_tags`/`beliefs`.

`add_alias(tag_id, alias)`: `_validate_tag_id`; `orm = await session.get(TagORM, tag_id)` else not found; `_validate_alias(alias)`; exact existing alias row for `alias`: if same `tag_id` → return `await self._record(orm)` (idempotent); if other → conflict. `normalized = normalize_tag_name(alias)`: query `TagORM` where `normalized_name == normalized AND id != tag_id` → conflict; query `TagAliasORM` where `normalized_alias == normalized AND tag_id != tag_id` → conflict. Insert `TagAliasORM(tag_id=tag_id, alias=alias, normalized_alias=normalized, created_at=now)`; flush; return `_record(orm)` (aliases reloaded).

`set_membership(belief_id, tag_ids)`: ordered dedupe `dict.fromkeys(tag_ids)`; existing `select(BeliefTagORM.tag_id).where(BeliefTagORM.belief_id == belief_id)`; add missing `BeliefTagORM`; `await self._session.flush()`. No delete. `add_membership` same single id. `load_tag_names`: empty ids → `{}`; `select(BeliefTagORM.belief_id, TagORM.canonical_name).join(TagORM, TagORM.id == BeliefTagORM.tag_id).where(BeliefTagORM.belief_id.in_(tuple(dict.fromkeys(belief_ids)))).order_by(BeliefTagORM.belief_id, TagORM.canonical_name, TagORM.id)`; build `{belief_id: [names...]}`; only ids with rows appear.

## 4. `storage/repositories/belief_repo.py` exact changes

Add `TagRepository` import (`from storage.repositories.tag_repo import TagRepository`), keep `_FTS5_COLUMNS` and all existing fallback logic/docstrings. Add module helper:

```python
def _tag_terms_clause(terms: list[tuple[str | None, str]]) -> tuple[str, dict[str, str]]:
    clauses: list[str] = []
    params: dict[str, str] = {}
    for i, (tag_id, raw) in enumerate(terms):
        params[f"raw{i}"] = raw
        if tag_id is not None:
            params[f"tid{i}"] = tag_id
            clauses.append(
                f"(EXISTS (SELECT 1 FROM belief_tags AS bt{i} WHERE bt{i}.belief_id = beliefs.id AND bt{i}.tag_id = :tid{i}) "
                f"OR (NOT EXISTS (SELECT 1 FROM belief_tags AS bt2{i} WHERE bt2{i}.belief_id = beliefs.id) "
                f"AND EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(beliefs.tags) THEN beliefs.tags ELSE '[]' END) AS jt{i} "
                f"WHERE jt{i}.value = :raw{i})))"
            )
        else:
            clauses.append(
                f"(NOT EXISTS (SELECT 1 FROM belief_tags AS bt2{i} WHERE bt2{i}.belief_id = beliefs.id) "
                f"AND EXISTS (SELECT 1 FROM json_each(beliefs.tags) AS belief_tag{i} WHERE belief_tag{i}.value = :raw{i}))"
            )
    return " AND ".join(clauses), params
```

`_fts5_search_statement(terms)` replaces old signature: start from `FTS5_SEARCH_SQL.text`; if terms truthy compute `clause, params = _tag_terms_clause(terms)` and replace `"ORDER BY rank"` with `"AND " + clause + "\n    ORDER BY rank"`; return `text(statement), params`; if empty return `(text(statement), {})`. `_fts_belief` unchanged except caller applies display.

`search(self, proposition=None, tags=None, lifecycle_state="active", min_confidence=None, source=None, creator=None, source_id=None, limit=10, *, owner_scope=None)` body:
1. Compute `terms: list[tuple[str|None,str]] = []`; if `tags`: for each raw in `dict.fromkeys(tags)`: `if not isinstance(raw, str) or not raw.strip(): raise ValueError("E_TAG_INVALID: tag name must be a non-empty string")`; `res = await TagRepository(self._session).resolve(raw)`; if `res.status == "ambiguous": raise ValueError("E_TAG_AMBIGUOUS: " + raw + ": candidates=" + json.dumps([c.as_dict() for c in res.candidates], sort_keys=True))`; else append `(res.tag.id if match else None, raw)`. No term resolution when `tags` is None/empty; do not emit tag SQL then.
2. FTS branch: `sql, tag_params = _fts5_search_statement(terms)`; execute with same params dict plus `**tag_params`; after `_fts_belief` list returned rows, call `await self._with_display_tags(beliefs)` before returning; only if rows non-empty (existing fallback behavior preserved). Keep both existing `except` blocks unchanged; `ValidationError` mapping still impossible after `_fts_belief` decodes JSON.
3. LIKE branch: `stmt = select(BeliefORM)`; proposition like pattern as before; if `terms`: `clause, tag_params = _tag_terms_clause(terms)`; `stmt = stmt.where(text(clause)); params.update(tag_params)`; then lifecycle/min_confidence/source/creator/source_id/owner predicates exactly as current lines `:265-282` (owner predicate exact V2C form); `order_by(created_at.desc())`; `if limit > 0: limit(limit)`; execute; map `row.to_pydantic()`; return `await self._with_display_tags(beliefs)`.
4. `_with_display_tags(self, beliefs)`: if empty return; `names = await TagRepository(self._session).load_tag_names([b.id for b in beliefs])`; for b: if names.get(b.id): `b.tags = list(names[b.id])`; return beliefs.
5. `get_by_id`: `result = await session.get(BeliefORM, belief_id)`; if None None; `belief = result.to_pydantic()`; `return (await self._with_display_tags([belief]))[0]`.
6. Leave create/find_active_exact/update/reinforce/lifecycle untouched.

V2C compatibility literals: unresolved branch text contains `json_each(beliefs.tags)` and `:raw0` bound to requested `"prod"`; no clause for None/[]; owner predicate remains before ORDER BY; FTS/LIKE parity. Existing `_apply_filters` does not exist; no Python tag post-filter.

## 5. `src/memory_server/providers/sqlite_provider.py`

- `create_in_transaction` signature appends `belief_tag_ids: Optional[list[str]] = None` after `transaction_callback`; inside `if belief is not None:` after `await belief_repo.create(belief)` insert `if belief_tag_ids: await TagRepository(session).set_membership(belief.id, belief_tag_ids)` (before evidence/receipt/outbox, same session). Import `TagRepository` in `storage.repositories` import block.
- `diagnostics_reflect_beliefs` replace SQL and row mapping:
```python
topic_id = None
if topic:
    from storage.repositories.tag_repo import TagRepository
    resolution = await TagRepository(session).resolve(topic)
    if resolution.status == "ambiguous":
        raise ValueError("E_TAG_AMBIGUOUS: " + topic + ": candidates=" + json.dumps([c.as_dict() for c in resolution.candidates], sort_keys=True))
    topic_id = resolution.tag.id if resolution.status == "match" else None
result = await session.execute(
    text(
        """SELECT id,proposition,confidence,source,creator,source_ids,tags,created_at,updated_at,
        last_reinforced_at,version,verification_status,lifecycle_state FROM beliefs
        WHERE confidence>=:confidence AND (:topic IS NULL OR (
          EXISTS (SELECT 1 FROM belief_tags bt WHERE bt.belief_id = beliefs.id AND bt.tag_id = :topic_id)
          OR (NOT EXISTS (SELECT 1 FROM belief_tags bt2 WHERE bt2.belief_id = beliefs.id)
              AND EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(tags) THEN tags ELSE '[]' END) j
                          WHERE j.type='text' AND j.value=:topic))))
        ORDER BY id LIMIT :limit"""
    ),
    {"confidence": float(min_confidence), "topic": topic or None, "topic_id": topic_id, "limit": limit + 1},
)
rows = result.mappings().all()
selected = rows[:limit]
names = await TagRepository(session).load_tag_names([row["id"] for row in selected]) if selected else {}
beliefs = []
for row in selected:
    values = dict(row); values["source_ids"] = json.loads(values["source_ids"] or "[]")
    values["tags"] = names.get(values["id"]) or json.loads(values["tags"] or "[]")
    beliefs.append(Belief.model_validate(values))
```
(`TagRepository` imported top-level or locally; no change to `search_beliefs` signature/forwarding, `_record`, resolver, or other diagnostics methods.)

## 6. `src/memory_server/services/ingestion_service.py`

- `reinforce_belief_item` signature adds keyword-only `tag_ids: list[str] | None = None, tag_names: list[str] | None = None`. Replace raw tag mirror block:
```python
    if tag_ids is not None or tag_names is not None:
        canonical_names = list(dict.fromkeys(tag_names or []))
        merged_tags = list(belief_orm.tags or [])
        for tag in canonical_names:
            if tag not in merged_tags:
                merged_tags.append(tag)
        belief_orm.tags = merged_tags
        if tag_ids:
            await TagRepository(session).set_membership(match.id, tag_ids)
    elif parsed_tags:
        merged_tags = list(belief_orm.tags or [])
        for tag in parsed_tags:
            if tag not in merged_tags:
                merged_tags.append(tag)
        belief_orm.tags = merged_tags
```
Receipt `history_entry["parsed_tags"] = parsed_tags` remains requested strings (when truthy). Outbox payload remains `"tags": fresh_belief.tags`; `fresh_belief` comes from `belief_repo.get_by_id` which returns canonical names from join when join rows exist. No change for plugin/BeliefService callers (defaults None).
- In both learn create paths, import `TagRepository` at module top; add helper:
```python
async def _resolve_learn_tags(tag_repo: TagRepository, raw_tags: list[str] | None) -> tuple[list[str], list[str]]:
    tag_ids: list[str] = []; names: list[str] = []
    for raw in raw_tags or []:
        if not isinstance(raw, str) or not raw.strip():
            logger.warning("Dropped unresolved extracted belief tag %r (status=invalid)", raw); continue
        res = await tag_repo.resolve(raw)
        if res.status != "match":
            logger.warning("Dropped unresolved extracted belief tag %r (status=%s)", raw, res.status); continue
        if res.tag.id not in tag_ids: tag_ids.append(res.tag.id)
        if res.tag.canonical_name not in names: names.append(res.tag.canonical_name)
    return tag_ids, names
```
`_extract_and_store_beliefs` create branch: `tag_repo = TagRepository(session)` before loop; before constructing belief call `tag_ids, canonical_names = await _resolve_learn_tags(tag_repo, eb.tags)`; `Belief(..., tags=canonical_names, ...)`; after `await belief_repo.create(belief)` call `if tag_ids: await tag_repo.set_membership(belief.id, tag_ids)`; outbox payload `"tags": canonical_names`. Reinforcement branch untouched (no new links, no rejection).
`_extract_and_store_beliefs_in_session` create branch: `tag_repo = TagRepository(session)` after `belief_repo`; same resolve before `Belief(... tags=canonical_names)`; after `belief_repo.create(belief)` call membership; `_outbox` payload `"tags": canonical_names`. Reinforcement branch untouched. `remote_learn_in_session` unchanged.

## 7. `src/memory_server/transports/mcp_stdio.py`

- `set_belief_tool` edits (keep decorators/signature/docstring):
```python
        try:
            parsed_tags = json.loads(tags) if tags else []
        except json.JSONDecodeError as exc:
            raise ValueError("E_TAG_INVALID: tags must be a JSON array of strings") from exc
        if not isinstance(parsed_tags, list) or any(not isinstance(tag, str) for tag in parsed_tags):
            raise ValueError("E_TAG_INVALID: tags must be a JSON array of strings")
```
Inside `async with await provider._get_session() as session:` before `reinforce_belief_item`:
```python
            from storage.repositories.tag_repo import TagRepository
            tag_repo = TagRepository(session)
            tag_ids: list[str] = []; canonical_names: list[str] = []
            for raw in dict.fromkeys(parsed_tags):
                resolution = await tag_repo.resolve(raw)
                if resolution.status == "ambiguous":
                    raise ValueError(
                        "E_TAG_AMBIGUOUS: " + raw + ": candidates=" +
                        json.dumps([c.as_dict() for c in resolution.candidates], sort_keys=True)
                    )
                if resolution.status == "none":
                    raise ValueError(f"E_TAG_NOT_FOUND: tag not found: {raw}")
                if resolution.tag.id not in tag_ids: tag_ids.append(resolution.tag.id)
                if resolution.tag.canonical_name not in canonical_names: canonical_names.append(resolution.tag.canonical_name)
```
Pass `tag_ids=tag_ids, tag_names=canonical_names` to `reinforce_belief_item` (in addition to existing `parsed_tags`). Create branch: `Belief(..., tags=list(canonical_names), ...)`; outbox payload `"tags": list(canonical_names)`; `provider.create_in_transaction(..., belief_tag_ids=tag_ids)`. No writes occur before all resolutions succeed; errors leave session uncommitted/rolled back by context close. Empty `parsed_tags` passes empty lists (no membership/tag changes).
- Append new tool **after `reflect_tool` and before `run()`**:
```python
@_register_tool(name="tag")
@_runtime_admitted
async def tag_tool(
    action: Literal["resolve", "create", "rename", "add_alias"],
    name: str = "",
    tag_id: str = "",
    alias: str = "",
) -> str:
    """Manage canonical belief tags: resolve, create, rename, or add an alias."""
    from storage.repositories.tag_repo import TagRepository
    collector = get_collector()
    with collector.tool_call("tag") as _ctx:
        provider = await _get_provider()
        async with await provider._get_session() as session:
            repo = TagRepository(session)
            def payload(status, tag=None, candidates=()):
                return {
                    "status": status,
                    "tag": tag.as_dict() if tag is not None else None,
                    "candidates": [c.as_dict() for c in candidates],
                }
            if action == "resolve":
                res = await repo.resolve(name)
                body = payload(res.status, res.tag, res.candidates)
            elif action == "create":
                tag, created = await repo.create(name)
                await session.commit()
                body = payload("created" if created else "existing", tag)
            elif action == "rename":
                tag = await repo.rename(tag_id, name)
                await session.commit()
                body = payload("renamed", tag)
            else:
                tag = await repo.add_alias(tag_id, alias)
                await session.commit()
                body = payload("aliased", tag)
            return json.dumps(body)
```
Add `Literal` to `typing` import. `_runtime_admitted` wrapper gives V1 tags; commit only on writes; read resolve no commit. Output always has keys `status`, `tag`, `candidates`.

## 8. `contracts/tag.schema.json` (exact committed file)

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://memory-server.nousresearch.com/contracts/tag.schema.json",
  "title": "tag — MCP Tool Schema",
  "description": "Manage canonical belief tags: resolve, create, rename, or add an alias.",
  "version": "1.0.0",
  "api_version": "1.0.0",
  "schema_version": "1.0.0",

  "tool": {
    "name": "tag",
    "description": "Manage canonical belief tags: resolve, create, rename, or add an alias."
  },

  "input": {
    "type": "object",
    "properties": {
      "action": {
        "type": "string",
        "enum": ["resolve", "create", "rename", "add_alias"],
        "description": "Operation to perform"
      },
      "name": {
        "type": "string",
        "description": "Tag name for resolve, create, or rename",
        "default": ""
      },
      "tag_id": {
        "type": "string",
        "description": "Existing tag ID for rename or add_alias",
        "default": ""
      },
      "alias": {
        "type": "string",
        "description": "Alias to add for add_alias",
        "default": ""
      }
    },
    "required": ["action"],
    "additionalProperties": false
  },

  "output": {
    "type": "object",
    "properties": {
      "status": {
        "type": "string",
        "enum": ["match", "ambiguous", "none", "created", "existing", "renamed", "aliased"]
      },
      "tag": {
        "oneOf": [
          { "$ref": "#/definitions/tag" },
          { "type": "null" }
        ]
      },
      "candidates": {
        "type": "array",
        "items": { "$ref": "#/definitions/tag" }
      }
    },
    "required": ["status", "tag", "candidates"],
    "additionalProperties": false
  },

  "definitions": {
    "tag": {
      "type": "object",
      "properties": {
        "id": { "type": "string" },
        "canonical_name": { "type": "string" },
        "aliases": { "type": "array", "items": { "type": "string" } }
      },
      "required": ["id", "canonical_name", "aliases"],
      "additionalProperties": false
    }
  },

  "errors": {
    "$ref": "common.schema.json#/definitions/error_envelope"
  }
}
```
No identity/owner/all_owners properties; existing 16 contracts untouched.

## 9. Pin edits and narrow fixtures

- `src/memory_server/profile_migration.py:359` update comment head text to `0011`; `:374` `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0011"})`.
- `tests/test_pr3_migration_graph.py:20` `HEAD = "0011"`; `:291` `assert "0011 (head)" in run.stdout`; `_snapshot` line `if name == "alembic_version" or "_fts" in name or name.startswith("sqlite_") or name in {"tags", "tag_aliases", "belief_tags"}: continue`. Leave `_assert_head` table subset unchanged.
- `tests/test_profile_migration.py:2142` `frozenset({"0011"})`; `:7116` `INSERT INTO alembic_version VALUES ('0011');`; `:7258` `verdict.snapshot_revision == "0011"`.
- `tests/test_migration_decision_context.py:38` `_HEAD = "0011"`.
- `tests/gateway/test_relation_versions.py:1156` `frozenset({"0011"})`.
- `tests/gateway/test_online_rebuild.py:29,470` `INSERT INTO alembic_version VALUES ('0011')`; `:890` `("ok", "0011", [])`.
- `tests/test_v2b_owner_decision_belief.py`: move 0010-only nodes to explicit `"0010"` targets (leave `test_v2b_upgrade_create_all_parity_and_decision_indexes` on `"head"`): in `test_v2b_upgrade_0009_to_0010_preserves_rows_and_precreated_noop` replace `_run(ini)` (both) and precreated `_run(...)` with `_run(ini, "upgrade", "0010")` / `_run(_ini(tmp_path, precreated), "upgrade", "0010")` and assert `_version(...) == ["0010"]`; in `test_v2b_upgrade_ddl_fault_atomic_and_malformed_reject` `command.upgrade(..., "head")` → `"0010"` and variant `_run(bad_ini)` → `_run(bad_ini, "upgrade", "0010")`; in `test_v2b_downgrade_collision_atomic_and_safe_restore` all `_db_to_version(..., "head")` → `"0010"` and `_version(...) == [HEAD]` → `["0010"]` (three occurrences: collide, inactive, fault). `_snapshot` imported from updated test_pr3 skips tag tables.
- `tests/test_mcp_contract_parity.py`: append `"tag"` after `"reflect"` in `EXPECTED_TOOLS`; no HAPPY_CASES/INVALID_CASES additions needed (oracle C00 remains 16 entries; helpers synthesize).
- `tests/test_runtime_baseline.py`: `EXPECTED_MCP_TOOLS` append `"tag"` after `"reflect"`; `canonical_mcp_tools` add `"tag"` to `dedented`; add module constant `TAG_TOOL_SCHEMA = {"name": "tag", "description": "Manage canonical belief tags: resolve, create, rename, or add an alias.", "input_schema": {"properties": {"action": {"enum": ["resolve", "create", "rename", "add_alias"], "title": "Action", "type": "string"}, "alias": {"default": "", "title": "Alias", "type": "string"}, "name": {"default": "", "title": "Name", "type": "string"}, "tag_id": {"default": "", "title": "Tag Id", "type": "string"}}, "required": ["action"], "title": "tag_toolArguments", "type": "object"}}`; `expected_current_mcp_tools`: after canonicalizing assert historical names `== list(EXPECTED_MCP_TOOLS[:-1])`, then `tools.append(deepcopy(TAG_TOOL_SCHEMA))`, then assert full names `== list(EXPECTED_MCP_TOOLS)`, then apply existing additions loop. `expected_current_contract_inventory`: add `assert "tag.schema.json" not in contracts["files"] and "tag" not in tools`; append `"tag.schema.json"` to files; `tools["tag"] = ["action", "alias", "name", "tag_id"]`; leave `tools_without_contract` unchanged. `MCP_HAPPY_ARGS`: append `("tag", {"action": "resolve", "name": "v3-missing-tag"})` at end (index 19; do not insert before frozen keys). `MCP_INVALID_ARGS["tag"] = {"action": 7}`. Synthetic expected helpers: `TAG_HAPPY_KEY = "happy.19.tag"`, `TAG_HAPPY_OBSERVED = _normalize('{"status": "none", "tag": null, "candidates": []}')`. In `test_baseline_provenance`: assert `provenance["tool_names"] == list(EXPECTED_MCP_TOOLS[:-1])` and `provenance["tool_names"][-1] == "reflect"`; native names unchanged. In `test_mcp_stdio_tool_inventory_and_schemas_match_snapshot`: historical union assertion uses `set(EXPECTED_MCP_TOOLS[:-1])`; expected union still `set(EXPECTED_MCP_TOOLS)`. In happy snapshot test: for `tool == "tag"`, key `TAG_HAPPY_KEY` exists in live, assert `observed == TAG_HAPPY_OBSERVED`, `isError is False`, transcript hash; do not index fixture. In invalid snapshot test: for `tool == "tag"`, assert `isError is True` and `raw.startswith("Error executing tool tag: ")`; do not index fixture. In `test_baseline_snapshots_were_produced_by_real_transports`: build expected dict from fixture entries only; assert `live.keys() == set(entries) | {TAG_HAPPY_KEY, "invalid.tag"}`; assert live happy tag observed == `TAG_HAPPY_OBSERVED`; assert live invalid.tag isError True/raw prefix; keep existing fixture digest loop unchanged, then assert synthetic entries separately.
- `tests/test_v1_owner_identity.py` clean-capsule allowances: define `_CONTRACT_STRIPPED = frozenset({"tag"})`; in `_contract` after identity/all_owners checks: `if tool.name in _CONTRACT_STRIPPED: continue`; final ordered check compares `tuple(name for name in EXPECTED_TOOLS if name not in _CONTRACT_STRIPPED)`; in `_seed` matrix dict append `"tag": {"action": "resolve", "name": "v1-missing-tag"}` after `"reflect"`; in `_wire` validation: if `name in _CONTRACT_STRIPPED`, take schema from live `listing.tools` (`[tool.inputSchema for tool in listing.tools if tool.name == name][0]`) instead of oracle contract row; otherwise existing behavior. `_matrix`/`_observe_cli`/`_require(tuple(matrix) == EXPECTED_TOOLS)` remain full 17.
- Narrow fixtures: `tests/test_lifecycle_p3.py` before line 578 direct call register tags via provider session:
```python
from storage.repositories.tag_repo import TagRepository
async with await provider._get_session() as session:
    repo = TagRepository(session)
    await repo.create("docker"); await repo.create("infra"); await session.commit()
```
(only registration; assertions unchanged). `tests/test_pr13_atomicity.py` before line 237 server call register `server-tag` via provider session same pattern (`await repo.create("server-tag"); await session.commit()`); no assertions loosened. C08 `tests/test_application_beliefs.py` unchanged; absence = `EVIDENCE_GAP`; enabled oracle mismatch = STOP.

## 10. New `tests/test_v3_canonical_tags.py` nodes

Use disposable `tmp_path` SQLite only; helpers `_provider(tmp_path)` (SQLiteProvider initialize), `_repo(provider)` session, `_raw_snapshot(db)` selecting sqlite_master + rows ordered, `_seed_belief_row(db, id, tags_json, ...)` raw sqlite insert with full required columns, `_seed_fact_row`, `_stamp`. All async tests `@pytest.mark.asyncio` (or auto mode).

1. `test_v3_migration_0011_registry_backfill_idempotency_and_downgrade`: create DB at `"0010"` via `_run`; seed beliefs legacy tags exactly `["uart","UART","cx-7","cx7","canbus","canbox"," docker ","docker"]`, `[]`, `["Prod","prod"," uart "]` (plus `owner NULL`, `creator_kind legacy_label`); capture `beliefs` rows/schema. Upgrade to `"0011"`; assert version `["0011"]`; assert `tags` count 11 distinct exact names (no normalization rewrite/merge), each id == `str(uuid.uuid5(uuid.NAMESPACE_URL, "cmms-tag:" + name))`, canonical_name exact, normalized_name == `normalize_tag_name(name)`; `tag_aliases` empty; `belief_tags` exact dedup memberships; untagged belief no rows; `beliefs` rows byte-identical (`SELECT *` ordered); old lookup `provider.search_beliefs(tags=["Prod"])` returns only belief holding exact `"Prod"`, `[" uart "]` exact returns corresponding belief; second `_run(ini,"upgrade","0011")` leaves all tag tables byte-identical. Precreated no-op: `Base.metadata.create_all` fresh DB; `_run(ini,"upgrade","0011")` succeeds, version `0011`, tag tables exact empty shape. Precreated-with-data backfill: create_all, insert belief with legacy tags `["seed"]`, run upgrade to 0011 → one deterministic tag + membership, mirror unchanged. Malformed: from 0010 with `beliefs.tags` = `'not-json'`, `'{"a":1}'`, `'["ok",5]'`, `'null'` each `_run` fails stderr contains `"0011 malformed beliefs.tags"`, version remains 0010, no tag tables; partial/wrong-shape (create only `tags` or all three with altered DDL/index) fails `"0011 incompatible tag schema"` no mutation. Fault rollback: in-process `command.upgrade(Config(str(ini)), "0011")` with SQLAlchemy `Engine` `after_cursor_execute` raising on `CREATE TABLE belief_tags` → exception, version `0010`, schema/rows unchanged. Downgrade: from 0011 data `_run(ini,"downgrade","0010")` → version 0010, tag tables/indexes absent, beliefs rows unchanged, integrity/FK ok; re-upgrade restores identical deterministic IDs/memberships; downgrade fault (raise on `DROP TABLE tag_aliases`) rolls back, version 0011, all tables restored. ORM/migration DDL parity: compare `sqlite_master` rows/PRAGMAs for three tag tables between migrated 0011 DB and `Base.metadata.create_all` DB (normalized SQL equal).
2. `test_v3_tag_registry_resolve_alias_rename_and_ambiguity`: fresh provider; `create("cx-7")` new True, `resolve("cx-7")`/`"CX-7"`/`" cx-7 "` match; punctuation: `create("a.b")` vs `create("ab")` distinct, `resolve("a.b")` only a.b; `create("  spaced  ")` canonical verbatim, `resolve("spaced")` normalized match; empty/129-char/non-str → `E_TAG_INVALID`; idempotent create same/`"DOCKER"` after `"docker"` returns existing False; explicit `create("cx7")` distinct from `cx-7`; fresh `create("cx-7")` then `add_alias(id,"cx7")` → resolve `"cx7"`/`"CX7"` match cx-7; canbus/canbox distinct, alias `canbox` onto canbus raises `E_TAG_ALIAS_CONFLICT`; alias same tag idempotent; alias normalized collision other alias/canonical conflict; add_alias missing tag `E_TAG_NOT_FOUND`; alias invalid `E_TAG_INVALID`. Insert two ORM `TagORM` rows `uart`/`UART` same normalized `uart` via session.add + commit; `resolve("Uart")` returns ambiguous with candidates both ids/canonical names/aliases []; `create("Uart")` raises `E_TAG_AMBIGUOUS` no new row; `resolve("uart")` exact canonical matches single (tier 1); `resolve(tag_id)` matches id. Rename: attach belief id + membership to tag; capture belief_tags/beliefs; `rename(id,"cx-7-new")` updates canonical/normalized, belief_tags/beliefs rows unchanged, old id stable, resolve old name none, `resolve("CX-7-NEW")` normalized match; rename to other tag name conflict `E_TAG_ALIAS_CONFLICT`; rename ambiguous `E_TAG_AMBIGUOUS`; missing `E_TAG_NOT_FOUND`; invalid `E_TAG_INVALID`. `load_tag_names` returns sorted canonical names.
3. `test_v3_set_belief_and_learn_resolve_canonical_ids_only`: use `seam02_composition` real lifespan + `mcp_stdio`; register `cx-7` (alias `cx7`), `docker`, `infra`, `canbus`, `canbox`; direct `set_belief_tool` via `_request_identity` optional:
   - canonical/alias create: tags `["cx-7"]` and `["cx7"]` → response `belief.tags` canonical `["cx-7"]`, `beliefs.tags` mirror canonical, `belief_tags` join tag id, outbox `index_belief` payload `tags == ["cx-7"]`, no new tag row for alias; unknown `"nope"` raises `ValueError` containing `E_TAG_NOT_FOUND`, DB snapshot (beliefs/evidence/receipts/outbox/tags/tag_aliases/belief_tags) unchanged; ambiguous: insert ORM tags `uart`/`UART` same normalized, `set_belief_tool(tags='["Uart"]')` raises `E_TAG_AMBIGUOUS` containing both candidate ids/canonical names, snapshot unchanged; invalid tags JSON (`'{"x":1}'`, `'["ok",5]'`, `'"str"'`) raises `E_TAG_INVALID`, snapshot unchanged. Reinforcement: create via set_belief with `["docker"]`, call again same proposition with `["infra","docker"]` → reinforced True, join links docker+infra, mirror canonical both, receipt history last `parsed_tags` == requested `["infra","docker"]`, outbox payload canonical; legacy raw belief (`provider.create_belief(tags=["legacy-raw"])`) reinforced with `["docker"]` → mirror contains `legacy-raw` and `docker`, join only docker, `get_belief_tool`/get_belief display tags == `["docker"]` (join wins), raw mirror preserved. Raw `BeliefRepository.create`/provider.create_belief with `["raw-only"]` still writes no join rows and search by `"raw-only"` matches legacy branch.
   - learn: monkeypatch `BeliefExtractor.extract` async returning `ExtractedBelief(proposition=..., confidence=0.8, tags=["cx7","unknown-tag"])`; `MemoryIngestionService(provider._session_factory).learn(text=..., source="test", extract_beliefs=True, min_belief_confidence=0.6)` → create belief tags canonical `["cx-7"]`, one membership link, no tag `"unknown-tag"`, caplog warning contains `"Dropped unresolved extracted belief tag"`; ambiguous extracted tag dropped similarly no failure. `_extract_and_store_beliefs_in_session` invoked inside `async with session.begin()` with same extracted list → same canonical link/outbox payload; no auto-create. Reinforcement learn path: existing belief tagged docker, extracted same proposition tags `["infra"]` → reinforced, no new membership (only docker), mirror unchanged. Gateway/native plugin untouched (covered by existing gateway suites).
4. `test_v3_multi_tag_and_pre_limit_fts_and_like_with_owner_scope`: register tags `prod`, `ops`, alias `production -> prod`; seed (owner/kind explicit) own-a: b1 tags `[prod]`, b2 `[prod, ops]`, b3 `[ops]`, b4 `[prod]` archived, b5 stale-mirror `[ops]` join + mirror text `"prod"`, b6 untagged, raw legacy own-a b7 tags mirror `["prod"]` no join, b8 tags mirror `["legacy-raw"]` no join; own-b high-rank distractors 5 rows `[prod]` and `[prod, ops]` with repeated proposition token `v3needle`; common legacy raw b9 `[prod]` no join. Join rows inserted via `TagRepository.set_membership`. Assertions: tags `["prod"]` owner desk-a returns b1,b2,b7,b9 (exclude b3,b5,b6,b8,own-b); `["prod","ops"]` AND returns only b2 (b1/b3 excluded even though single tag); `["production"]` alias resolves prod returns same as prod; `["legacy-raw"]` unresolved legacy branch matches b8 only and SQL contains `json_each(beliefs.tags)` with param `"legacy-raw"`; tags None/[] returns untagged b6 too and SQL has no tag clause; `tags=["Uart"]` after inserting ambiguous ORM pair raises `E_TAG_AMBIGUOUS` with candidates no silent pick. Pre-limit: `search_beliefs(proposition="v3needle", tags=["prod","ops"], owner_scope="direct:desk-a", limit=1)` returns b2 (not high-rank own-b/wrong tag) in FTS; capture SQL via event listener assert statement contains `beliefs.owner = ?`, `beliefs.owner IS NULL`, `beliefs.creator_kind`, `belief_tags`, `json_valid(beliefs.tags)`, both term predicates before `"ORDER BY rank"` and `"LIMIT ?"` after; drop `beliefs_fts` and repeat → same id and LIKE SQL contains same predicates before `"ORDER BY beliefs.created_at DESC"`; FTS vs forced LIKE ID sets identical for each query. Also assert unresolved single tag SQL has `json_each(beliefs.tags)` before ORDER BY and raw param equals requested; canonical rename scenario: rename prod→prod-renamed, canonical b1/b2 display prod-renamed and search `prod` no longer matches join rows (stale mirror guarded), legacy raw b7/b9 still match `prod` (unresolved legacy branch requires no join rows). Assert owner scope + tags combination and untagged visibility without tag filter.
5. `test_v3_tag_tool_contract_and_public_surface`: load `contracts/tag.schema.json` assert tool.name `tag`, input props exactly `{"action","alias","name","tag_id"}`, required `["action"]`, action enum exact, additionalProperties False, no `client_id`/`clientId`/`cmmsClientId`/`caller_identity`/`owner`/`all_owners`; output required `["status","tag","candidates"]`, status enum 7 values; validate sample response dicts with `jsonschema.Draft202012Validator` on `{"$schema":..., "definitions": data["definitions"], **data["output"]}`. `await mcp_stdio.mcp.list_tools()` names end `["resolve_conflict","reflect","tag"]` (17), tag properties match contract sorted, action schema `{"enum":["resolve","create","rename","add_alias"],"title":"Action","type":"string"}`, defaults `""`, no forbidden names on tag, `all_owners` absent. Contract files set equals sorted existing 15 files plus `tag.schema.json` (literal list includes audit/common/get_belief/get_context/graph_search/invalidate/learn/ping/reflect/remember/resolve_conflict/route/search/semantic_search/set_belief/tag). Tool actions: monkeypatch `mcp_stdio._runtime_or_raise` to fake composition with runtime `admit`/`release_admitted`, `mcp_stdio._get_provider` to async provider; call `tag_tool` directly for resolve none/match/ambiguous, create new/existing, rename, add_alias; parse JSON assert status/tag/candidates shape and schema validity; errors raise ValueError codes.
6. `test_v3_legacy_read_compat_display_and_reflect`: fresh provider; register `docker`; canonical belief via membership (mirror `["docker"]`, join docker) + raw legacy belief tags `["docker","legacy"]` no join + untagged. Assert `get_by_id` canonical displays `["docker"]` (sorted join names), raw displays `["docker","legacy"]`; rename `docker`→`docker-renamed`: canonical `get_by_id` and `search_beliefs` return `["docker-renamed"]`, `belief_tags` IDs unchanged, `beliefs.tags` mirror unchanged `["docker"]`; search `docker` matches raw legacy only, search `docker-renamed` matches canonical; `ReflectEngine(provider).overview()` `by_topics` contains `"docker-renamed"` count 1 and `"legacy"` count 1 and `"untagged"`; `ReflectEngine(provider).topics()` returns canonical/legacy topics; topic filter `overview(topic="dk")` after alias `dk`→docker-renamed includes canonical belief (search resolves alias). Migrated legacy: build 0010 DB via `_run`, seed beliefs tags `["uart","UART"]`, upgrade 0011, open provider; `get_by_id` displays sorted canonical names `["UART","uart"]` (order canonical_name,id), search `tags=["uart"]` matches exact canonical, diagnostics `provider.diagnostics_reflect_beliefs(session, topic="uart", min_confidence=0.0, limit=10, work=DiagnosticsReadWork())` after setting `session.info["s10_diagnostics_work"] = work` returns canonical belief with tags sorted canonical names; topic legacy raw matches only rows without join rows; topic unknown legacy matches raw; topic alias resolves. Verify `beliefs.tags` mirror on migrated row unchanged bytes.
7. `test_v3_benchmark_tags_vs_scope_column`: `@pytest.mark.skipif(not os.environ.get("V3_RUN_BENCHMARK"), reason="V3A benchmark is CI-excluded; run explicitly with V3_RUN_BENCHMARK=1")`. Build two disposable SQLite DBs under `tmp_path`: candidate via `Base.metadata.create_all` + schema; baseline identical plus `ALTER TABLE beliefs ADD COLUMN scope TEXT; ALTER TABLE facts ADD COLUMN scope TEXT; CREATE INDEX ix_beliefs_scope_created ON beliefs (scope, created_at); CREATE INDEX ix_facts_scope_created ON facts (scope, created_at);`. Seed 20,000 beliefs + 20,000 facts: partitions `p0` common `(owner NULL, creator_kind legacy_label, scope 'common')`, `p1` `direct:desk-a`, `p2` `direct:desk-b`, `p3` `direct:desk-c` (`known_identity`, scope owner), 5,000 each; ids `f-p{p}-{j:05d}`/`b-p{p}-{j:05d}`; deterministic created_at increasing with j, lifecycle `active`, confidence 0.8; facts dedup_key unique `bench-{p}-{j}`. Register 8 tags `tag-0..tag-7` with deterministic `uuid5(NAMESPACE_URL, "cmms-tag:tag-i")`, normalized same. Belief j in each partition memberships `unique(["tag-{j%8}", "tag-{(j//8+4)%8}"])`; mirror `beliefs.tags` JSON canonical names; identical `belief_tags` rows in both DBs. Assert result ID sets identical for every query/schema before timing. Queries (SQL text locked):
   - Q1 facts candidate: `SELECT id FROM facts WHERE lifecycle_state='active' AND ((creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:owner)) ORDER BY created_at DESC, id ASC LIMIT 20`; baseline: `SELECT id FROM facts WHERE lifecycle_state='active' AND scope IN ('common', :owner) ORDER BY created_at DESC, id ASC LIMIT 20`; same pair on `beliefs` (Q1 beliefs). `:owner="direct:desk-a"`.
   - Q2 wide facts/beliefs: `SELECT id FROM <table> WHERE lifecycle_state='active' ORDER BY created_at DESC, id ASC LIMIT 20` on both (no scope/owner predicate).
   - Q3 one tag in own+common (beliefs): candidate `SELECT beliefs.id FROM beliefs WHERE beliefs.lifecycle_state='active' AND ((beliefs.creator_kind='legacy_label' AND beliefs.owner IS NULL) OR (beliefs.creator_kind='known_identity' AND beliefs.owner=:owner)) AND EXISTS (SELECT 1 FROM belief_tags bt WHERE bt.belief_id=beliefs.id AND bt.tag_id=:tag) ORDER BY beliefs.created_at DESC, beliefs.id ASC LIMIT 20`; baseline `SELECT beliefs.id FROM beliefs JOIN belief_tags bt ON bt.belief_id=beliefs.id AND bt.tag_id=:tag WHERE beliefs.lifecycle_state='active' AND beliefs.scope IN ('common', :owner) ORDER BY beliefs.created_at DESC, beliefs.id ASC LIMIT 20`.
   - Q4 two tags AND (beliefs): candidate same plus `AND EXISTS (SELECT 1 FROM belief_tags bt1 WHERE bt1.belief_id=beliefs.id AND bt1.tag_id=:tag2)`; baseline add `JOIN belief_tags bt1 ON bt1.belief_id=beliefs.id AND bt1.tag_id=:tag2`; `:tag=tag-0`, `:tag2=tag-4`.
   Warm 3 runs each query/schema; then 21 measured runs per query/schema alternating execution order (`i%2` swaps candidate/baseline first); record `time.perf_counter_ns` ms; `statistics.median`. Assert no threshold violation: for every query class `cand_median <= base_median + max(0.25*base_median, 5.0)` and for Q3/Q4 `cand_median <= 50.0`; assert baseline medians > 0.05 ms and non-degenerate (if not, `raise RuntimeError("V3A benchmark inconclusive")` — STOP/re-contract, not pass). Print one JSON object with scale/counts/medians/threshold/result to stdout for IMPLEMENTATION/REVIEW evidence. Do **not** add a `scope` column to product schema; violation/inconclusive = STOP scope-column re-contract.

## 11. Runner, evidence, STOP

Isolated scratch run from `/home/shtorm/projects/cmms-owner-tags-candidate` only after approvals: set `HOME`, `TMPDIR`, `XDG_CACHE_HOME`, pytest `--basetemp` under `/home/shtorm/.hermes/cache/scratch/v3-run` (never live roots/DBs; no installs/push/deploy/commit). Commands:
```bash
python3 -m pytest -q tests/test_v3_canonical_tags.py -k "not benchmark"
V3_RUN_BENCHMARK=1 python3 -m pytest -q tests/test_v3_canonical_tags.py::test_v3_benchmark_tags_vs_scope_column
python3 -m pytest -q tests/test_belief_repo.py tests/test_belief_provider.py tests/test_belief_tools.py tests/test_belief_models.py tests/test_belief_integration.py tests/test_belief_bridge.py tests/test_belief_lifecycle.py tests/test_belief_conflict.py tests/test_belief_reflect.py tests/test_application_beliefs.py
python3 -m pytest -q tests/test_learn.py tests/test_application_memory.py tests/test_provider_wiring.py tests/test_lifecycle_p3.py tests/test_pr13_atomicity.py
python3 -m pytest -q tests/test_v2b_owner_decision_belief.py tests/test_v2c_owner_retrieval.py tests/test_get_context.py tests/gateway/test_context_equivalence.py tests/test_retrieval_filter.py tests/test_application_retrieval.py
python3 -m pytest -q tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py tests/test_migration_decision_dedup.py tests/test_migration_fact_dedup.py tests/test_v2b_owner_decision_belief.py tests/test_v2_owner_fact_dedup.py
python3 -m pytest -q tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py tests/gateway/test_http_beliefs.py tests/gateway/test_http_ingestion.py tests/gateway/test_http_diagnostics.py
python3 -m pytest -q tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/test_native_schema_contract.py
python3 -m pytest -q tests/test_cmms_series_review_gates.py
python3 -m pytest -q tests/test_v1_owner_identity.py
```
V1 only in authorized clean capsule with `/inputs/base-wire-contract.json` + `mcp==1.30.0`; absence = `EVIDENCE_GAP`, not PASS. C08 `test_application_beliefs.py` env-gated: absence = `EVIDENCE_GAP`; enabled oracle divergence = STOP. C00/parity/runtime require C00-compatible interpreter; active env `mcp 2.3.0` (`No module named 'mcp.server.fastmcp'`) cannot run them: record evidence gap with BASE comparison, never synthesize. `test_cmms_series_review_gates.py` baseline f1 pair remains recorded. Graph/lancedb only if explicitly selected and stale `'0008'` stamp is sole failure; then STOP/amend (paths not allowlisted). Record argv/cwd/exit/HEAD/tree/log hashes, changed-path list (must equal 23 allowlist), net LOC (≤1600), active hours (≤10). Run `ruff check` on exact changed Python, `git diff --check`, `gitleaks dir --no-banner --redact .` if binary present (absence = evidence gap). Then independent cross-provider code review on frozen diff/HEAD; no push/merge/deploy/live CMMS.

**STOP** for: owner refusal of the new public `tag` tool/schema; benchmark threshold violation or inconclusive timing (scope-column re-contract); need auto-create tags or accept unregistered direct tags instead of error/re-contract; need to edit `belief_service.py`, gateway HTTP/remote routes/application, native plugin, `storage/models/belief.py`, `api/reflect.py`, or historical migrations; need tag merge/delete/alias removal or facts/decisions tags; any head other than 0011 or inability to prove migration idempotency/fail-closed/downgrade safety; inability to preserve legacy lookup or AND-before-limit in FTS and LIKE or V2C SQL assertions; owner scope/`all_owners` regression; tests outside allowlist needing edits (C08 enabled oracle mismatch, graph/lancedb stale stamps requiring path edit); clean V1 capsule unavailable (`EVIDENCE_GAP`); cap/path/time breach; scope ambiguity.
