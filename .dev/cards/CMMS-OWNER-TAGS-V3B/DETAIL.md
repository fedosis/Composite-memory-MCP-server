# CMMS-OWNER-TAGS-V3B — S2 DETAIL (canonical tags for facts and decisions, reusing V3A registry)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `1e572a4c8bf2f64061335b94cce5ca0c04618c96`, root tree `9eaaef59c866c6fb29a712f3dd96f7060325284d` (V4B2b product `64dc5284`; gateway pin `4a9923f0`). Frozen card inputs at this HEAD (SHA-256): `SPEC.md` `2fa8ec0220f4d5a08c07c6b6947bc975a84af09205d43f22c4f275e95cb7e8bb`; `PLAN.md` `54eccc35b56b99c86f5a15aedf8844950b09a009515849d59d87d76665dfc163`; `ORCHESTRATION_PLAN.md` `d7169563b90ff4641cab3781461a48e3142558a21c55b3493160185fb69233b1`. PLAN independently APPROVED by `opencode-go / glm-5.3` with advisory caps `≤1800 net LOC` (37 paths, ≤8h unchanged). This file is **DETAIL only, not IMPL authorization**: no product/test/contract/migration edits, no commits. Only `.dev/cards/CMMS-OWNER-TAGS-V3B/DETAIL.md` is authored; the card directory stays untracked.

**Route after DETAIL APPROVE.** IMPL `opencode-go / deepseek-v4.1-flash`; independent reviewer `opencode-go / glm-5.3` (verify observed provider/model). **Caps (PLAN): 37 editable paths, ≤1800 net product+test LOC including contract JSON deltas, ≤8 active-work hours** (reviews/waits excluded). **Migration: new `alembic/versions/0013_fact_decision_tags.py`, head `0013`**; no other revision. No new MCP tool, no new contract file, no dependency additions, no live CMMS, no push/merge/deploy/install, no production migration.

## 1. Environment, runner, pinned baseline

Runner for every probe/gate (create scratch dirs first; missing dirs cause LanceDB/outbox false errors):

```sh
SCRATCH=/home/shtorm/.hermes/cache/scratch/v3b
mkdir -p "$SCRATCH"/{home,tmp,cache,basetemp}
cd /home/shtorm/projects/cmms-owner-tags-candidate
env -i HOME="$SCRATCH/home" TMPDIR="$SCRATCH/tmp" XDG_CACHE_HOME="$SCRATCH/cache" \
  PATH=/usr/bin:/bin PYTHONPATH=$PWD/src:$PWD PYTHONDONTWRITEBYTECODE=1 \
  PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q \
  -p pytest_asyncio.plugin -p no:cacheprovider --basetemp="$SCRATCH/basetemp" <paths>
```

Interpreter `/home/shtorm/memory-server/.venv/bin/python` (Python 3.14.7); `pyproject.toml:64` `asyncio_mode="auto"`. Alembic head at baseline is `0012`; `tests/test_v5_pending_conflicts.py` explicitly targets `0012` and stays untouched; `tests/test_v3_canonical_tags.py` stays untouched.

Pinned baseline SHA-256 at HEAD (read-only; drift before IMPL = STOP/amend):
- `storage/models/tag.py` `7d2247677d0d398fd71a91ba110576fdab577aa2e16aae6e06c2e278b21d307f`; `storage/repositories/tag_repo.py` `8ae664a98698e46974021662763184c8b82fe6cd6c3a41eb270621ace84dd457`; `storage/repositories/fact_repo.py` `c8a677dbc8ffd0b294d44ad89a8256e28390e27d83f5c22df4312aa7a973b50b`; `storage/repositories/decision_repo.py` `dbb92f2391f0175f607555b21304c5280e74d9e69727cbd266c527bb21f9254b`.
- `src/memory_server/models/fact.py` `fb3a9ce1c27ec40df4c9e1761b7a092b2a7ef4078ed828c659b0911f278d8586`; `models/decision.py` `b0fb05c6749d4db08ab23e62188f3fca3c67279cc5178a835483e81b16c42df8`; `providers/sqlite_provider.py` `2e3cfb62a494b4ee04ef5df2727cd52c32f2bb0961cb5a51543ff4d98ee43055`; `services/ingestion_service.py` `5cf36601613cc75f5fccfb777b500f47c5d9927a201f32f40bed45328b24777a`; `application/contracts.py` `9682c479dd542edd25c49b716b1a42920e82e8f031a17b04e3ff15f2cccdb1b5`; `application/memory_service.py` `5aab568686d069407de3cb9e4d41d68e385fd0806104c6c24877d9ef32bb0134`; `application/retrieval_service.py` `6a61709eaf442b0d161a13d919b87a0d172aba909b321b669a14fd1825d63e1b`; `api/remember.py` `ecd4a8ac7e0a91ef69cf1a43d55f85c4aa85c1c58a40d55d4e972af4e2f6289a`; `api/learn.py` `9ced5abac8cff1fa10f4376b02a26c48590c6ef14072423b2eac93f57ef49f41`; `api/search.py` `521d3e344e3cb849733df3df6d478e959ab22397da967fa18daff0f13ad16f05`; `api/get_context.py` `41e2ec5ed12897acd4bbe18ef0991a10bdb7e352a0ac424555c12f1be2222897`; `transports/mcp_stdio.py` `ae367fa9fc3e376d9e465cf3c11599b81b671ce65b07732762ba4778eacda8de`; `profile_migration.py` `f47dc0ab346d0e356df6f9ab1968285bba1bd71defedacf11684821c6eda7307`.
- Contracts: `common.schema.json` `7740fa93c5686f5c777bcb51fc846ae56b46a8491ad647536bb41c8a957d168a`; `search.schema.json` `876232027db5ad447866931de653e10170b9e3a286d6c3264846932a28d4b6c5`; `get_context.schema.json` `6b73ee98a17f2ae9db4a296f1806583931b50d9899cd1010720c35c42a8b0b39`; `remember.schema.json` `574fac3f9ff76d4755b92eb4aa3004f2dd2acf0f14d630a19429fc1b56dacc0f`; `learn.schema.json` `b1419794816c607bab7e804be6a53f5f4a803867c5e57a27349654d2786988b2`; `tag.schema.json` unchanged (V3A); fixture `tests/fixtures/runtime_contracts.json` `2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b`.
- Pins baseline: `tests/test_pr3_migration_graph.py` `983413ee2a06fe3b347ccca36c6ac1f987e8f486bd1cee96831eaeddc7d8f4da`; `test_profile_migration.py` `2713f6ca26b24a87ed07a28bfa129a5c192f651dee8077b63658ab0c779454e7`; `test_migration_decision_context.py` `a58158c1dd504da05ee21a6d6d516cf868ac7809ef6328390bc89375267bf01a`; `test_v4_entrypoint_eligibility.py` `0b5168578ffb42fca84fbd08ae0914a07acd82689dc34c787eef12816f5fd18a`; `test_v4b_projection_ownership.py` `00f280d8b10756f2cfc549dcd7ec7613fb7749fa896cd71b6141ca61732ebad0`; `test_v4b2_graph_ownership.py` `2e6fc241baa264077d96ae9d0d76a706b961f236261002dca74fe34fbd099d7d`; `test_v4b2b_gateway_identity.py` `79206695bd83180816241e2dca2ec5fdfb882a82e857f0f1006a5acb6c7a7803`; `tests/gateway/test_relation_versions.py` `d567c79596a9a35506854c849f6b6aa7480c15d421b68df7e50afe0eb8647e63`; `tests/gateway/test_online_rebuild.py` `be37ee576b9cde5655bfcb07cc65ba206bd2153d4b80be64e322087d3376bd15`; `test_runtime_baseline.py` `623b31b07139bce6c440edac29d51d4c3ff293916de9e1965bf10483095ac51c`; `test_v1_owner_identity.py` `3d9df5b648f4d0d79c20186f5636760d652db301f718a2a19d564bdadcb7395a`; `test_v2c_owner_retrieval.py` `0dd2d228bb4aa1affdcc9b06930d20d70f20a327446cb484078a14e727c3a426`.

## 2. Verified base state at HEAD 1e572a4 (cites re-checked)

- **Head/tags only beliefs.** `src/memory_server/profile_migration.py:359` comment `single head `0012``; `:374` `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0012"})`. `storage/models/tag.py:13-39` has `TagORM`/`TagAliasORM`/`BeliefTagORM`; no fact/decision membership. `storage/models/__init__.py:17,36-38` exports tag models. `storage/repositories/tag_repo.py:46-214` validation/resolve/create/rename/add_alias/belief membership/load. `mcp_stdio.py:1625-1661` `tag_tool`; `:1664-1689` `conflicts_tool`; 18 tools registered.
- **Facts/decisions have no tags.** `storage/models/fact.py:14-101` (`owner/creator_kind` only; `to_pydantic` sets `_owner/_creator_kind` :76-77); `storage/models/decision.py:14-123` (`:98-99`); `src/memory_server/models/fact.py:9-52` (`_owner/_creator_kind` :33-34); `models/decision.py:9-36` (`:33-34`); `contracts/common.schema.json` `fact_response` has no tags.
- **Fact search FTS/LIKE.** `storage/repositories/fact_repo.py:41-81` defines `FTS5_SEARCH_SQL`, `_CONTEXT_FTS5_SEARCH_SQL`, `_scoped_fts_sql`, `_SCOPED_FTS5_SEARCH_SQL`, `_SCOPED_CONTEXT_FTS5_SEARCH_SQL`; `search` `:215-318` (FTS :237-276, LIKE :282-318, owner :309-313, order/limit :314-317); `get` `:166-168`; `find_existing` `:177-213`. Decision: `storage/repositories/decision_repo.py:103-149` (owner :136-140, active :141-142, order/limit :145-147); `get` `:30-32`; `find_existing` `:50-101`.
- **Write seams.** `mcp_stdio.py:679-728` `remember_tool`; `:731-767` `learn_tool`; `api/remember.py:19-78`; `api/learn.py:17-79`; `application/memory_service.py:139-165` remember, `:234-254` remember_in_session, `:256-287` learn; `services/ingestion_service.py:360-400` remember, `:402-537` remember_in_session (`find_existing` :421, reinforce :423-432, create :436-460, race-loser :461-484, receipt/outbox :486-537); `learn` `:539-1056` (fact loop :732-849; decision loop :851-967 duplicate skip :870-883, create :885-910, race :911-939; skills :969-1032; beliefs outside tx :1036-1048); remote helpers `:1345+` untouched. V3A belief strict resolve `mcp_stdio.py:1043-1062`; `_resolve_learn_tags` `ingestion_service.py:311-326` leave unchanged.
- **Retrieval.** `api/search.py:14-64` (`search_facts` call :44-51; `response_row` :59-63); `api/get_context.py:27-59` `_words`/`_lexical`; `:62-116` `_canonical_facts`; `:119-207` `get_context` (context_sources :169, `_lexical` :175-183, `_canonical_facts` :184-194, decision search :195-200, `_package` :201-207); `:210-241` `_legacy_reads`; `:244-282` `_package`; `application/retrieval_service.py:86-101` search; `:103-124` get_context; `application/contracts.py:109-135` Remember/LearnCommand; `:176-194` Search/ContextCommand; `api/retrieval_filter.py:14-20` `response_row`; `providers/sqlite_provider.py:1185-1216` `search_facts`; `:1258-1281` `search_decisions`; `:726-818` `search_facts_in_session` (gateway; not changed); read page unchanged.
- **Gateway/native boundaries.** `gateway_contracts/dto.py:672` RememberRequest.tags ignored by `application/remote_ingestion.py:151-202`; `gateway_retrieval.py:106-135,696-745` exact key mask; `plugins/hermes/provider.py:1353-1431` native handlers call API without tags; `tests/test_v4b2b_gateway_identity.py:869-871` exact `FACT_KEYS`/`DECISION_KEYS` context row keys (why API rows must keep no `tags` key; display only in MCP wrappers).
- **Pins (verified line sites).** `tests/test_pr3_migration_graph.py:20` HEAD, `:139` `_snapshot` skip set, `:291` `"0012 (head)"`; `tests/test_profile_migration.py:2145` frozenset, `:7119` snapshot INSERT, `:7261` `verdict.snapshot_revision`; `tests/test_migration_decision_context.py:38` `_HEAD`; `tests/test_v4_entrypoint_eligibility.py:541-575` head/version/file list/allowed diff (allowed currently only 0012 file); `tests/test_v4b_projection_ownership.py:419` snapshot INSERT, `:580-597` deferred head block (last file 0012, no 0013 glob); `tests/test_v4b2_graph_ownership.py:1286` node name, `:1465-1474` head block (last file 0012, no 0013 alembic/migrations globs, migrations len 5); `tests/test_v4b2b_gateway_identity.py:1398-1400` head frozenset/heads; `tests/gateway/test_relation_versions.py:1156` frozenset; `tests/gateway/test_online_rebuild.py:29,470` INSERT, `:890` observation `("ok","0012",[])`; `tests/test_runtime_baseline.py:69-92` `EXPECTED_MCP_TOOLS`/TAG/CONFLICTS schemas, `:186-213` `expected_current_mcp_tools`, `:246-266` `expected_current_contract_inventory`, `:309-345` `MCP_HAPPY_ARGS`/`MCP_INVALID_ARGS`; `tests/test_v1_owner_identity.py:413-445` `_ALL_OWNERS_TOOLS`, `_CONTRACT_STRIPPED`, `_contract`; `tests/test_v2c_owner_retrieval.py:654-674` exact command fields + tool last-param assertions; `tests/test_application_memory.py:696-707` learn public params pin (tags appended after caller_identity keeps pin green); `tests/test_v5_pending_conflicts.py` explicit 0012 (untouched); `tests/test_v3_canonical_tags.py` untouched.

## 3. Editable path allowlist — exactly 37 paths

Product (24): **new** `alembic/versions/0013_fact_decision_tags.py`; `storage/models/tag.py`; `storage/models/__init__.py`; `storage/repositories/tag_repo.py`; `storage/repositories/fact_repo.py`; `storage/repositories/decision_repo.py`; `src/memory_server/models/fact.py`; `src/memory_server/models/decision.py`; `src/memory_server/providers/sqlite_provider.py`; `src/memory_server/services/ingestion_service.py`; `src/memory_server/application/contracts.py`; `src/memory_server/application/memory_service.py`; `src/memory_server/application/retrieval_service.py`; `src/memory_server/api/remember.py`; `src/memory_server/api/learn.py`; `src/memory_server/api/search.py`; `src/memory_server/api/get_context.py`; `src/memory_server/transports/mcp_stdio.py`; `src/memory_server/profile_migration.py`; `contracts/common.schema.json`; `contracts/search.schema.json`; `contracts/get_context.schema.json`; `contracts/remember.schema.json`; `contracts/learn.schema.json`.

Tests/pins (13): **new** `tests/test_v3b_fact_decision_tags.py`; `tests/test_pr3_migration_graph.py`; `tests/test_profile_migration.py`; `tests/test_migration_decision_context.py`; `tests/test_v4_entrypoint_eligibility.py`; `tests/test_v4b_projection_ownership.py`; `tests/test_v4b2_graph_ownership.py`; `tests/test_v4b2b_gateway_identity.py`; `tests/gateway/test_relation_versions.py`; `tests/gateway/test_online_rebuild.py`; `tests/test_runtime_baseline.py`; `tests/test_v1_owner_identity.py`; `tests/test_v2c_owner_retrieval.py`.

Everything else read-only: `application/belief_service.py`, `application/gateway_retrieval.py`, `application/remote_ingestion.py`, `application/remote_beliefs.py`, `plugins/hermes/provider.py`, `native/schema_v1.py`, `plugin-dist/*`, `contracts/tag.schema.json`, `alembic/versions/0001..0012.py`, `migrations/versions/*`, `tests/fixtures/runtime_contracts.json`, `tests/test_application_memory.py`, `tests/test_v5_pending_conflicts.py`, `tests/test_v3_canonical_tags.py`, `/home/shtorm/memory-server-dev`. `tests/test_v4_entrypoint_eligibility.py:277` checks only route/semantic/graph_search_tool last param, so search/get_context trailing tags needs no edit there.

## 4. Product changes (exact)

### 4.1 New `alembic/versions/0013_fact_decision_tags.py`

Self-contained (`from __future__ import annotations`, `from alembic import op`); no data/backfill; no `IF NOT EXISTS`; no `commit()`. Metadata: `revision = "0013"`, `down_revision = "0012"`, `branch_labels = None`, `depends_on = None`. Exact DDL constants (verified SQLAlchemy create_all form):

```python
_TABLE_DDL = {
    "fact_tags": "CREATE TABLE fact_tags (\n\tfact_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (fact_id, tag_id), \n\tFOREIGN KEY(fact_id) REFERENCES facts (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",
    "decision_tags": "CREATE TABLE decision_tags (\n\tdecision_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (decision_id, tag_id), \n\tFOREIGN KEY(decision_id) REFERENCES decisions (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",
}
_INDEX_DDL = {
    "ix_fact_tags_tag_id_fact_id": "CREATE INDEX ix_fact_tags_tag_id_fact_id ON fact_tags (tag_id, fact_id)",
    "ix_decision_tags_tag_id_decision_id": "CREATE INDEX ix_decision_tags_tag_id_decision_id ON decision_tags (tag_id, decision_id)",
}
_INDEX_ORDER = ("ix_fact_tags_tag_id_fact_id", "ix_decision_tags_tag_id_decision_id")
_TAG_TABLES = ("fact_tags", "decision_tags")
_TABLE_INDEXES = {
    "fact_tags": {"sqlite_autoindex_fact_tags_1", "ix_fact_tags_tag_id_fact_id"},
    "decision_tags": {"sqlite_autoindex_decision_tags_1", "ix_decision_tags_tag_id_decision_id"},
}
_COLUMNS = {
    "fact_tags": (("fact_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
    "decision_tags": (("decision_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
}
```

Helpers mirror `0012_pending_conflicts.py`: `_norm_sql`, `_begin` (`if not conn.connection.driver_connection.in_transaction: conn.exec_driver_sql("BEGIN")`), `_table_sql`, `_table_exists`, `_shape_ok` (table SQL normalized equality; `PRAGMA index_list` names sorted; non-autoindex SQL normalized equality; `PRAGMA table_xinfo` tuple equality), `_all_shape_ok`, `_foreign_keys_ok`: `fact_tags` set `{("facts","fact_id","id"),("tags","tag_id","id")}`, `decision_tags` set `{("decisions","decision_id","id"),("tags","tag_id","id")}`; `_require_tables(conn)` checks `("facts","decisions","tags")` in order raising `RuntimeError(f"0013 requires {table} table")`.

`upgrade()` (one transaction, no commit): `conn = op.get_bind(); _begin(conn); _require_tables(conn)`; `present = {t for t in _TAG_TABLES if _table_exists(conn, t)}`.
- `present` empty: execute `_TABLE_DDL["fact_tags"]`, `_TABLE_DDL["decision_tags"]`, then `_INDEX_DDL` in `_INDEX_ORDER`; no rows inserted (no backfill).
- Partial (`present != set(_TAG_TABLES)`): `raise RuntimeError("0013 incompatible fact decision tag schema")`.
- Both present: if `not _all_shape_ok(conn) or not _foreign_keys_ok(conn)`: raise same incompatible error; else no-op (idempotent second run / precreated `create_all` no-op).
- Post-check `_all_shape_ok`/`_foreign_keys_ok`; failure `raise RuntimeError("0013 failed to install fact decision tag schema")`.

`downgrade()`: `_begin(conn)`; if not both tables or not shape/FKs: `raise RuntimeError("0013 incompatible fact decision tag schema")`; execute `DROP TABLE decision_tags`, then `DROP TABLE fact_tags`; verify neither exists else `raise RuntimeError("0013 downgrade did not remove fact decision tag tables")`. Never alter existing rows/columns.

### 4.2 ORM `storage/models/tag.py` / exports

Append after `BeliefTagORM`:
```python
class FactTagORM(Base):
    __tablename__ = "fact_tags"
    __table_args__ = (Index("ix_fact_tags_tag_id_fact_id", "tag_id", "fact_id"),)
    fact_id: Mapped[str] = mapped_column(Text, ForeignKey("facts.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)

class DecisionTagORM(Base):
    __tablename__ = "decision_tags"
    __table_args__ = (Index("ix_decision_tags_tag_id_decision_id", "tag_id", "decision_id"),)
    decision_id: Mapped[str] = mapped_column(Text, ForeignKey("decisions.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)
```
`storage/models/__init__.py:17` tag import adds `DecisionTagORM, FactTagORM`; `__all__` appends both. No existing model/column changes.

### 4.3 `storage/repositories/tag_repo.py` exact helpers

Imports add `logging`, `FactTagORM`, `DecisionTagORM`; `logger = logging.getLogger(__name__)`. Keep all existing methods/errors unchanged. Add:
```python
async def resolve_many_strict(self, names: Sequence[str]) -> tuple[list[str], list[str]]:
    tag_ids, canonical_names, seen = [], [], set()
    for raw in names:
        if isinstance(raw, str):
            if raw in seen: continue
            seen.add(raw)
        tag = await self.resolve_required(raw)
        if tag.id not in tag_ids: tag_ids.append(tag.id)
        if tag.canonical_name not in canonical_names: canonical_names.append(tag.canonical_name)
    return tag_ids, canonical_names

async def resolve_many_learn(self, names: Sequence[str]) -> tuple[list[str], list[str]]:
    tag_ids, canonical_names = [], []
    for raw in names or []:
        if not isinstance(raw, str) or not raw.strip():
            logger.warning("Dropped unresolved learn tag %r (status=invalid)", raw); continue
        res = await self.resolve(raw)
        if res.status != "match":
            logger.warning("Dropped unresolved learn tag %r (status=%s)", raw, res.status); continue
        if res.tag.id not in tag_ids: tag_ids.append(res.tag.id)
        if res.tag.canonical_name not in canonical_names: canonical_names.append(res.tag.canonical_name)
    return tag_ids, canonical_names

async def resolve_filter_terms(self, names: Sequence[str]) -> list[tuple[str | None, str]]:
    terms, seen = [], set()
    for raw in names or []:
        if isinstance(raw, str):
            if raw in seen: continue
            seen.add(raw)
        res = await self.resolve(raw)
        if res.status == "ambiguous": raise _ambiguous(raw, res.candidates)
        terms.append((res.tag.id if res.status == "match" and res.tag is not None else None, raw))
    return terms
```
Membership/load helpers:
```python
async def _set_membership(self, orm_cls, column_name, record_id, tag_ids):
    ordered = list(dict.fromkeys(tag_ids))
    if not ordered: return
    column = getattr(orm_cls, column_name)
    existing = set((await self._session.execute(select(column).where(column == record_id))).scalars().all())
    for tag_id in ordered:
        if tag_id not in existing:
            self._session.add(orm_cls(**{column_name: record_id, "tag_id": tag_id})); existing.add(tag_id)
    await self._session.flush()

async def set_fact_membership(self, fact_id: str, tag_ids: Sequence[str]) -> None:
    await self._set_membership(FactTagORM, "fact_id", fact_id, tag_ids)

async def set_decision_membership(self, decision_id: str, tag_ids: Sequence[str]) -> None:
    await self._set_membership(DecisionTagORM, "decision_id", decision_id, tag_ids)

async def _load_membership_names(self, orm_cls, column_name, record_ids) -> dict[str, list[str]]:
    ids = tuple(dict.fromkeys(record_ids))
    if not ids: return {}
    column = getattr(orm_cls, column_name)
    result = await self._session.execute(select(column, TagORM.canonical_name).join(TagORM, TagORM.id == orm_cls.tag_id).where(column.in_(ids)).order_by(column, TagORM.canonical_name, TagORM.id))
    names = {}
    for record_id, canonical_name in result.all(): names.setdefault(record_id, []).append(canonical_name)
    return names

async def load_fact_tag_names(self, fact_ids: Iterable[str]) -> dict[str, list[str]]:
    return await self._load_membership_names(FactTagORM, "fact_id", fact_ids)

async def load_decision_tag_names(self, decision_ids: Iterable[str]) -> dict[str, list[str]]:
    return await self._load_membership_names(DecisionTagORM, "decision_id", decision_ids)
```
No auto-create; insert-only union; deterministic canonical-name order; ambiguity exact `_ambiguous`.

### 4.4 Pydantic models `models/fact.py` / `decision.py`

Add after `_creator_kind` in each (`PrivateAttr` already imported): `_tags: list[str] = PrivateAttr(default_factory=list)`. Private attrs never serialize (`model_dump`, `model_fields` unchanged); no public field, no DB column; untagged/write/gateway/native output bytes unchanged.

### 4.5 Repositories: exact tag SQL, resolution, hydration

**`fact_repo.py`** imports `TagRepository`. Module helper:
```python
def _tag_predicate(terms):
    clauses, params = [], {}
    for i, (tag_id, _raw) in enumerate(terms):
        if tag_id is None:
            clauses.append("(1 = 0)")
        else:
            params[f"tid{i}"] = tag_id
            clauses.append(
                f"(EXISTS (SELECT 1 FROM fact_tags ft{i} INDEXED BY ix_fact_tags_tag_id_fact_id "
                f"WHERE ft{i}.fact_id = facts.id AND ft{i}.tag_id = :tid{i}))")
    return " AND ".join(clauses), params
```
- `search` signature appends keyword-only `tags: list[str] | None = None` after `owner_scope`. At start: `terms = await TagRepository(self._session).resolve_filter_terms(tags) if tags else []`.
- `terms` empty: exact current SQL/params/calls (no tag clause, no `INDEXED BY`, no extra params).
- FTS branch: start from existing `sql` (`FTS5_SEARCH_SQL`/`_CONTEXT...`/`_SCOPED...` as currently selected); if terms: `clause, tag_params = _tag_predicate(terms)`; `sql = text(sql.text.replace("ORDER BY rank", f"AND {clause}\n    ORDER BY rank"))`; `params.update(tag_params)`; existing exception/fallback logic unchanged. Predicate/owner both before `ORDER BY rank`, LIMIT after. Hydrate before return via `await self._with_display_tags(facts)`.
- LIKE branch: if terms: `clause, tag_params = _tag_predicate(terms)`; `stmt = stmt.where(text(clause))` before existing filters/owner/order/limit; execute with `tag_params` when terms (`tag_params` may be `{}` for all-unknown) else unchanged `await self._session.execute(stmt.limit(limit))`; hydrate via `_with_display_tags`.
- `async def _with_display_tags(self, facts)`: empty -> return; `names = await TagRepository(self._session).load_fact_tag_names([f.id for f in facts])`; for each `if names.get(f.id): f._tags = list(names[f.id])`; return facts. `get`: hydrate single via same helper (None stays None). Other methods unchanged (private default only).

**`decision_repo.py`** imports `text` and `TagRepository`. Same `_tag_predicate(terms)` with `decision_tags dt{i} INDEXED BY ix_decision_tags_tag_id_decision_id WHERE dt{i}.decision_id = decisions.id AND dt{i}.tag_id = :tid{i}`, unknown `(1 = 0)`. `search` signature appends keyword-only `tags: list[str] | None = None` after `active_only`; resolve once; apply `stmt = stmt.where(text(clause))` before existing owner/active filters/ordering; execute `stmt.limit(limit)` with `tag_params` when terms else unchanged; hydrate via `_with_display_tags` (`load_decision_tag_names`). `get` hydrate single; leave `find_existing`/update/delete untouched.

### 4.6 `providers/sqlite_provider.py`

- `search_facts` appends keyword-only `tags: list[str] | None = None` after `owner_scope`; build kwargs for `repo.search`; only if `tags` truthy add `kwargs["tags"] = list(tags)` (legacy/mock calls unchanged).
- `search_decisions` appends keyword-only `tags: list[str] | None = None` after `active_only`; same conditional kwarg.
- Leave `search_facts_in_session`, `read_memory_page`, resolvers untouched (gateway filtering deferred).

### 4.7 Application DTOs/services/APIs

**`application/contracts.py`**: append trailing `tags: list[str] | None = None` to `RememberCommand` after `caller_identity`; `LearnCommand` after `caller_identity`; `SearchCommand` after `all_owners`; `ContextCommand` after `all_owners`. No `native_submitter` on LearnCommand.

**`api/remember.py`**: signature adds keyword-only `tags: Optional[list[str]] = None` after `caller_identity`; `RememberCommand(..., tags=list(tags) if tags else None)`.

**`api/learn.py`**: signature adds keyword-only `tags: Optional[list[str]] = None` after `caller_identity` (keeps `params[:9]` and `params[9] == native_submitter` at `tests/test_application_memory.py:696-707`); `LearnCommand(..., tags=list(tags) if tags else None)`.

**`application/memory_service.py`**: `remember` and `remember_in_session` build forwarded kwargs; if `command.tags`: add `kwargs["tags"] = list(command.tags)` else omit (byte-identical legacy calls). `learn`: existing kwargs dict; after `caller_identity` conditional `if command.tags: kwargs["tags"] = list(command.tags)`.

**`api/search.py`**: appends keyword-only `tags: list[str] | None = None` after `all_owners`; build `search_kwargs`; if `tags`: `search_kwargs["tags"] = list(tags)`; call `provider.search_facts(**search_kwargs)`. Rows never get `tags` key (API/gateway/native unchanged).

**`api/get_context.py`**
- `_lexical(..., owner_scope=None, tags=None)`: filters existing; `if tags: filters["tags"] = list(tags)`; all three `repo.search` lanes use it.
- `_legacy_reads(..., *, owner_scope=None, tags=None)`: `fact_scope` existing owner conditional; `if tags: fact_scope["tags"] = list(tags)` for both `search_facts` calls; decision kwargs plus `tags` only when truthy.
- `get_context` appends keyword-only `tags: list[str] | None = None` after `all_owners`; `tag_filter = bool(tags)`; `tag_values = list(tags) if tag_filter else None`.
  - `outcomes = (None, None)` when `tag_filter` (never call `context_sources`); else existing expression unchanged.
  - `_lexical(..., owner_scope=scope, tags=tag_values)`.
  - `if active_intent and not tag_filter: facts = await _canonical_facts(...)` (tagged path SQL-only).
  - decision search kwargs existing plus `tags=tag_values` only when `tag_filter`; `_legacy_reads(..., tags=tag_values)`.
  - `_package` unchanged; keys always facts/decisions/total; no `tags` key in API rows.

**`application/retrieval_service.py`**: `search` builds kwargs existing; if `command.tags`: `kwargs["tags"] = list(command.tags)`; call `search(provider, **kwargs)`. `get_context` builds kwargs existing (incl. context_sources lambda); if `command.tags`: `kwargs["tags"] = list(command.tags)`; call `get_context(provider, **kwargs)`. Tagged path in api skips calling context_sources.

### 4.8 `services/ingestion_service.py` write wiring

- `remember` appends keyword-only `tags: list[str] | None = None` after `caller_identity`; forward to `remember_in_session` only when truthy (otherwise exact existing kwargs).
- `remember_in_session` appends `tags: list[str] | None = None` after `caller_identity`. After `_validate_remember_inputs`: `tag_repo = TagRepository(session)`; `tag_ids = []`; `if tags: tag_ids, _ = await tag_repo.resolve_many_strict(tags)` before any dedup/create (strict errors E_TAG_INVALID/E_TAG_AMBIGUOUS/E_TAG_NOT_FOUND abort with no DB change/no tag creation).
  - Existing reinforce (:421-432): after `_record_fact_conflicts` before return: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)` (union).
  - Create (:436-460): after successful `stored_fact = await fact_repo.create(fact)` inside body before receipt/outbox: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)`.
  - Race-loser (:461-484): after reinforce on `keeper.id` and `_record_fact_conflicts` before return: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)`.
  - Empty tags: no membership calls; SQL/receipt/outbox unchanged.
- `learn` appends `tags: list[str] | None = None` after `caller_identity`. Inside `session.begin()` after repo creation (:724-728): `tag_repo = TagRepository(session)`; `tag_ids = []`; `if tags: tag_ids, _ = await tag_repo.resolve_many_learn(tags)` (drop-with-warning; no auto-create; never raises for missing/ambiguous/blank; malformed JSON rejected at transport).
  - Fact existing/reinforce (:737-754): after `_record_fact_conflicts`, before append: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)`.
  - Fact create (:758-774): after `stored_fact = await fact_repo.create(fact)` succeeds: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)`.
  - Fact race-loser (:794-818): after reinforce on `keeper_fact.id` and `_record_fact_conflicts`: `if tag_ids: await tag_repo.set_fact_membership(stored_fact.id, tag_ids)`.
  - Decision loop: duplicate skip (:873-883) unchanged; after successful create (`stored_decision = await decision_repo.create(decision)`, after try/except success; race-loser `continue` untouched): `if tag_ids: await tag_repo.set_decision_membership(stored_decision.id, tag_ids)`.
  - Skills/beliefs untouched; `_resolve_learn_tags`/`_extract_and_store_beliefs` unchanged; outbox/receipt payloads/schemas unchanged. Empty tags -> exact current behavior.

### 4.9 `transports/mcp_stdio.py`

Add:
```python
def _parse_tags_argument(raw: str) -> list[str]:
    try:
        parsed = json.loads(raw) if raw else []
    except (json.JSONDecodeError, TypeError) as exc:
        raise ValueError("E_TAG_INVALID: tags must be a JSON array of strings") from exc
    if not isinstance(parsed, list) or any(not isinstance(tag, str) for tag in parsed):
        raise ValueError("E_TAG_INVALID: tags must be a JSON array of strings")
    return parsed

async def _attach_display_tags(provider, *, facts=None, decisions=None) -> None:
    facts = facts or []; decisions = decisions or []
    if not facts and not decisions: return
    if not callable(getattr(provider, "_get_session", None)): return  # fake-provider safety
    fact_ids = [r["id"] for r in facts if isinstance(r, dict) and isinstance(r.get("id"), str)]
    decision_ids = [r["id"] for r in decisions if isinstance(r, dict) and isinstance(r.get("id"), str)]
    if not fact_ids and not decision_ids: return
    from storage.repositories.tag_repo import TagRepository
    async with await provider._get_session() as session:
        repo = TagRepository(session)
        fact_names = await repo.load_fact_tag_names(fact_ids) if fact_ids else {}
        decision_names = await repo.load_decision_tag_names(decision_ids) if decision_ids else {}
    for row in facts:
        names = fact_names.get(row.get("id"))
        if names: row["tags"] = list(names)
    for row in decisions:
        names = decision_names.get(row.get("id"))
        if names: row["tags"] = list(names)
```
Only these wrappers call display; untagged rows untouched; tagged get sorted canonical names; rename reflects next read; API/write/gateway/native never add key.

- `search_tool(..., all_owners: bool = False, tags: str = "")`: parse `parsed_tags = _parse_tags_argument(tags)`; build kwargs existing keys; if parsed_tags add `kwargs["tags"]`; call `search_fn(provider, **kwargs)`; if `result.get("results")`: `await _attach_display_tags(provider, facts=result["results"])`; return json.
- `get_context_tool(..., all_owners: bool = False, tags: str = "")`: parse at start; `ContextCommand(..., tags=parsed_tags if parsed_tags else None)`; if `result.get("facts") or result.get("decisions")`: `await _attach_display_tags(await _get_provider(), facts=result.get("facts", []), decisions=result.get("decisions", []))`; return json.
- `remember_tool(..., source: str = "user", tags: str = "[]")`: parse; `remember_kwargs` existing plus `if parsed_tags: remember_kwargs["tags"] = parsed_tags`; no display attachment; output unchanged.
- `learn_tool(..., min_belief_confidence: float = get_settings().min_belief_confidence, tags: str = "[]")`: parse before provider; `learn_kwargs` existing keys; `if parsed_tags: learn_kwargs["tags"] = parsed_tags`; call `learn_fn(**learn_kwargs)`; output unchanged.
- Invalid JSON/non-list/non-string raises `E_TAG_INVALID` before provider/writes. No new tool; `tag_tool` unchanged.

### 4.10 Contract JSON deltas (5 existing files, no new file/tool)

- `remember.schema.json`: input properties append `"tags": {"type": "string", "description": "Optional JSON array of canonical tag names; must resolve strictly (no auto-create)", "default": "[]"}`.
- `learn.schema.json`: input properties append `"tags": {"type": "string", "description": "Optional JSON array of tag names; unresolvable names are dropped with a warning (no auto-create)", "default": "[]"}`.
- `search.schema.json`: input properties append `"tags": {"type": "string", "description": "Optional JSON array of tag names; all tags must match (AND), resolved strictly; no auto-create", "default": ""}`.
- `get_context.schema.json`: input properties append `"tags": {"type": "string", "description": "Optional JSON array of tag names for AND filtering facts and decisions; resolved strictly; no auto-create", "default": ""}`; decisions output item docs: `{"type": "object", "description": "Stored decision; direct MCP reads include canonical tags on tagged rows only", "properties": {"tags": {"type": "array", "items": {"type": "string"}}}}`.
- `common.schema.json`: `fact_response.properties` add optional (not required) `"tags": {"type": "array", "items": {"type": "string"}, "description": "Canonical tag names; present only on tagged rows in direct MCP search/get_context responses"}`.
Do not change `tag.schema.json`, file list (17 schema files), versions, or `additionalProperties:false`.

### 4.11 `profile_migration.py`

Line 359 comment head text -> `0013`; line 374 `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0013"})`. No other behavior changes.

## 5. Exact pin edits

- `tests/test_pr3_migration_graph.py`: `:20` `HEAD="0013"`; `:139` skip set adds `"fact_tags","decision_tags"`; `:291` `"0013 (head)"`. `_assert_head` subset unchanged.
- `tests/test_profile_migration.py`: `:2145` frozenset 0013; `:7119` INSERT `'0013'`; `:7261` `snapshot_revision == "0013"`.
- `tests/test_migration_decision_context.py:38`: `_HEAD="0013"`.
- `tests/test_v4_entrypoint_eligibility.py:548-572`: `:548` frozenset 0013; `:550` heads `["0013"]`; append `"0013_fact_decision_tags.py"` to alembic file list; `allowed = {"alembic/versions/0013_fact_decision_tags.py"}`. Leave historical function name and line 277 loop untouched.
- `tests/test_v4b_projection_ownership.py:419` INSERT `'0013'`; `:592` frozenset 0013; `:593` heads `["0013"]`; `:595` last file `"0013_fact_decision_tags.py"`; `:597` `glob("0014*.py")`.
- `tests/test_v4b2_graph_ownership.py:1465` frozenset 0013; `:1466-1468` heads `["0013"]`; `:1471` last file `"0013_fact_decision_tags.py"`; `:1472` alembic `glob("0014*.py")`; `:1473` migrations `glob("0014*.py")`; `:1474` count 5.
- `tests/test_v4b2b_gateway_identity.py:1398` frozenset 0013; `:1400` heads `["0013"]`; keep `:869-871` exact-key assertions untouched.
- `tests/gateway/test_relation_versions.py:1156` frozenset 0013; `tests/gateway/test_online_rebuild.py:29,470` INSERT `'0013'`, `:890` `("ok","0013",[])`.
- `tests/test_runtime_baseline.py`: additions add `tags_empty={"default":"","title":"Tags","type":"string"}` to `search`/`get_context` and `tags_array={"default":"[]","title":"Tags","type":"string"}` to `remember`/`learn` (new keys in additions dict; `.copy()`). `expected_current_contract_inventory`: after all_owners loop add `for name in ("remember","learn","search","get_context"): assert "tags" not in tools[name]; tools[name] = sorted([*tools[name], "tags"])`. Do not edit `MCP_HAPPY_ARGS`/`MCP_INVALID_ARGS`/`TAG_TOOL_SCHEMA`/fixture pins.
- `tests/test_v1_owner_identity.py:413-445`: add `_TAG_PROPERTY_TOOLS={"search","get_context","remember","learn"}`; in `_contract`, after all_owners handling and before `_CONTRACT_STRIPPED` continue: if tool in set and `"tags"` in properties, assert exact schema `{"default": "[]" if tool in {"remember","learn"} else "", "title": "Tags", "type": "string"}` then replace schema properties without `"tags"` (strip-before-digest); keep `_CONTRACT_STRIPPED=frozenset({"tag","conflicts"})`. Do not edit `_seed` args.
- `tests/test_v2c_owner_retrieval.py:654-674`: `search_fields[5:]==["caller_identity","all_owners","tags"]`; `SearchCommand().tags is None`; `context_fields[4:]==["caller_identity","all_owners","tags"]`; `ContextCommand(task="t").tags is None`; signature loop for search_tool/get_context_tool: `parameters[-2].name=="all_owners"` default False and `parameters[-1].name=="tags"` default `""`, kind POSITIONAL_OR_KEYWORD; get_belief_tool unchanged last all_owners; keep absent caller_identity/owner and schema assertions `:761-771`.
- `tests/test_application_memory.py` untouched (new learn tags after caller_identity keeps params[:9]/params[9] pin). `tests/test_v5_pending_conflicts.py` and `tests/test_v3_canonical_tags.py` untouched.

## 6. New `tests/test_v3b_fact_decision_tags.py` — exact 6 nodes

Disposable `tmp_path` SQLite only. Helpers/imports: `PROD`, `_sub(tmp_path,name)` -> `(db,_ini(d,db))`, `_version`, `_load_migration()` importlib `0013_fact_decision_tags.py`, `_provider(db)` = `SQLiteProvider(f"sqlite+aiosqlite:///{db}")`, `_tagop(provider, method, *args)` session commit, `_capture(provider)` SQLAlchemy engine `before_cursor_execute` list, `_rows`, `_table_snapshot`, `_shape(db)` (sqlite_master SQL/index/column/FK for new tables), `_seed_fact/_seed_decision` (`Fact`/`Decision` + `_owner/_creator_kind`), `_joins(db, table, record_col, record_id)`, fake MCP composition (`Runtime.admit/release_admitted`, `SimpleNamespace(runtime=..., app=SimpleNamespace(retrieval=...))`, monkeypatch `_runtime_or_raise`, `_get_provider`), `_base_fact_keys`/`_base_decision_keys` from `Fact(...).model_dump(mode="json")` / `Decision(...)`.

1. **`test_v3b_migration_0013_shape_idempotent_failclosed_and_downgrade`** — load migration; assert revision 0013/down 0012. Upgrade 0012, seed raw fact/decision/belief/tag/tag_alias/belief_tag/pending_conflict rows; snapshot existing tables/DDL; upgrade 0013 return 0, version `["0013"]`, existing rows and table DDL unchanged; fresh `Base.metadata.create_all` shape parity for `fact_tags`/`decision_tags` (normalized DDL, index names incl `ix_fact_tags_tag_id_fact_id`/`ix_decision_tags_tag_id_decision_id`, xinfo, FKs), new tables empty; `_snapshot` imported from `test_pr3_migration_graph` equal before/after upgrade (skip new tables). Second upgrade 0013 no-op; precreated 0012 + `FactTagORM.__table__.create` + `DecisionTagORM.__table__.create` upgrade 0/version 0013/shape same. Partial DB (only `_TABLE_DDL["fact_tags"]`): fails stderr `"0013 incompatible fact decision tag schema"`, version 0012, snapshot unchanged. Wrong-shape DB (both tables wrong DDL/index/FK): same error/version unchanged. Fault DB: `Engine` `after_cursor_execute` raises `RuntimeError("injected 0013 DDL fault")` once on `CREATE INDEX ix_decision_tags_tag_id_decision_id`; `command.upgrade(Config(str(fault_ini)),"0013")` raises; version 0012; neither new table remains; rows unchanged. Missing prerequisites: minimal DB stamped 0012 omitting each of `facts`/`decisions`/`tags`; upgrade fails stderr `"0013 requires <table> table"`. Downgrade: 0012 seeded+upgrade 0013+membership rows; capture all rows/schemas; downgrade 0012 return 0, version `["0012"]`, new tables absent, pre-existing rows byte-identical, integrity ok/FK `[]`; re-upgrade 0013 succeeds shape parity; wrong-shape downgrade version 0013 fails `"0013 incompatible fact decision tag schema"`. Assert `ACCEPTED_SQLITE_SCHEMA_REVISIONS==frozenset({"0013"})`, heads `["0013"]`, catalog includes `0013_fact_decision_tags.py`.

2. **`test_v3b_registry_reuse_and_fact_decision_memberships`** — fresh provider; TagRepository sessions: create `canbus`,`canbox`,`uart`,`u-a-r-t`,`cx-7`; alias `cx7`->cx-7; resolve exact/alias/normalized (`" CANBUS "` -> canbus), assert `canbus`!=`canbox`, `uart`!=`u-a-r-t`; `resolve_many_strict(["cx7","canbus"]) == ([cxid,canbusid],["cx-7","canbus"])`; `resolve_many_strict(["nope"])` raises `E_TAG_NOT_FOUND` no tag count change; add ambiguous `uart`/`UART` same normalized via TagORM; `resolve("Uart")` ambiguous sorted candidates; strict/filter `Uart` raises `E_TAG_AMBIGUOUS` with candidates; `resolve_filter_terms(["missing","canbus"]) == [(None,"missing"),(canbusid,"canbus")]`; blank/empty raises `E_TAG_INVALID`; no auto-create. Seed fact/decision; `set_fact_membership(fact.id,[t1,t2,t1])` then `[t2,t3]` => union dedup no delete; same decision; `load_fact_tag_names([fact.id,"other"]) == {fact.id: sorted canonical names}`; same decision; capture rows+memberships; rename t1 -> `"renamed"`; tags canonical changes, membership rows/fact/decision rows unchanged, load returns new name, old name unresolved unless alias added, id stable.

3. **`test_v3b_remember_learn_resolve_tags_and_reject_or_drop`** — `seam02_composition()` real lifespan + `mcp_stdio` (or fake composition real provider). Register `prod`,`cmms`,`ops`, alias `production`->prod. Snapshot tables before error cases. `remember_tool(subject="V3B remember", predicate="p", object="o", tags='["prod","cmms"]')`: response keys receipt/fact only (no tags in fact keys), `fact_tags` join `["cmms","prod"]`; repeat same triple `tags='["production","ops"]'` reinforces same id and unions `["cmms","ops","prod"]` (no removal), version incremented; no tags / `tags="[]"` create distinct facts with zero memberships and base model keys. Errors `remember_tool`: unknown `["nope"]` -> `E_TAG_NOT_FOUND`; after ambiguous `uart`/`UART` `["Uart"]` -> `E_TAG_AMBIGUOUS` with candidates; `'not-json'`, `'{"x":1}'`, `'["ok",5]'`, `'"str"'` -> `E_TAG_INVALID`; snapshot unchanged after each (no rows/tags created). Learn: monkeypatch `FactExtractor.extract` fixed fact dict, `DecisionExtractor.extract` fixed decision dict, `SkillExtractor.extract` e.g. `[]`; `learn_tool(text="v3b learn", source="test", tags='["prod","cmms","missing"]')` with caplog WARNING: `"Dropped unresolved learn tag"`/`status=none` present, created fact+decision memberships `["cmms","prod"]`, tag count unchanged (no missing), result items no tags key, skills/beliefs untouched; second call same text `tags='["ops"]'` reinforces fact union `["cmms","ops","prod"]`, duplicate decision skipped untouched memberships stay `["cmms","prod"]`; ambiguous learn `tags='["Uart","nope"]'` creates zero-membership fact/decision, logs warnings, no failure; malformed JSON `tags='{"x":1}'` raises `E_TAG_INVALID` before writes/snapshot unchanged; existing `_resolve_learn_tags` belief behavior unchanged.

4. **`test_v3b_fact_decision_and_search_prelimit_fts_like_and_owner_scope`** — fresh provider; tags `prod`/`ops`, alias `production`->prod. Seed facts token `v3bneedle`: `f-own-both` (desk-a known_identity, newer, prod+ops), `f-own-prod`, `f-own-ops`, `f-common-both` (NULL legacy_label older prod+ops), `f-common-prod`, `f-peer-both` (desk-b prod+ops), `f-unclass-both` (NULL unclassified prod+ops), `f-untagged`, plus high-rank/newer other-tag distractor `f-distractor` (desk-a prod only, token repeated). Seed decisions context `v3bneedle` analogous (`d-own-both`,`d-own-prod`,`d-own-ops`,`d-common-both`,`d-peer-both`,`d-unclass-both`,`d-untagged`, distractors). Assert: `["prod"]` owner desk-a returns desk-a+common prod excludes ops-only/peer/unclass/untagged; `["prod","ops"]` limit=1 returns only eligible `f-own-both` (distractors can't crowd pre-limit); alias `production` equals prod; `tags=None/[]` include untagged+peer+unclass; filtered excludes untagged; unknown `["nope"]` returns `[]` no tag created; ambiguous `["Uart"]` raises `E_TAG_AMBIGUOUS`; invalid `[""]` raises `E_TAG_INVALID`. Capture SQL: tagged FTS contains `fact_tags`, `INDEXED BY ix_fact_tags_tag_id_fact_id`, owner predicate both before `ORDER BY rank`, LIMIT after; no-filter SQL/params identical for None/[] and no `fact_tags`/`INDEXED BY`; force LIKE by `DROP TABLE facts_fts` then identical ID sets and LIKE SQL predicate before `ORDER BY facts.created_at DESC`, LIMIT after; decision search limit=1 AND/pre-limit, tagged SQL contains `decision_tags`/`INDEXED BY ix_decision_tags_tag_id_decision_id` before `ORDER BY decisions.created_at DESC`/LIMIT, no-filter unchanged. EXPLAIN: `EXPLAIN QUERY PLAN` on locked fact predicate shows `ix_fact_tags_tag_id_fact_id`; decision predicate shows `ix_decision_tags_tag_id_decision_id`; emitted tagged SQL contains both `INDEXED BY` clauses. Display via fake composition real provider: `search_tool(query="v3bneedle", tags='["prod","ops"]')` tagged rows include sorted `"tags"`, untagged no key; `search_tool` with renamed `prod`->`prod-renamed` shows `["prod-renamed","ops"]` at next read, membership/rows unchanged; old name filter returns empty; no-filter search shows renamed canonical only on tagged rows and base keys on untagged.

5. **`test_v3b_get_context_tag_filter_sql_only_and_decisions`** — fresh provider; tags `prod`/`ops`; seed facts/decisions (own desk-a, common, peer, unclassified, untagged) token `v3bctx` with tags + high-confidence/newer wrong-tag/wrong-owner distractors; create one fact+decision via `MemoryIngestionService.learn(..., tags=["prod","ops"], llm_extractor=fixed)` ("decisions from learn"). Spy `context_sources` records calls. `get_context(provider, task="v3bctx", max_results=2, overfetch_factor=1, tags=["prod","ops"], owner_scope="direct:desk-a", context_sources=spy)` returns only tag-matching own+common within limits (learned matching row included), distractors excluded, `spy.calls==[]`, top keys exactly `("facts","decisions","total")`, owner metadata present when scoped, API rows never contain `"tags"`; `tags=None` includes untagged/both-tag rows unfiltered; `["nope"]` empty totals with spy not called; `["Uart"]` raises `E_TAG_AMBIGUOUS`; `[""]` raises `E_TAG_INVALID`. `RetrievalService.get_context(ContextCommand(task="v3bctx", max_results=2, tags=["prod","ops"], caller_identity=DirectCallerIdentity("direct:desk-a")))` same filter/no secondary spy. Legacy non-SQLite fake provider with `search_facts`/`search_decisions` capturing kwargs: tags forwarded to every call (owner_scope omitted when None), no-tag calls omit `tags` kwarg; package shape preserved. MCP display with fake composition real RetrievalService: `get_context_tool(task="v3bctx", max_results=5, tags='["prod","ops"]')` tagged fact/decision rows include sorted tags, untagged no key; after rename `prod`->`prod-renamed`, next `get_context_tool(task="v3bctx")` shows new canonical name, membership rows unchanged; untagged/no-filter API output keys unchanged.

6. **`test_v3b_contracts_public_surface_and_compat`** — load 5 contracts: each input `additionalProperties:false`, tags string/default exact (`"[]"` remember/learn, `""` search/get_context), required unchanged, forbidden identity keys absent; `common.fact_response` optional tags string array not required; `get_context.decisions.items` optional tags documented; validate tagged+untagged samples with `Draft202012Validator` from common definitions/decision item (missing allowed, array accepted, non-string rejected). Contract file set unchanged 17 schema files (baseline list incl tag/conflicts); `tag.schema.json` unchanged props/required/status enum/no owner/all_owners; live `list_tools()` names exactly `EXPECTED_MCP_TOOLS` 18 order (last four resolve_conflict/reflect/tag/conflicts); live schemas remember/learn/search/get_context exact tags property (`title:"Tags"`, type string, defaults above); tag/conflicts descriptors unchanged; no `client_id`/`owner`/`all_owners` added to remember/learn. Compatibility: `Fact/Decision(...).model_dump(mode="json")` keys no tags; MCP search/get_context untagged rows no tags key; API search/get_context rows never carry tags even when rows tagged (gateway/native safety); `LegacyFact`/`LegacyDecision` model_fields unchanged and `mask_context_package` accepts package; `RememberRequest.tags` stays ignored/read-only; existing V3A behavior/tests unchanged.

## 7. Gate commands (after DETAIL APPROVE + IMPL; same revision; scratch env §1)

Record cwd/HEAD/tree/argv/exit/log hashes and baseline failures separately; synthetic stores only; no live CMMS/installs/push/deploy/production migration.

(a) Focused: `pytest -q tests/test_v3b_fact_decision_tags.py tests/test_v3_canonical_tags.py -k "not benchmark"`
(b) Fact/decision/retrieval/regression:
```sh
pytest -q tests/test_fact_repo.py tests/test_fact_dedup.py tests/test_decision_extractor.py \
 tests/test_get_context.py tests/test_retrieval_filter.py tests/test_application_retrieval.py \
 tests/test_application_memory.py tests/test_learn.py tests/test_lifecycle_p3.py tests/test_pr13_atomicity.py \
 tests/gateway/test_context_equivalence.py tests/gateway/test_http_ingestion.py
```
(c) Owner/tag regression:
```sh
pytest -q tests/test_v2_owner_fact_dedup.py tests/test_v2b_owner_decision_belief.py \
 tests/test_v2c_owner_retrieval.py tests/test_v3_canonical_tags.py tests/test_v5_pending_conflicts.py
```
(d) Migration/head:
```sh
pytest -q tests/test_pr3_migration_graph.py tests/test_profile_migration.py \
 tests/test_migration_decision_context.py tests/test_migration_fact_dedup.py tests/test_migration_decision_dedup.py \
 tests/test_v4_entrypoint_eligibility.py tests/test_v4b_projection_ownership.py tests/test_v4b2_graph_ownership.py \
 tests/test_v4b2b_gateway_identity.py tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py
```
(e) Contract/parity/native (record known C00 no-client-id/env-gated fixture errors as baseline, not PASS):
```sh
pytest -q tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py \
 tests/test_native_schema_contract.py tests/test_proxy_provider.py tests/test_application_memory.py
```
(f) `pytest -q tests/test_cmms_series_review_gates.py` only to confirm no new red beyond recorded BASE f1 pair.
(g) `tests/test_v1_owner_identity.py` only in authorized clean capsule with `/inputs/base-wire-contract.json` and `/scratch/report/wire` (absence = `EVIDENCE_GAP`, not PASS).
Then `ruff check` exact changed Python paths; `git diff --check`; `gitleaks dir --no-banner --redact .` if binary present (absence = evidence gap; triage). Independent review by `opencode-go / glm-5.3` on frozen diff/HEAD; no push/merge/deploy/live CMMS.

## 8. Reviewer locks, caps, STOP

- Caps: 37 paths (24 product / 13 tests), ≤1800 net product+test LOC incl. 5 contract JSON deltas, ≤8 active-work hours; no new tool/contract file, no revision beyond 0013, no JSON mirror column/polymorphic table, no gateway/native/plugin/belief/tag-contract edits, no auto-create, no post-limit filtering, no unfiltered secondary lanes.
- SQL locks: correlated `EXISTS` with `INDEXED BY ix_fact_tags_tag_id_fact_id` / `ix_decision_tags_tag_id_decision_id` before `ORDER BY`/`LIMIT`; unknown `(1 = 0)`; ambiguous/invalid errors; no-tag SQL/params/calls byte-identical; hydration reads canonical join; display key only on tagged direct-MCP search/get_context rows (untagged/API/write/gateway/native byte-identical, V4B2b `FACT_KEYS`/`DECISION_KEYS` green); rename never rewrites membership/records.
- STOP/amend rather than widen: owner refuses public input widening; need new tool/contract file/JSON mirror/polymorphic table; need edit gateway/native/plugin/belief_service/tag.schema/historical migrations/V3A tests outside allowlist; head != 0013 or missed pin/skip set; non-idempotent/non-fail-closed/unsafe migration or downgrade dropping existing data; D8 EXPLAIN fails to use named membership indexes even with locked SQL/INDEXED BY; V2C/V3A/owner-scope regression; tests outside allowlist need edits; V1 clean capsule absent (`EVIDENCE_GAP`, not PASS); cap/path/time breach; scope ambiguity. Approval here does not waive mandatory DETAIL review or independent code review.
