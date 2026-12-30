# CMMS-OWNER-TAGS-V2C — S2 DETAIL (review candidate)

**Subject/authority.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `66e5d6b7dc2b7a1023c0925a9f76fd424767a941`, tree `dea92a618c4661a1341cacd40432790cd04cda9f` (product tree of V2B product commit `0e8e9ed`; V2A product `22a61bc`; V1 BASE `79bc779`). Independently APPROVED PLAN, frozen inputs (SHA-256): `SPEC.md` `9cd341a2bd650e9d622a8f614453c1b5cf51a386879eab4a441cabdc507e26a0`; `PLAN.md` `bc7557bd69a9c5b1cb55fab5a4dbfecf7bea270156b33221962c459989c7b24e`; `ORCHESTRATION_PLAN.md` `0e3cd8fb8ad34ff7b842805fec64aa39ed34255e42f2893d0ec05c04cc34075a`. Parent authority is SPEC's pinned parent (`/home/shtorm/memory-server-dev/.dev/cards/CMMS-OWNER-TAGS-01/SPEC.md` `ad92ea25a8370d8afad22ec1c84892fbfa9a2760fbc58fc04b19546a1a3b8b1e`). This file is **not** IMPL approval: freeze/hash exact bytes, independently review, then implement. No product/test/contract/migration writes or execution in DETAIL stage. `tools: graph=none (no graph index in subject; build writes forbidden) context7=not-needed (local SQLAlchemy/SQLite/JS-in-SQL verified against candidate source; scratch probes only in /home/shtorm/.hermes/cache/scratch/v2c-probe)`.

**Route after DETAIL APPROVE:** IMPL and every FIX code/test writer = `opencode-go / deepseek-v4.1-flash` (delegation option `ds-flash`); independent DETAIL/code/delta reviewer = `opencode-go / glm-5.3` via OpenCode; verify observed provider/model before gated review. Any route change requires re-freezing/review; never substitute silently. Budget: **18 editable paths, ≤1200 net product+test LOC incl. contract JSON deltas, ≤8 active-work hours**; waits/reviews excluded. Card `.dev/cards/CMMS-OWNER-TAGS-V2C/{SPEC.md,PLAN.md,ORCHESTRATION_PLAN.md,DETAIL.md}` are non-product artifacts: preserve frozen bytes; commit separately after gates if authorized; never blanket-stage untracked files. Migration/head stays **`0010`**; no `alembic/` or `migrations/` path is editable.

## Verified corrections and pins checked in source at this subject

- **`find_active_exact` cite (SPEC cosmetic):** actual `storage/repositories/belief_repo.py:233-258` (not `:208-234`). It is V2B write dedup and untouched; only its line cite is corrected here.
- **Belief FTS mapping defect is real and must be fixed while rewriting:** `BeliefRepository.search` currently selects `beliefs.source_ids, beliefs.tags` raw (JSON strings) and calls `Belief(**row)`. Pydantic rejects `source_ids='[]'`/`tags='[]'` with `ValidationError`; the existing `except ValidationError` then silently falls back to LIKE. Thus current proposition search never exercises FTS rows. V2C's FTS rewrite MUST build `Belief` by JSON-decoding `source_ids`/`tags` (and popping `owner`/`creator_kind`) as specified below; otherwise the required FTS/LIKE parity test cannot prove the FTS path.
- **Belief tag contract:** `_apply_filters` (`belief_repo.py:259-284`, called at `:180-181`) uses `tag_set.intersection(b.tags)` = **any requested tag is an exact member** (OR across requested tags, exact JSON value). The LIKE fallback at `:209-212` currently appends one `cast(tags,String).like("%tag%")` per tag and ANDs them — a pre-existing inconsistency (substring, AND). V2C makes both FTS and LIKE use exact JSON membership with any-match OR via `json_each`, matching `_apply_filters` and SPEC `OR/intersection semantics`; this intentionally corrects the LIKE-only substring/AND mismatch. If exact membership cannot be expressed without a schema change, STOP (do not fall back to substring).
- **SQLite JSON1 probe (scratch, system Python 3.14.9/SQLite 3.53.1):** `EXISTS (SELECT 1 FROM json_each(beliefs.tags) AS belief_tag WHERE belief_tag.value IN (:tag0, ...))` compiled through SQLAlchemy `text()` in FTS and `select(BeliefORM).where(text(...))` in LIKE, returned exact memberships; scoped FTS query with owner/creator filters returned common+own only. Use this expression verbatim; no schema/column addition.
- **Fact predicate is the single V1 predicate** (`storage/repositories/fact_repo.py:62-72,77-78,310-313`): `(creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:owner_scope)`. Reuse exact text/ORM form in decisions, beliefs, likes, resolver, and FTS; no `owner='all'` sentinel and never `creator_kind='unclassified'` in the default scope.
- **V1 search SQL parameter pins:** `tests/test_v1_owner_identity.py::_check_search_before_cutoff` (1467-1591) pins MATCH bind positions (`params[7:9] == (source,)*2`, `params[13:17] == (state,)*4`, limit last), `facts.owner = ?`/`facts.owner IS NULL`/`facts.creator_kind` in scoped WHERE, absence in unscoped; unifying the FTS projection must not add/remove binds or move the scoped predicate. The proposed `_scoped_fts_sql` change below preserves all of them.
- **Public-schema pins:** `contracts/{search,get_context,get_belief,common}.schema.json`; `tests/test_runtime_baseline.py:141-186` helpers; `tests/test_mcp_contract_parity.py:299-311` consumes those helpers (do not edit that file); `tests/test_retrieval_filter.py:243-248` checks only `include_inactive`; `tests/test_v1_owner_identity.py::_contract` (`:411-427`). FastMCP's generated boolean property shape (from fixture/tests) is `{"default": false, "title": "All Owners", "type": "boolean"}`; tool **function docstrings must stay byte-identical** because `description` is snapshot-compared.
- **C07 pin conflict (recorded, not edited):** `tests/test_application_retrieval.py:428` asserts `fields(SearchCommand)` is exactly the five existing names. The module is env-gated at import (`C07_SUBJECT`, `C07_ORACLE`, `C07_SCRATCH`; lines 16-20) and PLAN gate (b) records its absence as skipped/`EVIDENCE_GAP`. V2C appends `caller_identity`/`all_owners` per SPEC; the file is outside the 18-path allowlist and is **not** edited. If a C07 capsule is ever supplied, that exact-fields assertion is a known pre-existing-oracle re-baseline requirement (STOP/amend; do not edit it inside V2C). `tests/test_application_beliefs.py` is likewise C08 env-gated.
- **Environment evidence caveat:** the active shell interpreter currently reports `mcp 2.3.0` (`ModuleNotFoundError: mcp.server.fastmcp`); V1 uses `mcp==1.30.0` (`test_v1_owner_identity.py` asserts it). Use the authorized V1/C00-compatible interpreter/clean capsule for parity/runtime/V1 gates; if unavailable, record `EVIDENCE_GAP`/`BLOCKED`, never PASS or synthesize the baseline.
- **Existing tests expected unchanged by design:** `tests/test_get_context.py` fixtures are owner NULL and decision-dedup fixtures still collapse by `(owner,key)`; `tests/gateway/test_context_equivalence.py` no-identity direct/service/HTTP equality remains; `tests/test_retrieval_filter.py` no-identity search rows remain metadata-free; `tests/test_application_memory.py:700-709` checks `learn` `params[:9]` only (unchanged); `tests/test_settings.py` defaults unchanged (no Settings fields added).

## Exact editable paths and boundaries (18; zero slack)

1. `src/memory_server/transports/mcp_stdio.py`  2. `src/memory_server/application/contracts.py`  3. `src/memory_server/application/retrieval_service.py`  4. `src/memory_server/application/retrieval_candidates.py`  5. `src/memory_server/api/get_context.py`  6. `src/memory_server/api/search.py`  7. `src/memory_server/api/retrieval_filter.py`  8. `src/memory_server/providers/sqlite_provider.py`  9. `storage/repositories/fact_repo.py`  10. `storage/repositories/decision_repo.py`  11. `storage/repositories/belief_repo.py`  12. `tests/test_v2c_owner_retrieval.py` (**new**)  13. `tests/test_v1_owner_identity.py` (**only `_contract` narrowing + identified-search row metadata assertion**)  14. `tests/test_runtime_baseline.py` (**only expected-current helpers**)  15. `contracts/search.schema.json`  16. `contracts/get_context.schema.json`  17. `contracts/get_belief.schema.json`  18. `contracts/common.schema.json`.

All other product/test paths are read-only: especially `src/memory_server/application/belief_service.py` (byte-pinned to `646b87f` by `tests/gateway/test_http_beliefs.py::test_native_belief_observable_parity`), `src/memory_server/application/gateway_retrieval.py`, gateway DTO/routes, plugin `src/memory_server/plugins/hermes/provider.py`, `storage/models/*`, `storage/repositories/*` other than 9-11, `src/memory_server/api/reflect.py`, `profile_migration.py`, all migrations/alembic versions, `tests/test_get_context.py`, `tests/gateway/test_context_equivalence.py`, `tests/test_retrieval_filter.py`, `tests/test_application_retrieval.py`, `tests/test_application_beliefs.py`, `tests/test_mcp_contract_parity.py`, `tests/fixtures/runtime_contracts.json`, `tests/test_belief_repo.py`, `tests/test_cmms_series_review_gates.py`, skills, runtime config, and `/home/shtorm/memory-server-dev`. No dependency additions, no live CMMS data, no push/deploy.

## 1. Contract JSON exact deltas (paths 15-18)

Add to `input.properties` (same object; keep existing `required` arrays unchanged and `additionalProperties:false` unchanged; order in file irrelevant to property-name inventories):

```json
      "all_owners": {
        "type": "boolean",
        "description": "Return rows from every owner partition (explicit all-owners read); default false",
        "default": false
      }
```

Insert once in `contracts/search.schema.json` (after `include_inactive`), once in `contracts/get_context.schema.json` (after `max_results`), once in `contracts/get_belief.schema.json` (after `limit`). Do not add it to the `query` output object of `get_belief` and do not change tool names/descriptions/versions.

In `contracts/common.schema.json`, add optional properties to `definitions.fact_response.properties` and `definitions.belief_response.properties` (not to either `required` array):

```json
        "owner": {
          "type": ["string", "null"],
          "description": "Raw owner partition when a read is identified or all_owners; null for legacy common rows"
        },
        "creator_kind": {
          "type": "string",
          "enum": ["unclassified", "legacy_label", "known_identity"],
          "description": "Ownership classification of the row"
        }
```

`get_context` decision output is already `{"type": "object"}`; no decision definition is added. `tests/test_mcp_contract_parity.py::test_mcp_stdio_tool_inventory_and_schemas_match_c00` reads only property names through `expected_current_contract_inventory` (section 5), and `tests/test_runtime_baseline.py::_capture_contracts` skips `common.schema.json` because it has no `tool.name`; `files` lists remain unchanged.

## 2. Facts: `storage/repositories/fact_repo.py`

**FTS projection unification.** Replace the base `FTS5_SEARCH_SQL` select list (lines 41-45) with the owner/creator_kind columns appended (same text/order as the former scoped replacement, so bind order and V1 predicates do not move):

```python
FTS5_SEARCH_SQL = text("""
    SELECT facts.id, facts.subject, facts.predicate,
           facts.object, facts.confidence, facts.source, facts.creator,
           facts.created_at, facts.updated_at, facts.verification_status,
           facts.lifecycle_state, facts.version, facts.owner, facts.creator_kind
    FROM facts_fts
    JOIN facts ON facts_fts.rowid = facts.rowid
    WHERE facts_fts MATCH :query
      ...
```
Rest of the template (`:subject`, `:predicate`, `:object`, `:source`, confidence, lifecycle, `ORDER BY rank`, `LIMIT :limit`) byte-unchanged. `_CONTEXT_FTS5_SEARCH_SQL` line 69 unchanged.

Replace `_scoped_fts_sql` (lines 72-79) so it only inserts the predicate; **remove** the now-wrong column-list `.replace("facts.lifecycle_state, facts.version", ...)` to avoid duplicate selected columns:

```python
def _scoped_fts_sql(sql):
    return text(sql.text.replace(
        "ORDER BY rank",
        "AND ((facts.creator_kind = 'legacy_label' AND facts.owner IS NULL) "
        "OR (facts.creator_kind = 'known_identity' AND facts.owner = :owner_scope))\n    ORDER BY rank",
    ))
```

In `FactRepository.search` FTS row loop (lines 260-268), set attrs in **both** scoped and unscoped paths and do not pass owner keys to `Fact`:

```python
                    if rows:
                        facts = []
                        for row in rows:
                            data = dict(row)
                            owner = data.pop("owner")
                            creator_kind = data.pop("creator_kind")
                            fact = Fact(**data)
                            fact._owner = owner
                            fact._creator_kind = creator_kind
                            facts.append(fact)
                        return facts
```

Keep the scoped selection SQL/params block (lines 242-258) exactly: only when `owner_scope is not None` choose `_SCOPED_*` and set `params["owner_scope"]`; no-text and LIKE predicate (lines 309-313) unchanged. `FactORM.to_pydantic` already supplies `_owner`/`_creator_kind` on the LIKE/ORM path. Do not touch `find_existing`, non-active handling, `_check_fts5`, fallback classification, or `create/update`.

## 3. Decisions: `storage/repositories/decision_repo.py`

Change `DecisionRepository.search` (103-139) to add keyword-only owner/active predicates before the existing `order_by(...).limit(...)`:

```python
    async def search(
        self,
        context: Optional[str] = None,
        choice: Optional[str] = None,
        reason: Optional[str] = None,
        source: Optional[str] = None,
        creator: Optional[str] = None,
        text: Optional[str] = None,
        limit: int = 50,
        *,
        owner_scope: str | None = None,
        active_only: bool = False,
    ) -> list[Decision]:
        stmt = select(DecisionORM)
        ... existing context/choice/reason/source/creator/text filters unchanged ...
        if owner_scope is not None:
            stmt = stmt.where(
                ((DecisionORM.creator_kind == "legacy_label") & DecisionORM.owner.is_(None))
                | ((DecisionORM.creator_kind == "known_identity") & (DecisionORM.owner == owner_scope))
            )
        if active_only:
            stmt = stmt.where(DecisionORM.lifecycle_state.in_(ACTIVE_LIFECYCLE_STATES))
        stmt = stmt.order_by(
            DecisionORM.created_at.desc(), DecisionORM.id.desc()
        ).limit(limit)
        result = await self._session.execute(stmt)
        return [row.to_pydantic() for row in result.scalars().all()]
```

`ACTIVE_LIFECYCLE_STATES` is already imported (line 10). `find_existing` and CRUD untouched. Owner/active predicates are SQL before `ORDER BY/LIMIT`; no Python post-filter is added.

## 4. Beliefs: `storage/repositories/belief_repo.py`

Imports: add `import json`; delete `cast` from the SQLAlchemy import and delete `from sqlalchemy.types import String` (both used only by old LIKE tag code). Keep `exists`, `select`, `text`, `ValidationError`, fallback markers/classes.

Replace module `FTS5_SEARCH_SQL` (42-55) with full row columns incl. `owner, creator_kind` and nullable SQL filters for all previously post-limit filters except tags (tags are dynamic):

```python
_FTS5_COLUMNS = (
    "beliefs.id, beliefs.proposition, beliefs.confidence, beliefs.source, "
    "beliefs.creator, beliefs.source_ids, beliefs.tags, beliefs.created_at, "
    "beliefs.updated_at, beliefs.last_reinforced_at, beliefs.version, "
    "beliefs.verification_status, beliefs.lifecycle_state, beliefs.owner, "
    "beliefs.creator_kind"
)

FTS5_SEARCH_SQL = text(f"""
    SELECT {_FTS5_COLUMNS}
    FROM beliefs_fts
    JOIN beliefs ON beliefs_fts.rowid = beliefs.rowid
    WHERE beliefs_fts MATCH :query
      AND (:source_id IS NULL OR EXISTS
           (SELECT 1 FROM evidence WHERE evidence.belief_id = beliefs.id
            AND evidence.source_id = :source_id))
      AND (:owner_scope IS NULL OR ((beliefs.creator_kind = 'legacy_label' AND beliefs.owner IS NULL)
           OR (beliefs.creator_kind = 'known_identity' AND beliefs.owner = :owner_scope)))
      AND (:lifecycle_state IS NULL OR beliefs.lifecycle_state = :lifecycle_state)
      AND (:min_confidence IS NULL OR beliefs.confidence >= :min_confidence)
      AND (:source IS NULL OR beliefs.source = :source)
      AND (:creator IS NULL OR beliefs.creator = :creator)
    ORDER BY rank
    LIMIT :limit
""")
```

Add module helpers:

```python
def _fts5_search_statement(tags: Optional[list[str]]):
    """Return the FTS statement with exact any-of JSON tag membership pushed into SQL."""
    params: dict[str, str] = {}
    statement = FTS5_SEARCH_SQL.text
    if tags:
        params = {f"tag{index}": tag for index, tag in enumerate(dict.fromkeys(tags))}
        binds = ", ".join(f":{name}" for name in params)
        statement = statement.replace(
            "ORDER BY rank",
            "AND EXISTS (SELECT 1 FROM json_each(beliefs.tags) AS belief_tag "
            f"WHERE belief_tag.value IN ({binds}))\n    ORDER BY rank",
        )
    return text(statement), params


def _fts_belief(row) -> Belief:
    values = dict(row)
    for key in ("source_ids", "tags"):
        if isinstance(values.get(key), str):
            values[key] = json.loads(values[key])
    owner = values.pop("owner")
    creator_kind = values.pop("creator_kind")
    belief = Belief(**values)
    belief._owner = owner
    belief._creator_kind = creator_kind
    return belief
```

`search` signature appends keyword-only `owner_scope: str | None = None` after `limit`. FTS branch (lines 168-201) becomes: call `sql, tag_params = _fts5_search_statement(tags)`; `await self._session.execute(sql, {"query": fts5_q, "limit": limit, "source_id": source_id, "owner_scope": owner_scope, "lifecycle_state": lifecycle_state, "min_confidence": min_confidence, "source": source, "creator": creator, **tag_params})`; if rows, `return [self._fts_belief(row) for row in rows]`; keep the two existing `except` blocks (`_FTS_FALLBACK_ERRORS` narrow test; `ValidationError` fallback) unchanged.

LIKE fallback (lines 204-231) replaces its condition list with direct SQLAlchemy where clauses in this order, all before `ORDER BY beliefs.created_at DESC` / `LIMIT`: `proposition.like(f"%{proposition}%")` (unchanged raw `%` semantics); if `tags` truthy, `stmt = stmt.where(text("EXISTS (SELECT 1 FROM json_each(beliefs.tags) AS belief_tag WHERE belief_tag.value IN (" + binds + ")"))` and pass the same `tagN` params; `BeliefORM.lifecycle_state == lifecycle_state`; `BeliefORM.confidence >= min_confidence`; `BeliefORM.source == source`; `BeliefORM.creator == creator`; existing `exists().where(EvidenceORM.belief_id == BeliefORM.id, EvidenceORM.source_id == source_id)`; owner predicate exactly:

```python
        if owner_scope is not None:
            stmt = stmt.where(
                ((BeliefORM.creator_kind == "legacy_label") & BeliefORM.owner.is_(None))
                | ((BeliefORM.creator_kind == "known_identity") & (BeliefORM.owner == owner_scope))
            )
```

Then `stmt = stmt.order_by(BeliefORM.created_at.desc())`; `if limit > 0: stmt = stmt.limit(limit)`; `result = await self._session.execute(stmt, params)`; return `[row.to_pydantic() for row in result.scalars().all()]`. Remove the now-unused `_apply_filters` method (259-284); do not call it. Preserve `find_active_exact` lines 233-258 byte-identical and all CRUD. `limit=0` keeps unlimited LIKE semantics (`if limit > 0`), matching current `limit=0` ingestion/reflect calls; FTS retains `LIMIT :limit` as before.

## 5. Provider: `src/memory_server/providers/sqlite_provider.py`

**Signatures/forwarding.** `search_decisions` (1190-1203) appends keyword-only `owner_scope: str | None = None, active_only: bool = False` and forwards both to `repo.search(...)`. `search_beliefs` (1457-1485) appends keyword-only `owner_scope: str | None = None` after `include_inactive` and forwards `owner_scope=owner_scope` to `repo.search(...)`; keep effective-state logic unchanged. `search_facts` already has keyword-only `owner_scope` (1117-1148); unchanged. Do not change `_record` (391-401): it continues popping `owner`/`creator_kind` for gateway memory rows.

**Resolver.** `FactRow` (58-64) appends `owner: str | None = None` and `creator_kind: str | None = None` after `created_at`. `resolve_fact_rows` (585-651) signature appends keyword-only `owner_scope: str | None = None`; validation adds `or (owner_scope is not None and (type(owner_scope) is not str or not owner_scope))` to the existing `if` and keeps `ValueError("invalid resolver input")`. `columns = "id, subject, predicate, object, lifecycle_state, confidence, created_at, owner, creator_kind"`. Define local:

```python
        def owner_predicate(prefix: str = "") -> str:
            if owner_scope is None:
                return ""
            return (
                f" AND (({prefix}creator_kind = 'legacy_label' AND {prefix}owner IS NULL) "
                f"OR ({prefix}creator_kind = 'known_identity' AND {prefix}owner = :owner_scope))"
            )
```

- Active indexed branch: keep `FROM facts INDEXED BY uq_facts_spo_active` and `dedup_key IN ({binds})`; append `{owner_predicate()}` before `ORDER BY created_at DESC, id ASC`; add `params["owner_scope"] = owner_scope` only when not None. No-scope SQL remains byte-identical in WHERE/ORDER (only the select list gains owner/creator_kind from `columns`; `EXPLAIN` still `SEARCH facts USING INDEX uq_facts_spo_active`, no `SCAN facts`; verified in scratch).
- Active non-indexed branch `a`: `a = f"SELECT {columns} FROM facts WHERE ({terms('')}) AND lifecycle_state IN {active}{owner_predicate()}"`; add owner_scope to params when not None; keep `ORDER BY created_at DESC, id ASC`.
- Inactive `ROW_NUMBER` branch `b`: inner select list includes `f.owner, f.creator_kind` before `ROW_NUMBER() ... AS rn`; inner WHERE appends `f"{owner_predicate('f.')}"` after `f.lifecycle_state NOT IN {active}`; outer `SELECT {columns} FROM (...) WHERE rn <= :k ORDER BY created_at DESC, id ASC`; pass `owner_scope` in the same params mapping. This filters peer/unclassified inactive rows before `rn <= :k`.
- `_resolver_row` adds `owner=row["owner"], creator_kind=row["creator_kind"]`; all existing sort/tuple ordering and validation preserved.

## 6. Secondary lane forwarding: `retrieval_candidates.py`, `api/get_context.py`

`application/retrieval_candidates.py`: `_resolve_rows` (38) adds keyword-only `owner_scope: str | None = None`; both `provider.resolve_fact_rows(...)` calls pass `owner_scope=owner_scope` (keep `active_indexed` arg in the first). `resolve_semantic` (66-76) and `resolve_graph` (112-122) add keyword-only `owner_scope: str | None = None` after `active_indexed`, and pass `owner_scope=owner_scope` to `_resolve_rows`. `hydrate_candidates` and `_FIELDS` unchanged.

`api/get_context._canonical_facts` (58) adds keyword-only `owner_scope: str | None = None`; both `resolve_semantic`/`resolve_graph` calls pass `owner_scope=owner_scope`. It constructs returned facts as:

```python
    def canonical(ident):
        if ident in lexical:
            return lexical[ident]
        fact = Fact.model_validate(records[ident].memory)
        row = expected.get(ident)
        if row is not None:
            fact._owner = getattr(row, "owner", getattr(row, "_owner", None))
            fact._creator_kind = getattr(row, "creator_kind", getattr(row, "_creator_kind", None))
        return fact
    return [canonical(result.metadata["id"]) for result in ranked]
```

This gives semantic/graph-only facts owner metadata from the scoped `FactRow` without touching `_record`/gateway DTOs.

## 7. Shared response helper: `src/memory_server/api/retrieval_filter.py`

Add (after imports, alongside existing filter helpers):

```python
def response_row(model: Any, *, include_owner: bool) -> dict[str, Any]:
    """Serialize a read model; expose the owner partition only for scoped/all-owners reads."""
    item = model.model_dump(mode="json")
    if include_owner:
        item["owner"] = getattr(model, "_owner", None)
        item["creator_kind"] = getattr(model, "_creator_kind", None)
    return item
```

No model fields are added (`models/{fact,decision,belief}.py` untouched). Callers below compute `include_owner = owner_scope is not None or all_owners` (or `identity is not None or all_owners` at the tool).

## 8. Direct search: `api/search.py`, `RetrievalService`, contracts

`api/search.py` import `response_row`; signature becomes:

```python
async def search(
    provider: SQLiteProvider,
    query: str = "",
    subject: Optional[str] = None,
    predicate: Optional[str] = None,
    limit: int | None = None,
    include_inactive: bool = False,
    *,
    owner_scope: str | None = None,
    all_owners: bool = False,
) -> dict:
```

At top (before settings/limit resolution) add `if all_owners and owner_scope is not None: raise ValueError("E_VALIDATION")`. Pass `owner_scope=None if all_owners else owner_scope` to `provider.search_facts`. In the row loop: `include_owner = all_owners or owner_scope is not None`; `item = response_row(fact, include_owner=include_owner)`; keep `superseded_by` assignment and envelope exactly. No-identity (`None, False`) calls produce byte-identical dicts (helper returns plain `model_dump`).

`application/contracts.py` (after `SearchCommand`/`ContextCommand`, before `SemanticSearchCommand`) appends (keep frozen slots; existing positional order first):

```python
@dataclass(frozen=True, slots=True)
class SearchCommand:
    query: str = ""
    subject: str | None = None
    predicate: str | None = None
    limit: int | None = None
    include_inactive: bool = False
    caller_identity: DirectCallerIdentity | None = None
    all_owners: bool = False


@dataclass(frozen=True, slots=True)
class ContextCommand:
    task: str
    subject: str | None = None
    max_results: int | None = None
    include_inactive: bool = False
    caller_identity: DirectCallerIdentity | None = None
    all_owners: bool = False
```

`DirectCallerIdentity` already precedes both; `GetBeliefCommand`/`SetBeliefCommand` unchanged. `application/retrieval_service.py` `search` (84-93) and `get_context` (95-106) derive:

```python
        identity = command.caller_identity
        owner_scope = (
            identity.canonical if identity is not None and not command.all_owners else None
        )
```

and call `search(..., owner_scope=owner_scope, all_owners=command.all_owners)` / `get_context(..., owner_scope=owner_scope, all_owners=command.all_owners)` respectively (keep existing arguments/order; only append these two keywords). Positional construction `SearchCommand(query, subject, predicate, limit, inactive)` in C07 stays syntactically valid; the exact-fields C07 pin caveat is recorded above.

## 9. `get_context`: `api/get_context.py`

Signature adds keyword-only after `context_sources`: `owner_scope: str | None = None, all_owners: bool = False`. Add `if all_owners and owner_scope is not None: raise ValueError("E_VALIDATION")`; `scope = None if all_owners else owner_scope`.

`_lexical(repo, task, subject, *, limit, include_inactive, active_intent, owner_scope=None)` adds `"owner_scope": owner_scope` to its `filters` dict (so all three `repo.search` calls, including word lanes, are scoped in SQL before limits). `_legacy_reads(..., include_inactive, *, owner_scope=None)` passes `owner_scope` to `provider.search_facts` (both calls) only when non-None (`fact_scope = {"owner_scope": owner_scope} if owner_scope is not None else {}`), and to `provider.search_decisions(text=..., limit=decision_limit, owner_scope=owner_scope, active_only=not include_inactive)` (the SQLiteProvider signature in section 5; `RecorderProvider` in `test_settings` accepts `**kwargs`; keep `active_only` so legacy inactive rows cannot crowd; if a legacy provider lacks these keywords that is a STOP, not silent omission). `get_context` passes `owner_scope=scope` to `_legacy_reads`, `_lexical`, and `_canonical_facts`; decision search becomes `decision_repo.search(text=task or None, limit=decision_limit, owner_scope=scope, active_only=not include_inactive)`. Keep `decision_limit`, `BEGIN`, session/`session.begin` custody, settings resolution, and `active_intent` unchanged.

`_package(facts, decisions, max_results, include_inactive, *, include_owner=False)` keeps active defense and sort priority/best-first/tie-break, changes dedup key to include owner partition:

```python
    seen: dict[tuple[str | None, str, str], Decision] = {}
    for d in decisions:
        seen.setdefault((getattr(d, "_owner", None), *decision_dedup_key(d.context, d.choice)), d)
    decisions = list(seen.values())[:max_results]
```

and returns `{"facts": [response_row(f, include_owner=include_owner) for f in facts[:max_results]], "decisions": [response_row(d, include_owner=include_owner) for d in decisions], "total": len(facts) + len(decisions)}`. Call from `get_context` uses `include_owner=all_owners or owner_scope is not None`. No-identity (`False, None`) keeps existing key set/row values exactly (owner-null fixture outputs remain identical).

## 10. Direct MCP wrappers: `transports/mcp_stdio.py`

Import `response_row` in the existing `from memory_server.api.retrieval_filter import (...)` list. **Do not edit any tool docstring text** (description snapshots compare byte-for-byte). Add only trailing defaulted parameters and identity reads:

- `search_tool` (609-638) signature appends `all_owners: bool = False` after `include_inactive`; in body compute `identity = _request_identity.get()`; `owner_scope = identity.canonical if identity is not None and not all_owners else None`; call `search_fn(..., owner_scope=owner_scope, all_owners=all_owners)`.
- `get_context_tool` (642-662) signature appends `all_owners: bool = False` after `max_results`; call `app.retrieval.get_context(ContextCommand(task=task, subject=subject or None, max_results=max_results, caller_identity=_request_identity.get(), all_owners=all_owners))`.
- `get_belief_tool` (1126-1175) signature appends `all_owners: bool = False` after `limit`; body computes `identity = _request_identity.get()`, `owner_scope = identity.canonical if identity is not None and not all_owners else None`; passes `owner_scope=owner_scope` to `provider.search_beliefs(...)` (after `limit=min(limit, 100)`); serializes `"beliefs": [response_row(b, include_owner=identity is not None or all_owners) for b in results]`; leaves `"total"` and `"query"` dict exactly as today (do not add `all_owners` into `query`).
- `remember_tool`/`learn_tool`/`set_belief_tool` and `_DirectMCP.call_tool`/`_request_identity`/`run` untouched (write responses keep no owner metadata; identity remains process-local, never from arguments). No plugin/native schema/handler edits; native/plugin calls have no `_request_identity` and stay no-identity legacy.

## 11. Pin edits in `tests/test_runtime_baseline.py` and `tests/test_v1_owner_identity.py`

`tests/test_runtime_baseline.py` `expected_current_mcp_tools` (141-160): add `all_owners = {"default": False, "title": "All Owners", "type": "boolean"}`; extend `additions` to `"search": {"include_inactive": include_inactive.copy(), "all_owners": all_owners.copy()}`, `"get_context": {"all_owners": all_owners.copy()}`, `"get_belief": {"all_owners": all_owners.copy()}`; keep existing invalidate/route/semantic_search additions and all assertions. `expected_current_contract_inventory` (173-185): after the existing `include_inactive` loop add:

```python
    for name in ("search", "get_context", "get_belief"):
        assert "all_owners" not in tools[name]
        tools[name] = sorted([*tools[name], "all_owners"])
```

Do not touch `expected_current_mcp_entry`, fixture JSON, `FIXTURE_SHA256`, or any other test file.

`tests/test_v1_owner_identity.py::_contract` (411-427) narrow exactly: remove `"all_owners"` from the forbidden `names` set; add only this allowance/validation for the three tools and forbid it everywhere else (keep all other forbidden names):

```python
_ALL_OWNERS_TOOLS = {"search", "get_context", "get_belief"}


def _contract(init, listing):
    tools = []
    for tool in listing.tools:
        schema = tool.inputSchema
        Draft202012Validator.check_schema(schema)
        names = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
        _require(not names.intersection(schema.get("properties", {})), ("identity schema", tool.name))
        properties = schema.get("properties", {})
        if tool.name in _ALL_OWNERS_TOOLS:
            if "all_owners" in properties:
                _require(
                    properties["all_owners"] == {"default": False, "title": "All Owners", "type": "boolean"},
                    ("all_owners schema", tool.name),
                )
                schema = {**schema, "properties": {k: v for k, v in properties.items() if k != "all_owners"}}
        else:
            _require("all_owners" not in properties, ("identity schema", tool.name))
        tools.append({"name": tool.name, "schema": schema, "sha256": _digest(schema)})
    _require(tuple(tool["name"] for tool in tools) == EXPECTED_TOOLS, "ordered live registry")
    return {"initialize": _dump(init), "tools": tools}
```

This strips only the allowed property before hashing/comparison, so candidate contract output equals `/inputs/base-wire-contract.json`; absence on BASE remains tolerated. In `test_identified_remember_sqlite_search` (1357-1464), keep the write response assertion `assert {"owner", "creator_kind"}.isdisjoint(fact)` and replace only the search rows assertion at ~1402 with:

```python
            for row in rows:
                if row["id"] == "common":
                    assert (row["owner"], row["creator_kind"]) == (None, "legacy_label")
                else:
                    assert (row["owner"], row["creator_kind"]) == (
                        f"direct:{client}", "known_identity"
                    )
```

Leave `_check_search_before_cutoff`, `_check_remember_transaction`, `_check_sqlite_omission_matrix`, migration nodes, and all other V1 assertions unchanged.

## 12. New file `tests/test_v2c_owner_retrieval.py` — six required nodes (synthetic `tmp_path` DBs only)

Use `SQLiteProvider(f"sqlite+aiosqlite:///{tmp_path / name}")`, `await provider.initialize()` (creates current schema/FTS/triggers; head stays `0010`; no live data), close providers in `finally`. Helpers: `_provider(tmp_path, name="memory.db")`; `_with_owner(model, owner, kind)` setting `model._owner`/`_creator_kind` before `create_fact`/`create_decision`/`create_belief`; `_capture(provider)` installing `event.listen(provider.engine.sync_engine, "before_cursor_execute", fn)` returning statements/params and removing in finally; `_rows_for(provider, table)` raw readback for owner/creator_kind. Corpus patterns must use distinct SPOs/dedup keys where the partitioned unique indexes forbid owner-null duplicates (common legacy and unclassified owner-null share the `owner IS NULL` unique partition for same dedup key); when a test explicitly needs same-triple/same-key duplicates, `DROP INDEX IF EXISTS` the relevant **test** unique index on the disposable DB (never product schema) while keeping lookup indexes. Assert `owner_scope is None` never appears as a bound scope value; assert emitted SQL, not Python post-filtering, wherever SQL ordering is specified.

- **`test_v2c_search_default_scope_all_owners_and_metadata`** — Seed `common` (owner `None`, kind `legacy_label`, high rank), `own-a` (`direct:desk-a`, `known_identity`), `own-b` (`direct:desk-b`, `known_identity`), `unclassified` (`None`, `unclassified`, distinct dedup key/subject); give peer/unclassified higher text rank/repetition than own/common so a scope-less LIMIT would fill with them. Call `api.search.search(provider, query=..., limit=2, owner_scope="direct:desk-a")`; assert ids exactly `{common, own-a}` and metadata `(None, "legacy_label")` / `("direct:desk-a", "known_identity")`; capture FTS SQL: `facts.owner = ?`, `facts.owner IS NULL`, `facts.creator_kind` in WHERE, `ORDER BY rank`/`LIMIT` after predicate, scope bind present. Then `DROP TABLE facts_fts` (disposable) and repeat via LIKE path: same ids/metadata, SQL has owner predicates before `ORDER BY`/`LIMIT`. Unscoped control `search(provider, query=...)` (no owner_scope/all_owners): all four rows visible, every row lacks `owner`/`creator_kind`. `search(provider, query=..., all_owners=True)`: all four incl. unclassified with metadata, `owner=None` for null rows. Assert `search(provider, ..., owner_scope="direct:desk-a", all_owners=True)` raises `ValueError("E_VALIDATION")`. Optionally assert provider.search_facts direct scoped/unscoped parity for metadata attrs.

- **`test_v2c_get_context_owner_scope_facts_decisions_and_partitioned_dedup`** — Disposable provider; drop both decision unique indexes (`uq_decisions_context_dedup_active`, `uq_decisions_owner_context_dedup_active`) in the test fixture; seed facts common/A/B/unclassified (distinct dedup keys where needed) and decisions all with `context="v2cdecision"`, same normalized choice/reason key: `c-best` (owner None, legacy_label, conf 0.9), `c-dup` (owner None, legacy_label, conf 0.5), `a-best` (`direct:desk-a`, known_identity, 0.8), `a-dup` (`direct:desk-a`, known_identity, 0.4), `b-best` (`direct:desk-b`, known_identity, 0.95), plus 10 newer peer decisions owned by `direct:desk-b` (known_identity) with distinct choices to exceed `decision_limit = max_results * overfetch` (use `max_results=2`, default overfetch 4 ⇒ limit 8); peer rows must use the same `v2cdecision` context token so an unscoped LIMIT would otherwise fill with them. Call `get_context(provider, task="v2cdecision", max_results=2, owner_scope="direct:desk-a")`; assert fact ids in scope, fact metadata correct, decision ids exactly `{c-best, a-best}` (peer/b-distractors excluded by SQL, same-partition duplicates collapsed best-first, owner-public partition distinct), decision metadata correct. Assert captured decision SQL contains `decisions.owner = ?`, `decisions.owner IS NULL`, `decisions.lifecycle_state IN (...)` in WHERE before `ORDER BY`/`LIMIT`; fact SQL has scoped owner predicate. Assert `get_context(..., include_inactive=False)` excludes archived own decision while `include_inactive=True` includes it; assert `get_context(..., all_owners=True)` returns common/A/B decisions with metadata; assert `get_context(..., owner_scope="x", all_owners=True)` raises `ValueError("E_VALIDATION")`.

- **`test_v2c_get_context_secondary_lanes_filtered_before_limit`** — Seed same-triple active facts common, own-a, peer-b, and (after dropping the two unique fact owner indexes in the disposable fixture) unclassified owner-null same triple; seed same-triple archived own-a and archived peer-b. Call `provider.resolve_fact_rows(session, ((subject,predicate,object),), include_inactive=False, active_indexed=True, owner_scope="direct:desk-a")`: returned ids exactly `{common, own-a}`, statement contains the owner predicate before `ORDER BY/LIMIT`; `owner_scope=None` returns all active rows and its SQL has no `owner = ?` predicate; run `EXPLAIN QUERY PLAN` on the no-scope statement and assert `"SEARCH facts USING INDEX uq_facts_spo_active"` present and no `"SCAN facts"` (same SQL shape as `tests/test_get_context.py:475-480`). Repeat with `active_indexed=False` active branch and with `include_inactive=True` (inactive `ROW_NUMBER` branch): scoped returns only common/own rows; archived peer excluded and inner SQL has `f.owner`/`f.creator_kind` predicate before `rn <= :k`. Import `SourceOutcome` from `memory_server.router.embedding_router`, `GraphOutcome` from `memory_server.application.graph_service`, `deterministic_vector_id` from `memory_server.projection_rebuild`, `DirectCallerIdentity`/commands from `memory_server.application.contracts`. Build `SourceOutcome("ok", (point(own_id, 1.0), point(peer_id, 0.99), point(unclassified_id, 0.98)), None)` and `GraphOutcome("ok", (relations for peer/unclassified/own triples), None)` where `point(fact_id, score)` uses `deterministic_vector_id("fact", fact_id)` and payload triple, and relations are dicts `{source_name: subject, relation: predicate, target_name: object}`; define `async def sources(task, limit): return semantic, graph`; call `get_context(provider, task="v2cneedle", max_results=2, owner_scope="direct:desk-a", context_sources=sources)`; assert only in-scope fact ids returned (peer/unclassified higher-scored candidates excluded at SQL resolution), returned own fact carries `(direct:desk-a, known_identity)`, and `_canonical_facts` forwarded scope (verified by those exclusions).

- **`test_v2c_get_belief_fts_and_like_owner_scope_pre_limit`** — Seed beliefs via `create_belief` with explicit `_owner`/`_creator_kind`: common legacy (`None`, `legacy_label`, tags `["prod"]`, source `"src"`, creator `"common"`, conf 0.9), own-a (`direct:desk-a`, `known_identity`, tags `["prod"]`, source `"src"`, creator `"own"`, conf 0.8), own-a-othertag (`direct:desk-a`, tags `["production"]` — must NOT match tags `["prod"]`), own-b (`direct:desk-b`, tags `["prod"]`, higher text rank), unclassified (`None`, `unclassified`, tags `["prod"]`), own-a-archived (`lifecycle_state="archived"`), and evidence row for own-a with `source_id="ev-1"`; add enough peer/unclassified high-rank rows that a scope-less `LIMIT 1` would return them. Capture `provider.search_beliefs(proposition="v2cbelief", tags=["prod"], min_confidence=0.5, lifecycle_state="active", owner_scope="direct:desk-a", limit=1)`; assert result id is the highest-ranked eligible in-scope row (never peer/unclassified/archived/`production`-tagged), result `_owner="direct:desk-a"`, `_creator_kind="known_identity"`, and no `ValidationError` mapping fallback (e.g. caplog lacks "result mapping failed"). Assert FTS SQL has `beliefs.owner = ?`, `beliefs.owner IS NULL`, `beliefs.creator_kind`, `json_each(beliefs.tags)`, `beliefs.lifecycle_state = ?`, `beliefs.confidence >= ?`, `beliefs.source = ?`, `beliefs.creator = ?`, `evidence.source_id` as applicable, all in WHERE before `ORDER BY rank`/`LIMIT`. Then `DROP TABLE beliefs_fts` and repeat same query; assert same id/attrs and LIKE SQL has the same predicates before `ORDER BY beliefs.created_at DESC`/`LIMIT`. Also assert exact-membership tag semantics (query `tags=["prod"]` excludes tag `"production"` in both paths) and that `tags=None` / empty list imposes no tag clause; assert no-identity `provider.search_beliefs(proposition=..., limit=...)` returns peer/unclassified too (model objects, not response schema).

- **`test_v2c_retrieval_service_and_tool_identity_forwarding_schema`** — (a) `RetrievalService` forwarding: monkeypatch `memory_server.application.retrieval_service.search` and `.get_context` with async recorders returning empty envelopes; `svc = RetrievalService(object(), policy=RetrievalPolicy(50, 10, 4, 10, 0.0))`; call `svc.search(SearchCommand(query="q", caller_identity=DirectCallerIdentity("direct:desk-a")))`, with `all_owners=True`, and with `caller_identity=None`; assert recorded `owner_scope` is `"direct:desk-a"`, `None`, `None` respectively and `all_owners` matches; repeat for `ContextCommand(task="t", ...)`. Assert `fields(SearchCommand)` first five names unchanged and trailing defaults exist; same for `ContextCommand`; assert `GetBeliefCommand` fields unchanged. (b) Wrappers/schemas: patch `mcp_stdio._get_provider` to the disposable provider and `mcp_stdio._runtime_or_raise` to a fake with `runtime.admit/release_admitted` and `app.retrieval` (fake recorder for `get_context_tool`); assert `search_tool`/`get_context_tool`/`get_belief_tool` signatures have trailing `all_owners` default `False` and no `caller_identity`/`owner` params; set `_request_identity` to `DirectCallerIdentity("direct:desk-a")` and call each tool, resetting in finally; assert `get_context_tool` passes `ContextCommand.caller_identity.canonical == "direct:desk-a"` and `all_owners is False` (then `all_owners=True`), `search_tool`/`get_belief_tool` results have metadata and scoped rows, no-identity calls lack metadata; for `get_context_tool` also run once with `app.retrieval = RetrievalService(provider, policy=RetrievalPolicy(50, 10, 4, 10, 0.0))` under the same identity and assert returned `facts`/`decisions` rows carry owner metadata and exclude peer-only rows (then restore fake recorder); inspect `await mcp_stdio.mcp.list_tools()`: only `search`/`get_context`/`get_belief` have `properties.all_owners == {"default": False, "title": "All Owners", "type": "boolean"}`, no forbidden property names (`client_id`, `clientId`, `cmmsClientId`, `caller_identity`, `owner`) on any tool, and `all_owners` absent from all other tools.

- **`test_v2c_no_identity_legacy_visibility_and_shape`** — Seed facts/decisions/beliefs with common, own-a, own-b and unclassified rows (owner/kind set explicitly). With no identity (`caller_identity=None`, `owner_scope=None`, `all_owners=False`): `api.search.search(provider, query=...)` returns all owners' rows (old all-row visibility) with exact legacy key set (no `owner`/`creator_kind`; compare to `Fact(...).model_dump(mode="json")` keys); `get_context(provider, task=...)` facts/decisions rows have no `owner`/`creator_kind` and same keys as `Decision(...).model_dump(mode="json")`; `get_belief_tool` (patched provider/fake runtime, no identity) output belief rows have no `owner`/`creator_kind` and keep `total`/`query` shape; `RetrievalService.search/get_context` with no identity equals direct API output; `provider.read_fact_records(...)` memory dict still lacks `owner`/`creator_kind` (`SQLiteProvider._record` strip intact). Also assert owner metadata appears for the same fixtures only when identity or `all_owners=True`, never for subject/meta spoof arguments (identity is process-local).

**Runner, in order (after approval only).** Isolated environment: `HOME`, `TMPDIR`, `XDG_CACHE_HOME`, pytest `--basetemp` under an authorized scratch root (e.g. `/home/shtorm/.hermes/cache/scratch/v2c-run`); no live data roots/credentials; no installs; DB paths only under `tmp_path`; no push/deploy/commits. Record argv/cwd/exit/HEAD/tree/log hashes and changed-path/LOC/time audit; compare same-env BASE (`66e5d6b`) failures separately. Commands from `/home/shtorm/projects/cmms-owner-tags-candidate`:

```bash
python3 -m pytest -q tests/test_v2c_owner_retrieval.py
python3 -m pytest -q tests/test_get_context.py tests/gateway/test_context_equivalence.py tests/test_retrieval_filter.py tests/test_application_retrieval.py
python3 -m pytest -q tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/test_application_memory.py tests/test_provider_wiring.py tests/test_belief_tools.py tests/test_belief_repo.py tests/test_belief_provider.py tests/test_belief_integration.py tests/test_belief_bridge.py tests/test_application_beliefs.py tests/gateway/test_http_beliefs.py tests/test_v2_owner_fact_dedup.py tests/test_v2b_owner_decision_belief.py
python3 -m pytest -q tests/test_pr3_migration_graph.py tests/test_migration_decision_context.py tests/test_migration_decision_dedup.py tests/test_migration_fact_dedup.py
python3 -m pytest -q tests/test_v1_owner_identity.py   # clean capsule only; /inputs/base-wire-contract.json + /scratch/report/wire
python3 -m pytest -q tests/test_cmms_series_review_gates.py   # baseline comparison only; existing 2 f1 failures are BASE
```

Also run `tests/test_settings.py` (defaults pins; must stay green or same as BASE), `ruff check` on exact changed Python paths, `git diff --check`, and `gitleaks dir --no-banner --redact .` if the binary exists (absence = evidence gap, triage findings). `test_application_retrieval.py`/`test_application_beliefs.py` are C07/C08 env-gated: skip/`EVIDENCE_GAP`, never PASS; if a C07 capsule is supplied, record the exact-fields `SearchCommand` assertion as a known oracle re-baseline (do not edit that read-only file in V2C). V1 module requires `mcp==1.30.0` and the clean capsule; if absent record `EVIDENCE_GAP`/`BLOCKED`, never synthesize the oracle. `test_runtime_baseline.py`/`test_mcp_contract_parity.py` use the installed `memory-server`/C00 oracle and can be unavailable in the active `mcp 2.3.0` interpreter: record as evidence gap with BASE comparison, not PASS. Then independent cross-provider code review on frozen diff/HEAD; no push/merge/release/live CMMS.

**STOP** for: owner refusal of the public `all_owners` schema addition on exactly `search`/`get_context`/`get_belief`; any need to edit `belief_service.py`, gateway DTO/routes, plugin schemas/handlers, `storage/models/*`, `reflect`, migrations/alembic, `tests/fixtures/runtime_contracts.json`, or any read-only suite (notably `test_application_retrieval.py`, `test_get_context.py`, `test_context_equivalence.py`, `test_retrieval_filter.py`, `test_mcp_contract_parity.py`, `test_belief_repo.py`); migration/head change (`0010` must stay); an inability to express exact belief tag membership (JSON1 `json_each`), pre-limit lifecycle/confidence/source/creator/source_id filters, or owner predicate before LIMIT without schema change; forced resolver index plan regression (`SCAN facts` or missing `uq_facts_spo_active`) in the no-scope path; no-identity visibility/key-shape drift beyond the contracted owner-partition read path; V1 clean capsule or required C00/mcp-1.30 evidence unavailable (`EVIDENCE_GAP`, not PASS); cap/path/time breach; route change; or any scope ambiguity (including route/projection/gateway/native). Amend/re-review rather than widening silently.
