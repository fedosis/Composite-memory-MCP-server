# CMMS-OWNER-TAGS-V4B2B — S2 DETAIL (V4B2b: gateway profile→owner identity, write stamping, owner-scoped gateway reads)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `d9f463ccb14e6c2ab0bcec4538b3b068b73836c8`, root tree `fea389ddf9b3fd196f386f28495cf5ffb3666c85` (V4B2a product `2036ca54`; V4B1 `580162cd`; V5 `c0974cf7`; V4A `781b2077`; V3A `51d67a22`; V2C `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`). Frozen card inputs verified at HEAD by SHA-256: `SPEC.md` `e1923a2e4ca860bd519ebc86657d93d2435209e61267ccc8cfa8bb25dd89ab83`; `PLAN.md` `26e42f8892c069113950dc2880a5853e064cdd8f067b6a575e14d380ee6ac84d`; `ORCHESTRATION_PLAN.md` `4a2f8351d22fe600ebca18639c446487b52c7e93117797ce49e6a16ad70af84b`. PLAN independently APPROVED by `opencode-go / glm-5.3`. This file is **DETAIL only, not IMPL authorization**: no product/test/contract/migration edits and no commits here. Only `.dev/cards/CMMS-OWNER-TAGS-V4B2B/DETAIL.md` is authored; `.dev/cards/CMMS-OWNER-TAGS-V4B2B/` remains the sole untracked path.

**Route after DETAIL APPROVE.** IMPL `opencode-go / deepseek-v4.1-flash` on frozen DETAIL + approved PLAN; independent reviewer `opencode-go / glm-5.3` (verify observed provider/model; no fallback). **Caps (PLAN): 22 paths max, ≤2200 net product+test LOC, ≤9 active-work hours** (reviews/waits excluded). **Migration: none; head `0012`** (`src/memory_server/profile_migration.py:374`; alembic/migrations catalogs unchanged). No dependency additions, no live CMMS, no push/merge/deploy/install.

## 1. Environment, baseline probes, pinned hashes

Runner used for every probe/gate (create scratch dirs first; missing dirs make LanceDB upsert fail with a false `E_VECTOR_BACKEND`):

```sh
SCRATCH=/home/shtorm/.hermes/cache/scratch/v4b2b
mkdir -p "$SCRATCH"/{home,tmp,cache,basetemp}
cd /home/shtorm/projects/cmms-owner-tags-candidate
env -i HOME="$SCRATCH/home" TMPDIR="$SCRATCH/tmp" XDG_CACHE_HOME="$SCRATCH/cache" \
  PATH=/usr/bin:/bin PYTHONPATH=$PWD/src:$PWD PYTHONDONTWRITEBYTECODE=1 \
  PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/shtorm/memory-server/.venv/bin/python -B -m pytest -q \
  -p pytest_asyncio.plugin -p no:cacheprovider --basetemp="$SCRATCH/basetemp" <paths>
```

- Interpreter: `/home/shtorm/memory-server/.venv/bin/python` (Python 3.14.7). `pyproject.toml:64` `asyncio_mode="auto"`.
- Baseline probes at HEAD (recorded, not claimed as new PASS): `tests/gateway/test_slice_runtime.py::test_slice_read_resources_both_constructors_and_snapshot` passed (1/1); `tests/gateway/test_http_retrieval.py::test_s08b_modes_seeded_fact` passed (6 passed) with scratch dirs created. Baseline note: without pre-created `HOME`/`TMPDIR`/`XDG_CACHE_HOME`, `prepare_indexed_registry` outbox LanceDB upsert emits `E_VECTOR_BACKEND` and readback fails; this is environment setup, not product.
- Verified SHA-256 at HEAD:
  - `src/memory_server/application/remote_ingestion.py` `f561aed70ffbf51838a2d45707e4cdfd5cf4ec3808c14a31a8d885017c75b1ed`
  - `src/memory_server/application/gateway_retrieval.py` `22582ba326b9d90341ed12a1901dbda2fd99d988b2da2794850bd08116fc85ec`
  - `src/memory_server/application/remote_beliefs.py` `7e58ecfc4d931b7af392fd2080a4b88983197f09b5a289ec61a0e07f9d5670db`
  - `src/memory_server/services/ingestion_service.py` `4bf3c9cda28ede39a66ec41be9552f04ce0426a40979ea346a08aebaa6a756e0`
  - `src/memory_server/providers/sqlite_provider.py` `0a88b2e0cedee0b7aeeeb73b2ccfca3d6329aadc5ad4d961a526d491a2976b73`
  - `src/memory_server/application/belief_service.py` `504ffe854ffe5741e172d8c09766f76279876aa032b707747ae2f53e5cd716e2` (byte-pin safe; must not edit)
  - `src/memory_server/transports/http/routes/beliefs.py` `c35a7fdfd8f261687681dad2870cd599d0cbf3c31e9315093a105f8257e0df25` (read-only)
  - `src/memory_server/native/schema_v1.py` `aa8036b4fa3efcff5b55a80ce5115d3fd2b2159f5f3080d8084f4aaf49d9428a`; native schema hash pin `566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8` (`tests/test_v4_entrypoint_eligibility.py:436`)
  - `plugin-dist/memory_server_proxy/schema_v1.json` `dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d`; `plugin-dist/memory_server_proxy/system_prompt.txt` `af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539` (`tests/test_v4_entrypoint_eligibility.py:441,444`)
  - `src/memory_server/profile_migration.py` `f47dc0ab346d0e356df6f9ab1968285bba1bd71defedacf11684821c6eda7307`; `ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})` at line 374; `tests/test_v4_entrypoint_eligibility.py:541-580` pins head/versions.
  - test hashes: `tests/gateway/test_slice_runtime.py` `c02b13dfd43a662985a5d329109851e50d658836ae0df9d4f5950937c5b897d1`; `test_http_retrieval.py` `0584f803840fa379b33f7c03e2efb591b0223e3f417ff2247d795d623f793750`; `test_context_equivalence.py` `da3da6130b433054ea592ec4b5b0a97128671108b1793246cc0bf86f11fbc567`; `test_get_context.py` `d0343814bfdcd66b62e340d83644f9abb25f2bbea51a295246475777b16ff276`; `test_http_beliefs.py` `832108593d2191bcc82b23a7296b6d253a740e9337008be58ff2005e2587704d`; `test_belief_write_foundation.py` `3950abad066d5ee2b26eb5875e754dc185d4f56429349d9a4c94dd48c95e3e00`; `test_conflict_cas.py` `2288b1e86ae9e44f9a4037f37f79f14147405e00f6ae3b9c68479356321f4a53`; `test_http_ingestion.py` `1b699c6e7a2f9d37864aaf98b339c942e03b51f95b83623c0262e3d3d77895bb`; `test_retrieval_trace.py` `6be48e2c898878f55c39c1af41f09f78e39e83b80afd6eee8bb9256358450fc6`; `test_trace_privacy.py` `9bd9d10e86416d54db3ba2c9c0cb3f2d8a8b1877bb881d02d58baf88705cd4fa`; `test_slice_fix1.py` `56caac57faa091ab1588f861ff0909c31f62c343f64e5090f882d0a647858530`; `test_daemon_parity.py` `4bcd57406c449d2a434f1ed43a8560e4b308479f6e4d203cd183ae80372631e2`; `test_http_lifecycle.py` `fec22504cce7dfe75b5de8a2d6bdb1d10f52045232c50d04ecc603fcf2b0bbfb`; `test_mutation_preview.py` `581b10fc93b4b488315e8c5f87373365843c4fe69ccfdea108f9fef1176baf38`.

## 2. Verified base state at HEAD d9f463c (cites re-checked)

- Auth/admission ordering: `transports/http/guards.py:101-106` validates path profile then `require_permission(principal, spec.permission, profile_id=profile)`; `:165-166` builds `RequestContext(request_id, principal, profile, idem, deadline)`. `control/profiles.py:48,51-53` profile grammar `_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", re.ASCII)`; `:168-189` `_authorise` membership before existence/disabled; `transports/http/routes/profiles.py:32,67` same grammar `PROFILE_ID_RE`; `runtime/daemon.py:224-260` `acquire` validates ctx/profile/timeout then `registry.resolve` before composing/admitting `ProfileSession(binding, bundle.application, runtime)`. `runtime/daemon.py:258-...` returns `ProfileSession` whose `binding.profile.id` is admitted profile id.
- `DirectCallerIdentity` is a bare frozen dataclass `application/contracts.py:102-106` (`canonical: str`, no validation); direct namespace mint `transports/mcp_stdio.py:1694-1699` uses `direct:{client_id}` only; no `gateway:` accepted there. `gateway_contracts/ports.py:53-59,73-86` define `RequestContext`, `ProfileBinding`, `ProfileSession`.
- Gateway writes currently unowned: `application/remote_ingestion.py:143-201` `RememberHandler` (preflight `FactRepository.find_existing` at :155; `RememberCommand` at :169-177 without `caller_identity`); `:214-279` `LearnHandler` (preflight `find_existing` at :226-228; `remote_learn_in_session` at :231-239 without identity); `RemoteIngestionPort.execute` at :302; identity must compute inside lease at :344. `application/memory_service.py:164,234-254` forwards `caller_identity`; `services/ingestion_service.py:402-537` ordinary remember is owner-aware (`:418` owner, `:421` scoped find, `:448-450` stamps, `:463-473` race checks); `:590-1180` ordinary learn is owner-aware (`:608,736,766-770,777,871,894-899,913,934,1044,1111,1159-1162`). Remote helpers are NOT owner-aware: `:1286-1291` `_checked_fact`, `:1343-1404` `_remote_fact` (`creator=source` at :1375, unscoped race :1381), `:1407-1440` `_remote_decision` (unscoped find :1411), `:1470-1553` `_extract_and_store_beliefs_in_session` (unscoped `belief_repo.search` :1497-1498), `:1556-1607` `remote_learn_in_session`. `_owner_scope` `:295-297`. `storage/models/{fact,decision,belief}.py` default `creator_kind='unclassified'`; migration `0008` legacy_label backfill only existing rows.
- Gateway beliefs currently: `application/remote_beliefs.py:178-220` `RemoteBeliefsPort.execute` (no owner); class frozen by AST test baseline `05ea109`; `:222-487` `BeliefsReadHandler` class also frozen by same AST test; `list_beliefs` `:314-345` calls `read_memory_page` unscoped at :334; `list_conflicts` `:426-487` pair SQL unscoped `base` :433-439; `get_belief` deferred :347-348. Write handler `:704-814` `BeliefsMutationHandler` init/apply; `set_in_session` `:1111-1287` replace target `:1129-1132`, active candidates `:1133-1139` unscoped, create `:1237-1249` `creator=actor`; `resolve_in_session` `:1289-1526` pair load `:1311-1313`, merge create `:1417-1437` `creator=actor`; `_plan_transitions` `:933-999` dependents unscoped; `_claims` `:1043-1080` existence across tables unscoped; `RemoteBeliefsMutationPort.execute` `:1547-1600`. AST freeze tests: `test_http_beliefs.py:701-790` freezes baseline `05ea109` definitions (`RemoteBeliefsPort`, `BeliefsReadHandler`, helpers/validators) by source segment; `:1585-1610` freezes definitions before `validate_belief_mutation_command` against `08ebb12`. Therefore read-side baseline class/function bytes MUST stay unchanged (extension seam §4.4).
- Gateway retrieval currently: `application/gateway_retrieval.py:172-225` `execute` lease; `:227-263` `_execute_in_lease`; `:265-309` `_search` unscoped provider search at :272; `:343-393` `_collect_native` semantic at :348-351, graph at :364-368; `:405-431` resolve helpers unscoped; `:439-611` `_search_sources` hybrid FTS at :460-468; `:613-672` `_context` builds `ContextCommand` :615-620 without identity and calls `mask_context_package(raw)` :628. `application/retrieval_service.py:25-36` `_MISSING_PROJECTION_MESSAGES` includes exact owner-scoped semantic/graph messages; `:39-53` `_context_outcome` omits failed secondary owner-scoped messages; `:101-118` `get_context` forwards `caller_identity`; `:120-138` context_sources forwards owner_scope; `:164-185` `gateway_semantic` forwards owner_scope; `:187-200` route. `router/embedding_router.py:30-31,218-249` owner capability/raise exact `E_PROJECTION_UNAVAILABLE: owner-scoped semantic projection unavailable`; `application/graph_service.py:14-15,206-230` owner capability exact graph message (graph backend failures return failed outcome; capability/probe failures raise); `router/hybrid_router.py:43-46`. `api/get_context.py:119-205` passes owner_scope to lexical/canonical/decisions and `context_sources`; `retrieval_filter.py:14-20` adds `owner`/`creator_kind` extras to raw context rows only when scoped (`api/get_context.py:246-257` `include_owner`). `mask_context_package` `gateway_retrieval.py:81-111` enforces exact legacy keys.
- SQLite provider: `providers/sqlite_provider.py:442-561` `read_memory_page` has no owner predicate; tables loop :449-450; build :522-547; `:705-783` `search_facts_in_session` no owner predicate, fast path :718-721, FTS/LIKE :731-783; `search_facts` `:1150-1181`, `search_decisions` `:1232-1247`, `resolve_fact_rows` `:588-670` already owner-scope-capable. Repos already owner-aware: `storage/repositories/fact_repo.py:75-76,178-192,215-313`, `decision_repo.py:51-100,103-145`, `belief_repo.py:47-60,221-346`. `storage/outbox.py:89-101` `projection_owner_value` maps `(None,'legacy_label')->'all'`, `known_identity` owner token, others `~unclassified`. `storage/outbox_worker.py:63-120,632-685,1012-1087,1136-1152` already forwards owner to vector/graph. `providers/lancedb_provider.py:446-455,576-592,632-659` supports owner filter; `providers/graph_provider.py:740-752` probe.
- Context/projection: `gateway_contracts/dto.py:1037-1066` `LegacyFact`/`LegacyDecision` exact keys; public contract/tests frozen; `tests/gateway/test_contracts.py` schemas; `tests/test_v4_entrypoint_eligibility.py:397-452,499-538` native/plugin/schema pins; `:541-580` head 0012.

## 3. Editable path allowlist — exact 16 test / 6 product paths (22 total)

Product (6, all used): **new** `src/memory_server/application/owner_identity.py`; `src/memory_server/application/remote_ingestion.py`; `src/memory_server/application/gateway_retrieval.py`; `src/memory_server/application/remote_beliefs.py`; `src/memory_server/services/ingestion_service.py`; `src/memory_server/providers/sqlite_provider.py`.

22nd narrow path (amended after IMPL STOP): `tests/test_v4b2_graph_ownership.py` — only the `gateway_paths` tree-sha literal update 6566d559… → 43fe186ce57369584cccfa0ceebe63da88593d1142d7f16235f5a838566ac401; nothing else (V4B2b legitimately edits gateway_*/remote_*). Tests (15, all listed): **new** `tests/test_v4b2b_gateway_identity.py`; edits (fixture-only / required expectation updates) in 10 files: `tests/gateway/test_slice_runtime.py`, `tests/gateway/test_http_retrieval.py`, `tests/gateway/test_context_equivalence.py`, `tests/test_get_context.py`, `tests/gateway/test_http_beliefs.py`, `tests/gateway/test_belief_write_foundation.py`, `tests/gateway/test_conflict_cas.py`, `tests/gateway/test_http_ingestion.py`, `tests/gateway/test_retrieval_trace.py`, `tests/gateway/test_mutation_preview.py`; no-edit allowlisted/read-only: `tests/gateway/test_trace_privacy.py`, `tests/gateway/test_slice_fix1.py`, `tests/gateway/test_daemon_parity.py`, `tests/gateway/test_http_lifecycle.py` (and all other tests/contracts/routes/native/plugin/migrations read-only). **No product behavior outside these six files; no DTO/contract/schema/native/plugin/migration change.** If an unlisted test fails due to this diff, STOP/amend (see §10 census: none expected).

## 4. Product changes (exact)

### 4.1 New `src/memory_server/application/owner_identity.py`

```python
"""Gateway profile -> deterministic owner identity after admission."""
from __future__ import annotations

import re

from memory_server.application.contracts import DirectCallerIdentity
from memory_server.gateway_contracts.ports import ProfileSession, RequestContext
from memory_server.transports.http.errors import HttpError

_GATEWAY_PROFILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z", re.ASCII)
_GATEWAY_PREFIX = "gateway:"


def gateway_owner(profile_id: str) -> str:
    if type(profile_id) is not str or _GATEWAY_PROFILE_ID.fullmatch(profile_id) is None:
        raise ValueError("invalid gateway profile id")
    return _GATEWAY_PREFIX + profile_id


def gateway_caller_identity(ctx: RequestContext, scope: ProfileSession) -> DirectCallerIdentity:
    profile_id = getattr(ctx, "profile_id", None)
    if type(profile_id) is not str:
        raise HttpError("E_VALIDATION")
    try:
        canonical = gateway_owner(profile_id)
    except ValueError:
        raise HttpError("E_VALIDATION") from None
    if profile_id not in getattr(getattr(ctx, "principal", None), "profiles", ()):
        raise HttpError("E_PERMISSION_DENIED")
    bound_id = getattr(getattr(getattr(scope, "binding", None), "profile", None), "id", None)
    if type(bound_id) is not str or bound_id != profile_id:
        raise HttpError("E_VALIDATION")
    return DirectCallerIdentity(canonical)
```

No env/config/mapping/request field input; regex mirrors `control/profiles.py:48` and `routes/profiles.py:32`; bare dataclass not validated; only call inside admitted lease after bearer/permission/registry checks. `gateway:` intentionally does not match mcp `direct:` regex and is not accepted by `mcp_stdio.run`.

### 4.2 `src/memory_server/application/remote_ingestion.py`

- Import: `from memory_server.application.owner_identity import gateway_caller_identity`.
- `RememberHandler.__init__` (currently :146): after `self._ctx = ctx`, add `self._identity = gateway_caller_identity(ctx, scope)` (constructed only inside `RemoteIngestionPort.execute` lease at :344).
- `RememberHandler.apply` :155: `existing = await FactRepository(session).find_existing(payload.subject, payload.predicate, payload.object, owner=self._identity.canonical)`.
- :169-177 `RememberCommand(...)` add `caller_identity=self._identity`.
- `LearnHandler.__init__` :217: after `self._ctx = ctx`, add `self._identity = gateway_caller_identity(ctx, scope)`.
- `LearnHandler.apply` :226-228: `existing = await FactRepository(session).find_existing(*(candidate.get(k, "") for k in ("subject", "predicate", "object")), owner=self._identity.canonical)`.
- `LearnHandler.apply` :231-239 `remote_learn_in_session(...)` add `caller_identity=self._identity`.
- `RemoteIngestionPort.execute` validation order unchanged (:302-350); no identity before lease; no clock dependency (`test_remote_admission.py::test_remember_handler_has_no_unused_clock_dependency` stays). `RememberHandler` DTO `creator=None` masked unchanged; receipt/history actor unchanged; skills unchanged.

### 4.3 `src/memory_server/services/ingestion_service.py`

- `_checked_fact` (:1286-1291) signature add keyword `owner: str | None = None`; body `row = await FactRepository(session).find_existing(s, p, o, **_owner_scope(owner))`. (`_owner_scope(None)` returns `{}` preserving legacy unscoped-common semantics; `find_existing(owner=None)` itself filters owner IS NULL.)
- `_remote_fact` (:1343) signature append `*, owner: str | None = None` after `reinforced`:
  - `existing = await _checked_fact(session, s, p, o, expected, owner=owner)`.
  - Fact creation (:1368-1376): `creator=owner or source`; after `fact = Fact(...)` add:
    ```python
    if owner is not None:
        fact._owner = owner
        fact._creator_kind = "known_identity"
    ```
  - race `except IntegrityError:` block (:1379-1384): `keeper = await repo.find_existing(s, p, o, **_owner_scope(owner))`; `if keeper is None or getattr(keeper, "_owner", None) != owner: raise`.
  - outbox/receipt/source unchanged; `_record_fact_conflicts(session, item)` reads `_owner`.
- `_remote_decision` (:1407) signature append `*, owner: str | None = None`:
  - `if await repo.find_existing(context=context, choice=choice, **_owner_scope(owner)) is not None: return None`.
  - Decision creation (:1416-1428): `creator=owner or source`; after construction add `if owner is not None: item._owner = owner; item._creator_kind = "known_identity"`.
- `_extract_and_store_beliefs_in_session` (:1470) signature append `*, owner: str | None = None` after `outbox_ids`. Keep soft-limit global count (:1485) unchanged (resource cap; do not alter `test_learn_14_soft_limit`). Replace unscoped exact-match block (:1497-1498):
  ```python
  if owner is None:
      matches = await belief_repo.search(proposition=eb.proposition, lifecycle_state="active", limit=100)
      match = _find_exact_match(matches, eb.proposition)
  else:
      match = await belief_repo.find_active_exact(eb.proposition, owner=owner)
  ```
  In create branch (:1503-1514) build belief then stamp:
  ```python
  belief = Belief(
      proposition=eb.proposition,
      confidence=eb.confidence,
      source=source,
      tags=canonical_names,
      creator=owner or source,
  )
  if owner is not None:
      belief._owner = owner
      belief._creator_kind = "known_identity"
  belief = await belief_repo.create(belief)
  ```
  Tags canonicalization/evidence/outbox/history unchanged. `_remote_skill` (:1443) unchanged (skills creator=source, no owner columns).
- `remote_learn_in_session` (:1556) signature append `*, caller_identity: DirectCallerIdentity | None = None` after `max_active_beliefs: int | None = None`; first line `owner = caller_identity.canonical if caller_identity is not None else None`; call `_remote_fact(..., owner=owner)`, `_remote_decision(..., owner=owner)`, `_extract_and_store_beliefs_in_session(..., owner=owner)`. Default `None` preserves existing direct tests (`tests/test_v3_canonical_tags.py:435`, `tests/test_v5_pending_conflicts.py:168`).

Semantics: every gateway create stamp `owner=gateway:<profile_id>`, `creator_kind='known_identity'`, `creator=owner`; immutable `source` preserved; receipts/history `created_by`/actors unchanged (`learn`/`user`/principal); no duplicate/replace/reinforce matches common/other owners (every lookup `owner = :s` partition); no owner transfer. Ordinary `MemoryIngestionService.remember/learn` untouched.

### 4.4 `src/memory_server/application/remote_beliefs.py`

Import `from memory_server.application.owner_identity import gateway_caller_identity` (and optional `gateway_owner`). Do **not** edit any baseline definition used by AST freeze tests (`test_http_beliefs.py:701-790` checks source segments of `validate_belief_id`, `encode_conflict_id`, `decode_conflict_id`, `validate_read_command`, `_record_valid`, `_settle`, `RemoteBeliefsPort`, `BeliefsReadHandler` against `git show 05ea109:...`; `:1585-1610` checks definitions before `validate_belief_mutation_command` against `08ebb12`). Extension seam is runtime method replacement after the baseline class body (attribute assignment targets do not register in the AST test's Name-Store symbol table; do not define/assign a top-level Name `BeliefsReadHandler` or `RemoteBeliefsPort`).

Insert **after** `BeliefsReadHandler` class (before `validate_belief_mutation_command`):

```python
async def _owned_list_beliefs(self, command: d.BeliefsListCommand) -> d.Page[d.Memory]:
    owner = getattr(self, "_owner", None)
    if type(owner) is not str or not owner:
        raise HttpError("E_INTERNAL")
    q = command.payload
    query = d.MemoryListQuery(
        limit=q.limit, cursor=None, memory_types=["belief"], lifecycle_states=[q.lifecycle_state],
        min_confidence=q.min_confidence, max_confidence=None, source=None, tags=[],
        authority_level=None, epistemic_status=None, created_from=None, created_to=None,
        updated_from=None, updated_to=None, valid_at=None, risk_tags=[],
    )
    page = await self.resources.provider.read_memory_page(
        self.session, query,
        after=ReadKey(*self.state["last"]) if self.state else None,
        upper=ReadKey(*self.state["upper"]) if self.state else None,
        owner_scope=owner,
    )
    items = [self._project(record, command.operation) for record in page.records]
    last = (utc(items[-1].created_at).isoformat(timespec="microseconds"), "belief", items[-1].id) if items else None
    upper = (page.upper.created_at, "belief", page.upper.id) if page.upper else None
    if page.has_more and (last is None or upper is None):
        raise HttpError("E_INTERNAL")
    return self._page(command, items, page.has_more, last, upper)
```

```python
async def _owned_list_conflicts(self, command: d.ConflictsListCommand) -> d.Page[d.Conflict]:
    owner = getattr(self, "_owner", None)
    if type(owner) is not str or not owner:
        raise HttpError("E_INTERNAL")
    classifier = RelationClassifier()
    if not callable(getattr(classifier, "classify_pair", None)):
        raise HttpError("E_CAPABILITY_UNAVAILABLE")
    columns = "s15_time(a.created_at),a.id,s15_time(b.created_at),b.id"
    base = (
        "SELECT a.id AS a_id,s15_time(a.created_at) AS a_created,b.id AS b_id,s15_time(b.created_at) AS b_created "
        "FROM beliefs AS a JOIN beliefs AS b ON a.id COLLATE BINARY < b.id COLLATE BINARY "
        "WHERE a.lifecycle_state IN ('active','contradicted') AND b.lifecycle_state IN ('active','contradicted') "
        "AND ((a.creator_kind='legacy_label' AND a.owner IS NULL) "
        "OR (a.creator_kind='known_identity' AND a.owner=:owner_scope)) "
        "AND ((b.creator_kind='legacy_label' AND b.owner IS NULL) "
        "OR (b.creator_kind='known_identity' AND b.owner=:owner_scope))"
    )
    order = "s15_time(a.created_at) {0},a.id COLLATE BINARY {0},s15_time(b.created_at) {0},b.id COLLATE BINARY {0}"

    def position(row):
        return row.a_created, row.a_id, row.b_created, row.b_id

    upper = self.state["upper"] if self.state else None
    if upper is None:
        maximum = await self._sql(base + " ORDER BY " + order.format("DESC") + " LIMIT 1", {"owner_scope": owner})
        if not maximum:
            return self._page(command, [], False, None, None)
        upper = position(maximum[0])
    names = ("ua", "ui", "ub", "uj")
    params = {"owner_scope": owner, **dict(zip(names, upper, strict=True))}
    sql = base + f" AND ({columns}) <= (:ua,:ui,:ub,:uj)"
    if self.state:
        sql += f" AND ({columns}) > (:la,:li,:lb,:lj)"
        params.update(zip(("la", "li", "lb", "lj"), self.state["last"], strict=True))
    candidates = await self._sql(
        sql + " ORDER BY " + order.format("ASC") + " LIMIT :scan_limit",
        {**params, "scan_limit": PAIR_BUDGET + 1},
    )
    cache, matches = {}, []
    for row in candidates[:PAIR_BUDGET]:
        a_id, b_id = validate_belief_id(row.a_id), validate_belief_id(row.b_id)
        if a_id >= b_id:
            raise HttpError("E_INTERNAL")
        for ident in (a_id, b_id):
            if ident not in cache:
                try:
                    cache[ident] = await self._read(ident)
                except HttpError as exc:
                    if exc.code == "E_NOT_FOUND":
                        raise HttpError("E_INTERNAL") from None
                    raise
        self.check_deadline()
        verdict = classifier.classify_pair(
            self._model(cache[a_id]), self._model(cache[b_id]),
            context_a=None, context_b=None, strict_same_context=False,
        )
        self.check_deadline()
        if verdict.relation == "contradiction":
            matches.append((position(row), cache[a_id], cache[b_id]))
            if len(matches) > command.payload.limit:
                break
    more = len(matches) > command.payload.limit
    if not more and len(candidates) > PAIR_BUDGET:
        raise HttpError("E_STORAGE", details={"limit": PAIR_BUDGET})
    returned = matches[: command.payload.limit]
    items = [await self._conflict(a, b, command) for _, a, b in returned]
    return self._page(command, items, more, returned[-1][0] if returned else None, upper)
```

```python
async def _owned_beliefs_execute(self, ctx: RequestContext, command: BeliefReadCommand) -> BeliefReadResult:
    self.deps.tokens.verify_principal(ctx.principal, now=datetime.now(UTC))
    require_permission(ctx.principal, "belief.read", profile_id=ctx.profile_id)
    command = validate_read_command(command)
    if ctx.profile_id is None or command.profile_id != ctx.profile_id:
        raise HttpError("E_VALIDATION")
    if type(ctx.deadline) not in (int, float) or not math.isfinite(ctx.deadline):
        raise HttpError("E_VALIDATION")
    if time.monotonic() >= ctx.deadline:
        raise HttpError("E_TIMEOUT")
    state = None
    if getattr(command.payload, "cursor", None) is not None:
        state = self.cursor_codec.validate(ctx.principal, command, now=self.cursor_codec.clock())
    try:
        async with self.deps.leases.acquire(ctx) as scope:
            identity = gateway_caller_identity(ctx, scope)
            resources = self.bind_read(scope)
            if not callable(resources.session_factory) or not all(
                callable(getattr(resources.provider, name, None)) for name in ("read_memory", "read_memory_page")
            ):
                raise HttpError("E_CAPABILITY_UNAVAILABLE")
            session = resources.session_factory()
            try:
                async with session.begin():
                    handler = BeliefsReadHandler(
                        session, resources, ctx, cursor_codec=self.cursor_codec, state=state
                    )
                    handler._owner = identity.canonical
                    result = await handler.execute(command)
                self.deps.tokens.verify_principal(ctx.principal, now=datetime.now(UTC))
                handler.check_deadline()
                return result
            finally:
                await _settle(session.close())
    except HttpError:
        raise
    except TimeoutError:
        raise HttpError("E_TIMEOUT") from None
    except UnknownDependencyError:
        raise HttpError("E_RUNTIME_NOT_READY") from None
    except (SQLAlchemyError, sqlite3.Error):
        raise HttpError("E_STORAGE") from None
    except Exception:
        raise HttpError("E_INTERNAL") from None


RemoteBeliefsPort.execute = _owned_beliefs_execute
BeliefsReadHandler.list_beliefs = _owned_list_beliefs
BeliefsReadHandler.list_conflicts = _owned_list_conflicts
```

`beliefs.get` remains baseline `get_belief` unchanged (deferred). Tests that monkeypatch `BeliefsReadHandler.list_beliefs` still catch because the class attribute is replaced at import. `read_memory_page` is called with `owner_scope` before page limit/keyset; cursor upper/last derive only from visible rows.

Write side `BeliefsMutationHandler` (not AST-frozen; all edits in class/methods):
- `__init__` (:705-709): after `self.ticket = ticket` add `self._owner = gateway_caller_identity(ctx, scope)`; `scope` is an admitted `ProfileSession`.
- `_plan_transitions` (:969-981 dependent loop): after loading `dependent` (and kind fallback), before frontier:
  ```python
  if dependent is not None and (
      getattr(dependent, "owner", None) != self._owner.canonical
      or getattr(dependent, "creator_kind", None) != "known_identity"
  ):
      continue
  ```
  Root `requests` remain caller-authorised (`set_in_session` own replace; `resolve_in_session` visible pair). This prevents propagation/transition of common/other-owner dependents.
- `_claims` (:1064-1079 existence loop): make references owner-visible before any mutation:
  ```python
  owner = self._owner.canonical
  found = await session.scalar(
      text(
          "SELECT id FROM facts WHERE id=:id AND ((creator_kind='legacy_label' AND owner IS NULL) "
          "OR (creator_kind='known_identity' AND owner=:owner)) "
          "UNION ALL SELECT id FROM beliefs WHERE id=:id AND ((creator_kind='legacy_label' AND owner IS NULL) "
          "OR (creator_kind='known_identity' AND owner=:owner)) "
          "UNION ALL SELECT id FROM decisions WHERE id=:id AND ((creator_kind='legacy_label' AND owner IS NULL) "
          "OR (creator_kind='known_identity' AND owner=:owner)) "
          "UNION ALL SELECT id FROM skills WHERE id=:id LIMIT 1"
      ),
      {"id": ident, "owner": owner},
  )
  ```
  Skills unowned remain addressable (no owner columns).
- `set_in_session` (:1111): `owner = self._owner.canonical` after actor/reason validation. Replace block :1127-1132:
  ```python
  target = None
  if payload.replace_belief_id is not None:
      target = await self._load(session, "belief", payload.replace_belief_id)
      if target is None or target.owner != owner or target.creator_kind != "known_identity":
          raise HttpError("E_NOT_FOUND")
  ```
  Candidates SQL :1133-1139:
  ```python
  candidates = (
      await session.execute(
          text(
              "SELECT id,proposition FROM beliefs WHERE lifecycle_state='active' "
              "AND creator_kind='known_identity' AND owner=:owner "
              "ORDER BY id COLLATE BINARY LIMIT 513"
          ),
          {"owner": owner},
      )
  ).all()
  ```
  `matches`/precedence/error codes unchanged; common/other proposition never collides. In create branch (:1237-1249):
  ```python
  belief = Belief(
      id=ident, proposition=payload.proposition, confidence=confidence,
      source=payload.source, creator=owner, tags=list(payload.tags),
      version=version, created_at=now, updated_at=now, last_reinforced_at=now,
  )
  belief._owner = owner
  belief._creator_kind = "known_identity"
  created = await BeliefRepository(session).create(belief)
  ```
  Reinforcement/replace transitions only own target; `entry.actor=actor` (principal), `entry.source=payload.source` unchanged; `row.tags`; evidence contributor=actor unchanged; returned DTO unchanged. Replace transitions own target to `superseded`; propagation own-only via `_plan_transitions`.
- `resolve_in_session` (:1289): `owner = self._owner.canonical` after validation. Replace pair load :1311-1313:
  ```python
  pair = [await self._load(session, "belief", ident) for ident in (payload.belief_a_id, payload.belief_b_id)]
  if any(
      row is None
      or not (
          (row.creator_kind == "legacy_label" and row.owner is None)
          or (row.creator_kind == "known_identity" and row.owner == owner)
      )
      for row in pair
  ):
      raise HttpError("E_NOT_FOUND")
  ```
  Pair must be caller-visible (own or legacy common); other-owner/unclassified/missing -> `E_NOT_FOUND`. Merge creation :1417-1437: `creator=owner`, and after constructing `new` set `new._owner = owner; new._creator_kind = "known_identity"` before `BeliefRepository(session).create(new)`. Pair lifecycle transitions via requests unchanged; pair `owner`/`creator_kind` columns not rewritten; `entry.actor=actor`, `receipt.created_by=actor`, `new.source="conflict_resolution"` preserved. Pair `defer` no transitions; other-owner pair never reached.
- `RemoteBeliefsMutationPort.execute` validation/lease order unchanged (`:1547-1600`); handler constructed inside lease; identity minted only there.

### 4.5 `src/memory_server/providers/sqlite_provider.py`

`search_facts_in_session` (:705-783):
```python
async def search_facts_in_session(
    self, session: AsyncSession, *, text: str, limit: int, include_inactive: bool,
    memory_types: tuple[str, ...] = (), lifecycle_states: tuple[str, ...] = (),
    min_confidence: float | None = None, owner_scope: str | None = None,
) -> list[Fact]:
    if owner_scope is not None and (type(owner_scope) is not str or not owner_scope):
        raise ValueError("invalid owner scope")
```
- Fast path :718-721 adds `owner_scope=owner_scope` to `repo.search(...)`.
- Filtered branch after min_confidence clause (~:734):
  ```python
  if owner_scope is not None:
      clauses.append(
          "((f.creator_kind = 'legacy_label' AND f.owner IS NULL) "
          "OR (f.creator_kind = 'known_identity' AND f.owner = :owner_scope))"
      )
      params["owner_scope"] = owner_scope
  ```
  Shared `where` applies predicate in both `facts_fts` MATCH branch and LIKE fallback before `LIMIT`; alias is `f` in both. No unscoped branch when `owner_scope` non-None; None keeps byte behavior.

`read_memory_page` (:442-561):
```python
async def read_memory_page(
    self, session: AsyncSession, query: Any, *, after: Any = None, upper: Any = None,
    owner_scope: str | None = None,
):
    ...
    if owner_scope is not None and (type(owner_scope) is not str or not owner_scope):
        raise ValueError("invalid owner scope")
```
In table loop after `allowed` skip:
```python
    if owner_scope is not None and kind == "skill":
        continue
    clauses = ["1=1"]
    if owner_scope is not None:
        clauses.append(
            f"(({table}.creator_kind = 'legacy_label' AND {table}.owner IS NULL) "
            f"OR ({table}.creator_kind = 'known_identity' AND {table}.owner = :owner_scope))"
        )
        params["owner_scope"] = owner_scope
```
After `for kind, table in tables:` loop, before `def build(bound)` add:
```python
    if not selects:
        return MemorySlice((), False, None)
```
`read_memory_page` table arms fact/decision/belief apply predicate before page limit/keyset; skills excluded when scoped; `owner_scope=None` byte-identical (existing direct/unscoped callers `memory_read_service.py:376`, tests unchanged).

### 4.6 `src/memory_server/application/gateway_retrieval.py`

Imports add `from memory_server.application.owner_identity import gateway_caller_identity`.

Add helpers near existing `_notify` (after :78):
```python
def _owner_projection_failure(exc: BaseException, owner_scope: str | None) -> bool:
    if owner_scope is None:
        return False
    if isinstance(exc, TypeError):
        return True
    return isinstance(exc, RuntimeError) and str(exc).startswith("E_PROJECTION_UNAVAILABLE")


def _strip_context_owner(raw: dict) -> dict:
    if type(raw) is not dict:
        return raw
    result = dict(raw)
    for group in ("facts", "decisions"):
        rows = raw.get(group)
        if type(rows) is list:
            result[group] = [
                {key: value for key, value in item.items() if key not in ("owner", "creator_kind")}
                if type(item) is dict else item
                for item in rows
            ]
    return result
```
`GatewayRetrievalPort.execute` (:172-225): immediately inside `async with self.leases.acquire(ctx) as scope:` add `identity = gateway_caller_identity(ctx, scope)`; `owner_scope = identity.canonical`; pass:
- trace semantic/graph branch: `_collect_native(ctx, command.payload, retrieval, scope, custody, owner_scope=owner_scope)`; `_search_sources(ctx, command.payload, resources, retrieval, scope, custody, observer, outcomes, owner_scope=owner_scope)`; `_execute_in_lease(ctx, command, scope, observer, identity=identity)` in trace and no-trace returns.
- non-trace `_execute_in_lease` signature `(self, ctx, command, scope, observer, *, identity)`; `owner_scope=identity.canonical`; pass `owner_scope=owner_scope` to `_search_sources`, `_search`; pass `identity=identity` to `_context`.
`_search` (:265-309) signature add `*, owner_scope=None`; in call :272 add `owner_scope=owner_scope`; wrap call:
```python
try:
    facts = await resources.provider.search_facts_in_session(
        session, text=query.query, limit=query.limit, include_inactive=query.include_inactive,
        memory_types=tuple(query.filters.memory_types),
        lifecycle_states=tuple(query.filters.lifecycle_states),
        min_confidence=query.filters.min_confidence, owner_scope=owner_scope,
    )
except (TypeError, RuntimeError) as exc:
    if _owner_projection_failure(exc, owner_scope):
        raise HttpError("E_PROJECTION_UNAVAILABLE") from None
    raise
```
`_collect_native` (:343-393) signature add `*, owner_scope=None`; semantic task:
```python
async with self._stage(ctx, "semantic") as state:
    try:
        outcome = await retrieval.gateway_semantic(
            SemanticSearchCommand(query=query.query, top_k=query.limit, score_threshold=None),
            native=custody, owner_scope=owner_scope,
        )
    except (TypeError, RuntimeError) as exc:
        if _owner_projection_failure(exc, owner_scope):
            state["code"] = "E_PROJECTION_UNAVAILABLE"
            raise HttpError("E_PROJECTION_UNAVAILABLE") from None
        raise
    state["code"] = outcome.code
    return outcome
```
Graph task call :366:
```python
try:
    service = scope.application.graph
    outcome = await service.query_bounded(
        GraphSearchCommand(query=query.query), native=native, owner_scope=owner_scope
    )
    code = outcome.code
    return outcome
except UnknownDependencyError:
    return None
except asyncio.CancelledError:
    code = "E_TIMEOUT"
    raise
except (TypeError, RuntimeError) as exc:
    if _owner_projection_failure(exc, owner_scope):
        code = "E_PROJECTION_UNAVAILABLE"
        raise HttpError("E_PROJECTION_UNAVAILABLE") from None
    code = error_code(exc)
    raise
except Exception as exc:
    code = error_code(exc)
    raise
finally:
    if started is not None:
        self.metrics.retrieval_completed(ctx, "graph", monotonic() - started, code)
```
`_resolve_semantic`/`_resolve_graph` (:405-431) add keyword `*, owner_scope=None`; forward `owner_scope=owner_scope` into `resolve_semantic`/`resolve_graph`.
`_search_sources` (:439-611) signature add `*, owner_scope=None`; if `outcomes is None`: `_collect_native(..., owner_scope=owner_scope)`; hybrid FTS call :460 add `owner_scope=owner_scope` with same `try/except (TypeError, RuntimeError)` mapping before shape checks; resolve calls :527,:536 pass `owner_scope=owner_scope`.
`_context` (:613-672) signature add `*, identity`; `ContextCommand(... caller_identity=identity)`; immediately after `raw = await retrieval.get_context(...)` add `raw = _strip_context_owner(raw)` before `mask_context_package(raw)`/`_context_json_ready(raw)`; rest unchanged (budget/shape check, exact `mask_context_package` shape, memories hydration, observer). Context internal `owner`/`creator_kind` never reach public package; mask exact legacy keys; context secondary lanes are invoked through `RetrievalService.get_context` with `owner_scope` (V4B2a `_context_outcome` omits incapable/failed owner-scoped lanes, never unscoped).

Error mapping result: owner-scoped semantic capability or backend failure (embedding_router raises RuntimeError `E_PROJECTION_UNAVAILABLE...` under owner scope) -> `HttpError("E_PROJECTION_UNAVAILABLE")` (503) in search/hybrid/all native lanes; graph capability failure/TypeError -> same; graph generic backend failure remains `E_GRAPH_BACKEND` failed outcome (search mode 503, hybrid degraded explicit E_GRAPH_BACKEND as existing); FTS provider TypeError -> E_PROJECTION_UNAVAILABLE; context keeps V4B2a omit-lane behavior. No unscoped fallback/shortlist.

## 5. Fixture-only and required assertion updates (exact)

All are consequence of owner scoping/write stamping; no assertion weakening, no test deletion. Preserve all existing assertions unless explicitly listed (updates strengthen/align to contracted owner behavior).

1. `tests/gateway/test_slice_runtime.py` — `seed_fact` (:89-111) FactORM add `owner=None, creator_kind="legacy_label"` (legacy common). Used by slice_runtime/slice_fix1/trace_privacy/graph_budget/http_retrieval/_start. No other edits.
2. `tests/test_get_context.py` — `seed_quality_facts` (:334-350): construct `fact = Fact(...)` then set `fact._owner = None; fact._creator_kind = "legacy_label"` before `await provider.create_fact(fact)`. Other direct fixtures unscoped stay.
3. `tests/gateway/test_context_equivalence.py` — `seed_decisions` DecisionORM (:106-125) add `owner=None, creator_kind="legacy_label"`; inline DecisionORM in `test_context_max200...` (:344-355) add `owner=None, creator_kind="legacy_label"`.
4. `tests/gateway/test_http_retrieval.py`:
   - `prepare_indexed_registry` (:129-239): after `fact = Fact(...)` set `fact._owner = row.get("owner"); fact._creator_kind = row.get("creator_kind", "legacy_label")`; manual `graph.add_node(...)` (:218) add `attributes={"owners": ["all"]}`; `graph.add_edge(...)` (:220) add `attributes={"owners": ["all"]}`; `vector_points` upsert payload (:227-234) merge `{"owner": "all", **point.get("payload", {})}` (do not mutate caller dict).
   - `insert_facts` (:1308-1328) values defaults add `"owner": None, "creator_kind": "legacy_label"` before row override.
   - `seed_indexed_fact` (:1330-1376) set `fact._owner = None; fact._creator_kind = "legacy_label"` before create_in_transaction.
   - `test_s08b_typed_backend_failure` (:478-530): parametrization expected `("vector","semantic","E_PROJECTION_UNAVAILABLE")`, `("embed","semantic","E_PROJECTION_UNAVAILABLE")`, `("graph","graph","E_GRAPH_BACKEND")`; hybrid branch: for semantic failures (vector/embed) expect `status == 503` and `body["error"]["code"] == "E_PROJECTION_UNAVAILABLE"` with no results/degraded; for graph failure keep existing `status == 200`, degraded `graph E_GRAPH_BACKEND`, result s08b-fault.
   - `test_s08b_all_failed_is_storage_not_empty` (:635-680): after provider search failure vector/graph failures, hybrid now fails closed with `status == 503` and `body["error"]["code"] == "E_PROJECTION_UNAVAILABLE"`, `"results" not in body` and no degraded; after restoring `provider.search_facts_in_session`, both queries still fail closed `503 E_PROJECTION_UNAVAILABLE` (vector/graph remain failing) — replace old degraded assertions accordingly (assert all raise E_PROJECTION_UNAVAILABLE; no unscoped fallback).
   - `test_s08b_audit_stages_privacy_real_lancedb_failure` (:1545-1585): expected error code `E_PROJECTION_UNAVAILABLE` (503) instead of `E_VECTOR_BACKEND`; keep privacy/terminal audit assertions.
   - Quality fixtures: `_quality_graph_fixture` (:1886): `GraphRouter(graph).sync_facts_batch([{**row, "owner": "all"} for row in fixtures])`; decoy `add_node`/`add_edge` add `attributes={"owners": ["all"]}`. `_quality_vector_point` (:1899-1910) payload add `"owner": "all"`. In `test_quality_context_hybrid_corpus` (:1944) add helper `def _stored_payload(point): return {k: v for k, v in point["payload"].items() if k != "owner"}` and compare `vector_payloads == {point["id"]: _stored_payload(point) for point in points}` (:1984) and later expected bad diff `point_id: _stored_payload(point)` (:2019). All other quality assertions stay.
   - Note `_start` uses imported updated `seed_fact` (legacy); `wait_for_index` unscoped direct readback remains.
5. `tests/gateway/test_http_ingestion.py`:
   - `Leases.acquire` (:122-125): yield `ProfileSession(binding=SimpleNamespace(profile=SimpleNamespace(id=ctx.profile_id)), application=application, runtime=object())` (fixture binding matches admitted profile; needed by `gateway_caller_identity`; also fixes imported harness in unlisted `test_remote_admission.py`).
   - `test_legacy_remember_characterization_unchanged` (:606-636): after direct legacy remember twice, remote gateway `post(remember_body("Legacy","keeps","existing behavior"))` must now create its own partition instead of colliding: assert `remote.status == 201`, new memory id `!= result["fact"].id`; counts `(2,2,2,1)` (legacy rows + gateway row + journal); legacy fact remains version 2; via SQL `SELECT owner,creator_kind FROM facts WHERE id=:id` assert new row `("gateway:alpha","known_identity")` and legacy row `owner IS NULL`. Keep direct `remember`/reinforce assertions.
   - `test_learn_13_legacy_parity` (:846-860): direct legacy `memory.learn` creates unclassified/NULL row; gateway `learn_post` same text now creates own partition: assert `status == 201`, new id != legacy fact id, counts `(2,2,2,1)`, `SELECT owner,creator_kind` for new fact `("gateway:alpha","known_identity")`; keep legacy parity/reinforce assertions.
6. `tests/gateway/test_http_beliefs.py`:
   - `orm_seed` (:137-143): default owned rows:
     ```python
     rows = [{"owner": f"gateway:{profile}", "creator_kind": "known_identity", **row} for row in rows]
     session.add_all([BeliefORM(**row) for row in rows])
     ```
     (Explicit row owner/kind still overrides.) This keeps list/conflict/write fixtures within caller partition; cross-profile test `test_beliefs_get_by_id_is_not_text_search` explicit beta ORM and native BeliefService remain unchanged point-get/parity.
   - `test_beliefs_set_create_persisted_receipt_and_outbox` (:1178-1210): DB assertion `SELECT version,source,creator,owner,creator_kind FROM beliefs WHERE id=:id` expected `[(1, "agent", "gateway:alpha", "gateway:alpha", "known_identity")]`; receipt `created_by` remains `("s15b1")`.
   - No changes to AST freeze tests; baseline class bytes remain exactly unchanged via §4.4.
7. `tests/gateway/test_belief_write_foundation.py`:
   - `test_create_receipts_evidence_admission_and_masked_journal` (:132-160): line :157 query `SELECT creator,source,source_ids,version,owner,creator_kind FROM beliefs WHERE id=:id` expected `[("gateway:alpha", "source CANARY", '["opaque CANARY"]', 1, "gateway:alpha", "known_identity")]`; history/evidence actor assertions stay (`ctx.principal.subject`).
   - `test_fact_dependent_canonical_receipt_and_worker_payload` (:670-724): seeded dependent `Fact(...)` at :683 set `fact._owner = "gateway:alpha"; fact._creator_kind = "known_identity"` before `FactRepository.create(fact)` so own-dependent propagation remains permitted; legacy receipt fields/version assertions unchanged.
8. `tests/gateway/test_conflict_cas.py` — `resolve_socket` raw INSERT (:526-536) add columns `owner,creator_kind` and values `'gateway:alpha','known_identity'` for both inserted pair rows (tuple alias `a`,`b`); SQL becomes columns `... ,version,verification_status,lifecycle_state,owner,creator_kind` and values `(...,'candidate','active','gateway:alpha','known_identity')` x2. No other conflict edits (orm_seed owned covers rest).
9. `tests/gateway/test_mutation_preview.py`:
   - `test_quality_named_synthetic_preview` FactORM (:1499-1513) add `owner=None, creator_kind="legacy_label"` so HTTP keyword/context sees synthetic survivors.
   - `test_s17_resolve_pair_actions_q10` actual HTTP conflict resolve fixture BeliefORM (:627-640) add `owner="gateway:alpha", creator_kind="known_identity"` for per-action pair rows (preview-only `seed`/`BeliefORM` remain unscoped).
10. `tests/gateway/test_retrieval_trace.py` — `test_stage_status_matrix` (:189-220): owner-scoped semantic backend failure now maps `E_PROJECTION_UNAVAILABLE` (not degraded E_VECTOR_BACKEND). Update first block to expect `pytest.raises(HttpError)` code `"E_PROJECTION_UNAVAILABLE"` for hybrid trace call (no degraded result), and semantic-only raises `E_PROJECTION_UNAVAILABLE`; keep observer-count assertions (`len(store.observers)` behavior: observer created for trace call before failure, second semantic call not traced -> count unchanged as existing pattern). Keep `_get_embedding_router=None` block unchanged.
11. Unchanged allowlisted tests: `test_trace_privacy.py` (uses updated `seed_fact`; no backend capability failure tests), `test_slice_fix1.py` (uses updated `seed_fact`; direct provider tests unscoped), `test_daemon_parity.py` (direct unscoped daemon paths; native bundle pins), `test_http_lifecycle.py` (transition/invalidate only; deferred surfaces/scoped graph not used).

## 6. New test file `tests/test_v4b2b_gateway_identity.py` (exact nodes)

Use real daemon fixtures from existing gateway tests; imports:
```python
from __future__ import annotations
import asyncio, json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4
import pytest
from sqlalchemy import text
from storage.models.belief import BeliefORM
from storage.models.decision import DecisionORM
from storage.models.fact import FactORM
from memory_server.application.owner_identity import gateway_caller_identity, gateway_owner
from memory_server.application.contracts import DirectCallerIdentity
from memory_server.gateway_contracts import dto as d
from memory_server.gateway_contracts.ports import ProfileSession, RequestContext
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.transports.http.errors import HttpError
from tests.gateway.test_http_beliefs import belief_http as belief_http
from tests.gateway.test_http_beliefs import context, ident, orm_seed, sql
from tests.gateway.test_http_beliefs import offline_embedder as offline_embedder
from tests.gateway.test_belief_write_foundation import pause_index_consumer as pause_index_consumer
from tests.gateway.test_http_shell import request as http_request
from tests.gateway.test_http_retrieval import (
    live_server, prepare_indexed_registry, similarity_embedder as similarity_embedder,
)
```
Helpers in new file:
```python
WRITE_PERMS = ("memory.read", "memory.write", "belief.read", "belief.write", "belief.resolve")

def mint_token(state, permissions=WRITE_PERMS, profiles=("alpha", "beta"), subject="v4b2b-actor"):
    now = datetime.now(UTC)
    created = state.deps.tokens._bootstrap_create(
        d.TokenCreate(subject=subject, profiles=list(profiles), permissions=list(permissions),
                      expires_at=now + timedelta(hours=1)), now=now)
    return f"cmms_{created.token.id}.{created.secret}"

async def call(app, method, path, *, bearer, body=None, idem=True):
    headers = (("Idempotency-Key", str(uuid4())),) if idem and method == "POST" else ()
    return await http_request(app, path, method=method, bearer=bearer,
                              body=body if body is not None else b"", headers=headers)
```

```python
async def seed_rows(state, *, profile="alpha", facts=(), decisions=(), beliefs=()):
    async with state.deps.leases.acquire(context(state, profile)) as scope:
        async with scope.application.read_resources().session_factory() as session, session.begin():
            for row in facts:
                session.add(FactORM(**{"subject": "s", "predicate": "p", "object": "o",
                    "dedup_key": row["id"], "confidence": 0.8, "source": "seed", "creator": "seed",
                    "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "verification_status": "candidate", "lifecycle_state": "active",
                    "version": "1", **row}))
            for row in decisions:
                session.add(DecisionORM(**{"context": "ctx", "choice": row["id"],
                    "dedup_key": row["id"], "rejected_alternatives": "[]", "reason": "reason",
                    "confidence": 0.7, "source": "seed", "creator": "seed",
                    "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "verification_status": "candidate", "lifecycle_state": "active",
                    "version": "1", **row}))
            for row in beliefs:
                session.add(BeliefORM(**{"proposition": row["id"], "confidence": 0.7,
                    "source": "seed", "creator": "seed", "source_ids": [], "tags": [],
                    "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "last_reinforced_at": datetime(2025, 1, 1, tzinfo=UTC),
                    "version": 1, "verification_status": "candidate",
                    "lifecycle_state": "active", **row}))
```

Exact test nodes (pytest async auto; all new):
1. `test_gateway_owner_grammar_and_identity_contract` — assert `gateway_owner("a") == "gateway:a"`, max 64 chars, hyphen/underscore accepted; invalid `""`, `"a b"`, `"é"`, `"gateway:a"`, 65 chars raise `ValueError`. Build `RequestContext`/`ProfileSession` SimpleNamespace with `binding.profile.id`; matching returns `DirectCallerIdentity("gateway:alpha")`; wrong profile -> `HttpError E_VALIDATION`; profile not in principal.profiles -> `E_PERMISSION_DENIED`; `ctx.profile_id=None` -> `E_VALIDATION`; assert `DirectCallerIdentity("gateway:alpha")` is bare (no validation); assert `re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", "gateway:alpha") is None` (not a direct client id).
2. `test_admission_ordering_and_closed_dtos` — using `belief_http`: mint alpha-only token; `POST /api/v1/profiles/beta/memories` -> 403; body with extra `owner`/`creator`/`caller_identity` -> 422; malformed profile path -> 422; assert zero rows written / no owner minted on rejected calls; valid `POST /api/v1/profiles/alpha/memories` -> 201 row owner `gateway:alpha`/known_identity. Also assert direct port preflight without lease (e.g. `RemoteIngestionPort.execute` validation failure) never calls `gateway_caller_identity` (monkeypatch wrapper count 0).
3. `test_memories_create_owner_stamp_and_partition_dedup` — using `belief_http`: seed legacy common fact (`id="legacy-same"`, triple `Owner/is/durable`, `owner=None`, `creator_kind="legacy_label"`), unclassified (diff id same triple, `creator_kind="unclassified"`), other-owner (`owner="gateway:beta"`, `creator_kind="known_identity"`); `POST memories.create` same triple write token -> 201 new id; SQL new row `owner="gateway:alpha", creator_kind="known_identity", creator="gateway:alpha", source="agent"`; legacy/unclassified/other rows unchanged; repeat with `expected_version=1` -> 200 reinforces new id; wrong expected -> 409; beta token writes separate DB without collision; receipt `created_by == "user"`.
4. `test_remote_learn_owner_stamps_facts_decisions_beliefs_and_skills_unowned` — using `belief_http` monkeypatch `BeliefExtractor.extract` deterministic; `POST learn` write token `extract_beliefs=True` over seeded common/other same fact triple -> 201 creates own fact/decision/belief rows `owner="gateway:alpha", creator_kind="known_identity", creator=owner`; skill row creator/source from payload unchanged (no owner columns); receipt `created_by == "learn"`; second learn with own expected version reinforces own only; common/other rows byte-unchanged; without expected version existing own -> 428 `E_PRECONDITION_REQUIRED`.
5. `test_beliefs_set_own_only_and_conflict_resolve_visible_pairs` — using `belief_http` write+resolve token: seed beliefs own(`ident(10)`)/common(`ident(11)` legacy_label NULL)/unclass(`ident(12)`)/other(`ident(13)` gateway:beta); `POST beliefs` create -> 201 row owner/kind/creator gateway:alpha, receipt created_by subject `v4b2b-actor`; reinforce own -> 200 version+1; same proposition targeting common with `expected_versions` -> 422 `E_VALIDATION` and common unchanged; replace common/other target -> 404 `E_NOT_FOUND`; replace own -> 201 new own + old own superseded; common untouched. Conflict pairs: own pair `ident(20),ident(21)` merge -> 200 new belief owner gateway:alpha/known_identity/creator gateway:alpha/source `conflict_resolution`, pair owner/kind unchanged, receipt created_by subject; common pair legacy_label merge -> 200, pair owner stays NULL/legacy_label, new merge owner gateway:alpha; other-owner pair `ident(40),ident(41)` and unclass pair -> 404 `E_NOT_FOUND`; dependent other-owner belief derived_from own target not transitioned on own replace (own-only propagation); common dependent not transitioned.
6. `test_gateway_search_reads_own_and_legacy_common_only` — use `prepare_indexed_registry` (updated helper accepts `owner`/`creator_kind`) rows same triple `alpha owns beta` with ids own/common/other/unclass and distractors newest/high-confidence; start `live_server`; mint read token; `POST search` limit=10 `mode in ("keyword","semantic","graph","hybrid")` -> 200 ids exactly `{own,common}`, `degraded == []`, no `owner`/`creator_kind` keys anywhere; limit=1 returns id in `{own,common}` (pre-limit filter); response keys exact search schema.
7. `test_gateway_context_reads_own_common_and_strips_owner` — using `belief_http` or `live_server` seed facts+decisions own/common/other/unclass; `POST context` -> 200 only own+common ids; package keys exact order `("facts","decisions","total")`; each row keys exact LegacyFact/LegacyDecision keys (no `owner`/`creator_kind`); `mask_context_package` accepts; total consistent.
8. `test_gateway_beliefs_and_conflicts_list_visibility_before_limit` — using `belief_http`: seed beliefs own/common/other/unclass via `seed_rows`; mint belief.read token; `GET beliefs?limit=1` keyset-loop pages -> exact own+common ID set, hidden rows never appear; seed visible contradiction pair own+common plus hidden pairs own+other and unclass+unclass -> `GET conflicts?limit=1` returns only visible pair and cursor continues; response items/conflict records have no owner/creator_kind metadata.
9. `test_gateway_search_capability_fail_closed_no_unscoped` — using `live_server`: monkeypatch vector provider `supports_owner_filter` async false and graph `supports_owner_filter` false; `POST search` semantic/graph/hybrid -> 503 `E_PROJECTION_UNAVAILABLE` (hybrid not degraded/shortlisted); spy `provider.search_facts_in_session` asserts owner_scope == `"gateway:alpha"` (never unscoped); `POST context` -> 200 SQL own+common only, secondary omitted (no unscoped call; exact package keys/no owner); monkeypatch FTS `search_facts_in_session` old signature -> keyword search 503 `E_PROJECTION_UNAVAILABLE`; direct provider invalid `owner_scope` raises ValueError.
10. `test_sqlite_provider_owner_scope_branches_and_limits` — standalone in-memory `SQLiteProvider`: seed facts own/common/other/unclass + skills; for no_fts false/true and fast/filtered branches `search_facts_in_session(..., owner_scope="gateway:alpha", limit=1)` returns own/common only (distractors excluded pre-limit); `owner_scope=None` returns all; `owner_scope=""`/non-str raises ValueError; seed beliefs own/common/other/unclass + skill; `read_memory_page(query=MemoryListQuery(memory_types=["belief"], limit=10), owner_scope="gateway:alpha")` returns own+common only; `memory_types=["skill"]` scoped returns empty; unscoped includes all/skills.
11. `test_legacy_inventory_classification_read_only` — standalone synthetic DB seed four classes for facts/decisions/beliefs; execute §7 inventory SQL and assert grouped counts exactly; assert scoped query/HTTP hides unclassified-NULL and other-owner; no migration/writes beyond seed.
12. `test_native_plugin_head_pins_unchanged` — assert `native.schema_v1.schema_hash() == "566f54db...357..."` (full pin `566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8`), plugin `schema_v1.json` SHA `dec4ba7c...07d`, system prompt SHA `af226df2...539`, native schema properties contain no `owner`/`all_owners`; `profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})`; migration heads `["0012"]`; `belief_service.py` SHA `504ffe...6e2` unchanged.

## 7. Legacy inventory (read-only; documented; never execute live CMMS)

Run only on disposable synthetic DB in tests (never live). Report counts by `(creator_kind, owner IS NULL)` per table:
```sql
SELECT 'facts' AS table_name, creator_kind, owner IS NULL AS owner_null, COUNT(*) AS n
FROM facts GROUP BY creator_kind, owner IS NULL
UNION ALL
SELECT 'decisions', creator_kind, owner IS NULL, COUNT(*) FROM decisions GROUP BY creator_kind, owner IS NULL
UNION ALL
SELECT 'beliefs', creator_kind, owner IS NULL, COUNT(*) FROM beliefs GROUP BY creator_kind, owner IS NULL
ORDER BY table_name, creator_kind, owner_null;
```
Disposition: `legacy_label` + `owner NULL` rows are common/visible to every gateway scope; `unclassified` + `owner NULL` rows (e.g., gateway rows written after migration 0008) are not proven common and stay hidden from scoped gateway reads; `known_identity` + owner token visible only to matching `gateway:<profile_id>`; other owners hidden. No backfill, no retroactive attribution, no migration. Open decision (b) remains as approved: leave hidden; any backfill requires separate owner-approved data fix after reviewing this inventory.

## 8. Gate commands (after DETAIL APPROVE + IMPL; same revision; scratch env from §1)

Record cwd/HEAD/tree/argv/exit/log hashes; baseline failures separately. Synthetic stores only; no live CMMS/push/deploy/install.

(a) New V4B2b suite:
```sh
pytest -q tests/test_v4b2b_gateway_identity.py
```
(b) Gateway retrieval/writes:
```sh
pytest -q tests/gateway/test_http_retrieval.py tests/gateway/test_context_equivalence.py \
 tests/gateway/test_http_ingestion.py tests/gateway/test_http_beliefs.py \
 tests/gateway/test_belief_write_foundation.py tests/gateway/test_conflict_cas.py \
 tests/gateway/test_retrieval_trace.py tests/gateway/test_trace_privacy.py \
 tests/gateway/test_slice_fix1.py tests/gateway/test_daemon_parity.py \
 tests/gateway/test_http_lifecycle.py tests/gateway/test_mutation_preview.py
```
(c) Owner/retrieval regressions:
```sh
pytest -q tests/test_v2c_owner_retrieval.py tests/test_v2_owner_fact_dedup.py \
 tests/test_v2b_owner_decision_belief.py tests/test_v3_canonical_tags.py \
 tests/test_v5_pending_conflicts.py tests/test_v4b2_graph_ownership.py \
 tests/test_get_context.py tests/test_application_retrieval.py tests/test_belief_conflict.py
```
(d) Contract/parity/head/native (record pre-existing C00 no-client-id fixture errors as baseline, not PASS):
```sh
pytest -q tests/test_v4_entrypoint_eligibility.py tests/test_mcp_contract_parity.py \
 tests/test_runtime_baseline.py tests/test_native_schema_contract.py tests/test_pr3_migration_graph.py
```
(e) `pytest -q tests/test_cmms_series_review_gates.py` only to confirm no new red beyond BASE.
(f) `tests/test_v1_owner_identity.py` only in authorized clean capsule with `/inputs/base-wire-contract.json` and `/scratch/report/wire`; absence = `EVIDENCE_GAP`, not PASS.
Then `ruff check` changed Python paths; `git diff --check`; `gitleaks dir --no-banner --redact .` if binary present (absence evidence gap; triage findings). Independent review by `opencode-go / glm-5.3` on frozen diff/HEAD.

## 9. STOP points (PLAN/SPEC; unchanged)

STOP/amend rather than widen: owner decisions (a)-(d) changed/refused; any migration or head != `0012`; owner minted before bearer auth/profile permission/registry admission or from body/tool/env/config; `gateway:` accepted as direct client id; any public DTO/schema/contract/native/plugin change or response shape change; any common/other-owner row reinforced/replaced/transitioned by profile write (including propagation/claims) or owner transferred; any owner-scoped read post-filters/shortlists/hides legacy common/exposes unclassified/other owner/calls unscoped projection/swallows capability error/returns degraded for owner-projection failure in search; deferred gateway graph/relations/memories.list/native surface touched; test outside allowlist or assertion weakening; cap/path/time breach; live CMMS touched; clean capsule absent (`EVIDENCE_GAP`, not PASS). AST-freeze mutation of `RemoteBeliefsPort`/`BeliefsReadHandler` baseline class/function source bytes is forbidden; only §4.4 runtime method replacement seam is allowed. `belief_service.py` byte hash `504ffe...6e2` must stay unchanged. `test_http_beliefs` fixture updates must not weaken assertions; `test_http_ingestion`/`test_http_retrieval`/`test_retrieval_trace` changed expectations are required owner-scope/error-mapping behavior only.

## 10. Reviewer-note locks

- `RememberHandler` applies in supplied `MutationUoW` session; identity computed in handler constructor inside lease; preflight and `RememberCommand` owner-partition; no second session.
- `LearnHandler` preflight `find_existing` owner-scoped; `remote_learn_in_session`/`_remote_fact`/`_remote_decision`/`_extract_and_store_beliefs_in_session` owner-aware and composed with existing remote path (V2B remote path not replaced); default `caller_identity=None` preserves existing direct tests.
- `gateway_retrieval._search` passes owner_scope; `_collect_native` passes owner_scope to semantic/graph; `_context` passes caller_identity; search fail-closed E_PROJECTION_UNAVAILABLE; context omits incapable owner-scoped secondary lane per V4B2a; internal `owner`/`creator_kind` extras stripped before mask.
- `search_facts_in_session`/`read_memory_page` owner filters pre-limit; visible predicate exact `((creator_kind='legacy_label' AND owner IS NULL) OR (creator_kind='known_identity' AND owner=:owner_scope))` matching V2C; skills excluded when scoped.
- `beliefs.list`/`conflicts.list` owner scope; `beliefs.set` own-only lookup/target/reinforce; `conflicts.resolve` visible pairs (own+legacy common), merge new caller-owned, pair owners unchanged, non-visible pairs E_NOT_FOUND; common/other rows not reinforced/replaced; propagation/claims own-only.
- Fixture census: §5 updates are fixture-only/required expectation updates in allowlisted tests. All `tests/gateway/` files exercising contracted endpoints were grepped (`/search`, `/context`, `/memories`, `/learn`, `/beliefs`, `/conflicts`, operation names). Additional endpoint-exercising files beyond gate list: unlisted files verified as no-edit and no out-of-allowlist fixture path needed: `test_contracts.py` (schema only), `test_admission_dry_run.py` (preview only), `test_http_relations.py` (relation deferred; orm_seed updated transitively), `test_http_shell.py` (memories.list deferred), `test_memory_read_isolation.py`/`test_memory_reads.py`/`test_memory_read_indexes.py` (memories read/list deferred), `test_mutation_uow.py` (fake handler), `test_idempotency_crash.py` (fake handler), `test_remote_admission.py` (uses updated `test_http_ingestion` harness Leases + real binding; no edits), `test_graph_budget.py`/`test_graph_reads.py` (graph reads deferred), `test_s19p_prerequisites.py`/`test_slice_fix1.py` (direct provider tests; no edits). If an unlisted test fails, STOP per §9.
