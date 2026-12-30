# CMMS-OWNER-TAGS-V5 — S2 DETAIL (review candidate, pinned to current HEAD)

**Subject.** `/home/shtorm/projects/cmms-owner-tags-candidate`, clean HEAD `5ebaba26bfd498df74c26129efa3f2c4ded28a13`, root tree `2334a9c69f0dda036a63f178c93626959b8686a9` (docs-only successor of `78d7c22e` tree `5037413ae36c7c42ca645ffeff8af18de43c7808`; only delta is tracked `.dev/cards/CMMS-OWNER-TAGS-V4/REVIEW.md`; product tree unchanged from `781b2077` `4188501b`; V3A product `51d67a22`; V2C `c7302526`; V2B `0e8e9ed`; V2A `22a61bc`; BASE `79bc779`). Frozen V5 card inputs (verified SHA-256): `SPEC.md` `f24dfcad08ddaee8add896574756cf542f77ebcfbd41f80a375cf94ce41fff51`; `PLAN.md` `faac57601a3588c92e325333b11c4698df4820372c16f97c7c0904860171c1eb`; `ORCHESTRATION_PLAN.md` `2051f8ca26a189cb13a0ed52b3ab6dbebbaf0c328c18a84f0a67d4224260a2ad`. V5 PLAN independently APPROVED by `opencode-go / glm-5.3`.

**This file is DETAIL only, not IMPL authorization.** No product/test/contract/migration edits and no commits in this stage. Only `.dev/cards/CMMS-OWNER-TAGS-V5/DETAIL.md` is authored here; the V5 card directory is the only untracked path in the subject. After DETAIL APPROVE: implementation route `opencode-go / deepseek-v4.1-flash`; independent DETAIL/code reviewer `opencode-go / glm-5.3`; verify observed provider/model and never substitute silently.

**Caps and V4A-landing scope delta (explicit).** PLAN allowlist is 21 paths (PLAN delta applied after V4A landed), ≤1400 net product+test LOC incl. contract JSON deltas, ≤6 active-work hours (reviews/waits excluded), migration `0012` only. V4A landed after PLAN approval and added a new HEAD-`0011` pin at `tests/test_v4_entrypoint_eligibility.py:512-547` (`test_v4_head_0011_no_migration_delta`). That test asserts accepted revision `0011`, alembic head `0011`, no `0012_pending_conflicts.py`, and empty git diff/untracked under `alembic/versions` + `migrations/versions`; it WILL fail when V5 adds `0012` and is explicitly run in PLAN gate (a). DETAIL therefore locks the minimal edit to that test as the **21st path** (scope amendment recorded in SPEC/PLAN: 20 paths + `tests/test_v4_entrypoint_eligibility.py`, caps otherwise unchanged ≤1400 LOC / ≤6h).

## Verified base state at current HEAD 5ebaba26 (all cites re-checked here)

- **Migration head is `0011`; single DAG over two version locations.** `alembic/versions/0011_canonical_tags.py:12-13` (`revision="0011"`, `down_revision="0010"`); `alembic/versions/` has `0001..0011`; `migrations/versions/` has 5 legacy files; `alembic.ini` configures `alembic/versions` + `migrations/versions`. Current pins: `src/memory_server/profile_migration.py:359` comment single head `0011`, `:374` `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0011"})`; `tests/test_pr3_migration_graph.py:20` `HEAD="0011"`, `:135-143` `_snapshot` skip set at `:139` is `{"tags","tag_aliases","belief_tags"}`, `:291` `"0011 (head)"`; `tests/test_profile_migration.py:2142` `frozenset({"0011"})`, `:7116` `INSERT INTO alembic_version VALUES ('0011')`, `:7258` `snapshot_revision == "0011"`; `tests/test_migration_decision_context.py:38` `_HEAD="0011"`; `tests/gateway/test_relation_versions.py:1156` `frozenset({"0011"})`; `tests/gateway/test_online_rebuild.py:29,470` `INSERT ... ('0011')`, `:890` `[("ok","0011",[])]`; **new V4A pin** `tests/test_v4_entrypoint_eligibility.py:512-547` (head pin at `:519,521`, version file list `:522-534`, delta loop `:542-547`). `tests/test_v3_canonical_tags.py` pins explicit `0010`/`0011` migration targets only (not head), so those tests stay green at head `0012`; `tests/test_sqlite_provider.py:425` derives head from `alembic.ini`.
- **Current public MCP tool inventory is 17; `tag` is last.** Live list at this HEAD is `['ping','search','get_context','remember','learn','semantic_search','graph_search','add_relation','invalidate','route','audit','metrics','set_belief','get_belief','resolve_conflict','reflect','tag']`; all-tools schema SHA-256 `9030e6f67b5e2c2856cb8ce9c91592e3cd7267a3b408ba0a44e3469bf28e49dd`; `tag` descriptor SHA-256 `92c7f2154e854aef092cf96d1a854eb666fa54f5f1ccfe93accc082622f0cffb`; `tag` docstring `"Manage canonical belief tags: resolve, create, rename, or add an alias."`. V4A added `all_owners` to exactly six route/read tools (`search,get_context,get_belief,route,semantic_search,graph_search`) and `tests/test_v4_entrypoint_eligibility.py`. `tests/test_mcp_contract_parity.py:28-46` `EXPECTED_TOOLS` currently ends `..., "reflect", "tag"`. Adding `conflicts` after `tag` yields 18 tools on both `EXPECTED_TOOLS` and `tests/test_runtime_baseline.py:69-73` `EXPECTED_MCP_TOOLS`; `tests/test_v3_canonical_tags.py:604` currently literal `len(names)==17 and names[-3:]==["resolve_conflict","reflect","tag"]`.
- **Normalization / fact schema (unchanged read-only).** `storage/dedup.py:44` `ACTIVE_LIFECYCLE_STATES=("candidate","validated","active")`; `:47-52` `normalize_spo_component` strips outer/collapses internal whitespace **preserving case**; `:54-59` `fact_dedup_key` joins normalized S/P/O with `"\x1f"`. `storage/models/fact.py:20-37` defines `uq_facts_spo_active` on `dedup_key` active-only, `uq_facts_spo_common_active` (unique, owner IS NULL), `uq_facts_owner_spo_active` (unique, owner+dedup_key, owner IS NOT NULL); `:54-58` owner nullable Text + `creator_kind` CHECK; `:60-78` `to_pydantic` sets `_owner`/`_creator_kind`; `:81-101` `from_pydantic` persists them. There is no composite `(subject,predicate)` index; `ix_facts_subject`/`ix_facts_predicate` are single-column legacy indexes. `storage/repositories/fact_repo.py:177-213` `find_existing` does normalized equality after active/owner partition SQL.
- **Fact write seams (current line anchors).** `src/memory_server/services/ingestion_service.py`: `_validate_remember_inputs` `:283-291`; `_owner_scope` `:294-296`; `remember_in_session` `:390-523` (existing reinforce `:410-419`, create `:423-470` with `fact_repo.create` at `:447`, race-loser reinforce `:462-470`, outbox `:509-521`, return `:522`); `learn` `:524-1038` with single write transaction `:707-708`, fact loop `:717-831` (existing reinforce `:721-738`, new fact `:739-758` with create `:758`, race-loser reload/reinforce `:779-801`, receipt/outbox `:804-825`, append `:827-831`); `_remote_fact` `:1325-1384` (existing reinforce `:1338-1349`, create `:1350-1383` with `repo.create` `:1363`, race `:1364-1378`, receipt/outbox `:1379-1382`); `remote_learn_in_session` `:1535-1586` calls `_remote_fact` at `:1556-1558`. Plugin direct writes go through `api.remember`/`api.learn` and therefore the same `remember_in_session`/`learn` seams; gateway `RememberHandler.apply` (`application/remote_ingestion.py:151-202`) goes through `MemoryService.remember_in_session` (`application/memory_service.py:234-254`) → same `remember_in_session`; gateway `LearnHandler.apply` (`remote_ingestion.py:222-279`) → `remote_learn_in_session`.
- **MCP transport/identity anchors.** `src/memory_server/transports/mcp_stdio.py`: `_register_tool` `:521-526`; `_runtime_admitted` `:401-414`; `run` `:1666-1672`; `_request_identity` `:492`; `_DirectMCP.call_tool` `:504-514` (no identity → `CMMS_CLIENT_ID_REQUIRED`); `tag_tool` `:1627-1663` is the template (local repo import, `collector.tool_call`, `provider._get_session()`, commit only on writes, `json.dumps` of plain dict). `contracts/tag.schema.json` is the schema template.
- **Indexed lookup proof (existing `uq_facts_spo_active`, no new facts index).** Probe on a disposable SQLite schema with the real facts DDL/index:
  - SQL: `SELECT id, subject, predicate, object, owner FROM facts WHERE lifecycle_state IN ('candidate','validated','active') AND dedup_key >= ? AND dedup_key < ? AND owner IS NULL ORDER BY id` (prefix `x\x1fy\x1f`, upper `prefix + "\U0010ffff"`).
  - `EXPLAIN QUERY PLAN`: `(4, 0, 153, 'SEARCH facts USING INDEX uq_facts_spo_active (dedup_key>? AND dedup_key<?)')` and `(24, 0, 0, 'USE TEMP B-TREE FOR ORDER BY')`. Same plan with `AND owner IS NOT NULL`. The planner uses the existing partial unique index; `USE TEMP B-TREE FOR ORDER BY` only sorts the small matched set (no facts index added). If implementation cannot reproduce this index scan, STOP/amend.
- **Pending table generated DDL (SQLAlchemy `Base.metadata.create_all` at this venv).** Normalized:
  `CREATE TABLE pending_conflicts ( id TEXT NOT NULL, kind TEXT NOT NULL, common_record_id TEXT NOT NULL, profile_record_id TEXT NOT NULL, profile_owner TEXT NOT NULL, rule TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('open','resolved')), created_at DATETIME NOT NULL, resolved_at DATETIME, reason TEXT, PRIMARY KEY (id) )`
  Indexes: `CREATE UNIQUE INDEX uq_pending_conflicts_pair_rule ON pending_conflicts (kind, common_record_id, profile_record_id, rule)`; `CREATE INDEX ix_pending_conflicts_profile_owner_status ON pending_conflicts (profile_owner, status)`; PK autoindex `sqlite_autoindex_pending_conflicts_1`. `PRAGMA table_xinfo`: `(id,TEXT,notnull=1,pk=1),(kind,TEXT,1,0),(common_record_id,TEXT,1,0),(profile_record_id,TEXT,1,0),(profile_owner,TEXT,1,0),(rule,TEXT,1,0),(status,TEXT,1,0),(created_at,DATETIME,1,0),(resolved_at,DATETIME,0,0),(reason,TEXT,0,0)`. No foreign keys.
- **FastMCP descriptor for the new tool (mcp 1.30.0, verified by prototype).** `conflicts_tool(action: Literal["list","resolve"], status: Literal["open","resolved","all"]="open", conflict_id: str="", reason: str="")` with docstring `"List caller-profile pending conflicts or mark one resolved without modifying memory rows."` generates `title="conflicts_toolArguments"`, `required=["action"]`, properties sorted `action / conflict_id / reason / status`, action enum `["list","resolve"]`, status enum `["open","resolved","all"]` default `"open"`, `conflict_id`/`reason` default `""`. `tag` uses the same generation shape.
- **Baseline/environment at this subject (inherited from V4A evidence at product `781b207`; docs-only `78d7c22e` + `5ebaba26` add no product change).** Active shell Python 3.14.9 resolves `mcp 2.x` and cannot import `memory_server.transports.mcp_stdio`; isolated runner must use `/home/shtorm/memory-server/.venv/bin/python` (Python 3.14.7, `mcp 1.30.0`) with `env -i`-style `HOME/TMPDIR/XDG_CACHE_HOME`/`--basetemp` under scratch, `PYTHONPATH=<candidate>/src:<candidate>`, `PYTHONDONTWRITEBYTECODE=1`, `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`, `-p pytest_asyncio.plugin -p no:cacheprovider`. Known baseline to record separately, never claim as new passes: `tests/test_runtime_baseline.py` C00 no-client-id fixture errors (44 at V4A; oracle env absence), `tests/test_mcp_contract_parity.py` C00 oracle comparisons skipped when `CMMS_C00_ORACLE` absent, `tests/test_v1_owner_identity.py` two env-gated nodes absent clean capsule (`EVIDENCE_GAP`, not PASS), `tests/test_cmms_series_review_gates.py` pre-existing f1 pair, `profile_migration` s204/s304 + `E_WRITER_STATE_UNKNOWN` flakes, `test_bulk_import_is_not_published_as_a_new_tool` (AST scanner ignores `@_register_tool`, so adding `conflicts` does not change its 16-name set), gitleaks pre-existing canary finding. V4A group A `tests/test_v4_entrypoint_eligibility.py` passed 6 nodes at `781b207`; V5's D12 edit re-pins its head node.

## Editable paths and hard boundaries

PLAN 21 paths (exact, no slack): product (10): **new** `alembic/versions/0012_pending_conflicts.py`, **new** `storage/models/pending_conflict.py`, `storage/models/__init__.py`, `storage/dedup.py`, **new** `storage/repositories/conflict_repo.py`, `storage/repositories/__init__.py`, `src/memory_server/services/ingestion_service.py`, `src/memory_server/transports/mcp_stdio.py`, `src/memory_server/profile_migration.py`, **new** `contracts/conflicts.schema.json`; tests/pins (11): **new** `tests/test_v5_pending_conflicts.py`, `tests/test_pr3_migration_graph.py`, `tests/test_profile_migration.py`, `tests/test_migration_decision_context.py`, `tests/gateway/test_relation_versions.py`, `tests/gateway/test_online_rebuild.py`, `tests/test_mcp_contract_parity.py`, `tests/test_runtime_baseline.py`, `tests/test_v1_owner_identity.py`, `tests/test_v3_canonical_tags.py`. **V4A-landing amendment (21st):** `tests/test_v4_entrypoint_eligibility.py` (only lines `512-547` head-pin node). Everything else read-only, especially `storage/models/fact.py`, `storage/models/belief.py`, `storage/models/decision.py`, `storage/models/tag.py`, `storage/repositories/fact_repo.py`, all historical migrations `0001..0011`, `migrations/versions/*`, `api/reflect.py`, `application/remote_ingestion.py`, `application/memory_service.py`, `application/belief_service.py`, providers/plugins/native/gateway routes/DTOs, `tests/fixtures/runtime_contracts.json`, plugin-dist, `/home/shtorm/memory-server-dev`, and any V4 card files. No dependency additions, live CMMS, push/deploy/commit/production migration. STOP points are PLAN/SPEC STOP list; additionally STOP if the 21st-path amendment is refused, if a read-only suite needs edits beyond these pins, or if any behavior below cannot be implemented as written.

## 1. Pending ORM model and export (`storage/models/pending_conflict.py`, `storage/models/__init__.py`)

Create `storage/models/pending_conflict.py` exactly:

```python
"""Pending owner-conflict ORM model."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, Text
from sqlalchemy.orm import Mapped, mapped_column

from storage.base import Base


class PendingConflictORM(Base):
    """Durable pending conflict between a common fact and a profile fact."""

    __tablename__ = "pending_conflicts"
    __table_args__ = (
        Index(
            "uq_pending_conflicts_pair_rule",
            "kind",
            "common_record_id",
            "profile_record_id",
            "rule",
            unique=True,
        ),
        Index("ix_pending_conflicts_profile_owner_status", "profile_owner", "status"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    kind: Mapped[str] = mapped_column(Text, nullable=False)
    common_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    profile_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    profile_owner: Mapped[str] = mapped_column(Text, nullable=False)
    rule: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(
        Text, CheckConstraint("status IN ('open','resolved')"), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
```

Edit `storage/models/__init__.py`: add `from storage.models.pending_conflict import PendingConflictORM  # noqa: F401, E402` (next to the other model imports, alphabetical before `receipt`/`relation`) and add `"PendingConflictORM",` to `__all__`.

## 2. Migration `alembic/versions/0012_pending_conflicts.py` (new)

Follow 0011 style; exact code:

```python
"""Install the durable pending_conflicts table for owner fact conflicts."""

from __future__ import annotations

from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None

_TABLE = "pending_conflicts"
_TABLE_DDL = {
    "pending_conflicts": (
        "CREATE TABLE pending_conflicts (\n"
        "\tid TEXT NOT NULL, \n"
        "\tkind TEXT NOT NULL, \n"
        "\tcommon_record_id TEXT NOT NULL, \n"
        "\tprofile_record_id TEXT NOT NULL, \n"
        "\tprofile_owner TEXT NOT NULL, \n"
        "\trule TEXT NOT NULL, \n"
        "\tstatus TEXT NOT NULL CHECK (status IN ('open','resolved')), \n"
        "\tcreated_at DATETIME NOT NULL, \n"
        "\tresolved_at DATETIME, \n"
        "\treason TEXT, \n"
        "\tPRIMARY KEY (id)\n"
        ")"
    ),
}
_INDEX_DDL = {
    "uq_pending_conflicts_pair_rule": (
        "CREATE UNIQUE INDEX uq_pending_conflicts_pair_rule "
        "ON pending_conflicts (kind, common_record_id, profile_record_id, rule)"
    ),
    "ix_pending_conflicts_profile_owner_status": (
        "CREATE INDEX ix_pending_conflicts_profile_owner_status "
        "ON pending_conflicts (profile_owner, status)"
    ),
}
_INDEX_ORDER = (
    "uq_pending_conflicts_pair_rule",
    "ix_pending_conflicts_profile_owner_status",
)
_TABLE_INDEXES = {
    "pending_conflicts": {
        "sqlite_autoindex_pending_conflicts_1",
        "uq_pending_conflicts_pair_rule",
        "ix_pending_conflicts_profile_owner_status",
    },
}
_COLUMNS = {
    "pending_conflicts": (
        ("id", "TEXT", 1, 1),
        ("kind", "TEXT", 1, 0),
        ("common_record_id", "TEXT", 1, 0),
        ("profile_record_id", "TEXT", 1, 0),
        ("profile_owner", "TEXT", 1, 0),
        ("rule", "TEXT", 1, 0),
        ("status", "TEXT", 1, 0),
        ("created_at", "DATETIME", 1, 0),
        ("resolved_at", "DATETIME", 0, 0),
        ("reason", "TEXT", 0, 0),
    ),
}


def _norm_sql(sql: str) -> str:
    return " ".join(sql.split())


def _begin(conn) -> None:
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _table_sql(conn, name: str) -> str:
    return conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).scalar_one()


def _table_exists(conn, name: str) -> bool:
    return (
        conn.exec_driver_sql(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).scalar_one()
        > 0
    )


def _require_facts(conn) -> None:
    if not _table_exists(conn, "facts"):
        raise RuntimeError("0012 requires facts table")


def _shape_ok(conn, name: str) -> bool:
    if not _table_exists(conn, name) or _norm_sql(_table_sql(conn, name)) != _norm_sql(
        _TABLE_DDL[name]
    ):
        return False
    indexes = {str(r[1]) for r in conn.exec_driver_sql(f"PRAGMA index_list('{name}')").fetchall()}
    if sorted(indexes) != sorted(_TABLE_INDEXES[name]):
        return False
    for index_name in _TABLE_INDEXES[name]:
        if index_name.startswith("sqlite_autoindex_"):
            continue
        sql = conn.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (index_name,)
        ).scalar_one_or_none()
        if sql is None or _norm_sql(sql) != _norm_sql(_INDEX_DDL[index_name]):
            return False
    columns = [
        (str(r[1]), str(r[2]), int(r[3]), int(r[5]))
        for r in conn.exec_driver_sql(f"PRAGMA table_xinfo('{name}')").fetchall()
    ]
    return columns == list(_COLUMNS[name])


def upgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_facts(conn)
    if not _table_exists(conn, _TABLE):
        conn.exec_driver_sql(_TABLE_DDL[_TABLE])
        for index_name in _INDEX_ORDER:
            conn.exec_driver_sql(_INDEX_DDL[index_name])
    elif not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 incompatible pending conflict schema")
    if not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 failed to install pending conflict schema")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    if not _table_exists(conn, _TABLE) or not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 incompatible pending conflict schema")
    conn.exec_driver_sql(f"DROP TABLE {_TABLE}")
    if _table_exists(conn, _TABLE):
        raise RuntimeError("0012 downgrade did not remove pending conflict table")
```

Behavior locks: absent table+indexes create atomically in the caller's transaction; exact shape (precreated by `Base.metadata.create_all` or second upgrade) is a no-op; partial/wrong table, wrong CHECK, missing/extra/wrong index fails closed with `RuntimeError("0012 incompatible pending conflict schema")` and no memory-row changes; `facts` table required (`0012 requires facts table`); downgrade exact-shape only, drops only `pending_conflicts` (indexes auto-drop) and never touches memory rows; **no historical backfill**: migration creates an empty table; pre-existing conflicting rows that predate `0012` produce no pending rows and surface only on the next write/reinforcement of one side after `0012`. Use `_begin` before all DDL so injected DDL faults roll back (verified pattern in 0011).

## 3. Boolean helper (`storage/dedup.py`)

Append after `normalize_spo_component` (before `fact_dedup_key`), exact:

```python
def fact_boolean_value(value: object) -> bool | None:
    """Return True/False only for strict textual booleans; otherwise None."""
    text = "" if value is None else str(value).strip().casefold()
    if text == "true":
        return True
    if text == "false":
        return False
    return None
```

**Case-preserving normalization note (locked):** `normalize_spo_component` remains the single S/P normalization for conflict matching and dedup keys: it strips outer/collapses internal whitespace and preserves case. Therefore `"Flag"` and `"flag"` are different S/P values; conflict equivalence requires equal normalized S/P exactly (plus active rows, opposite partitions, strictly boolean opposite O). Do not casefold S/P. Boolean objects are the only case-insensitive token (`strip().casefold()` → `'true'`/`'false'`); internal whitespace in objects is NOT collapsed by the boolean helper (`"t rue"` is non-boolean). `" True "`/`"FALSE"` are recognized.

## 4. `ConflictRepository` (`storage/repositories/conflict_repo.py` new; export)

Create exact module (constants `KIND_FACT="fact"`, `RULE_FACT_BOOL_V1="fact-bool-v1"`):

```python
"""Durable pending-conflict storage, detection, listing, and mark-only resolve."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from storage.dedup import ACTIVE_LIFECYCLE_STATES, fact_boolean_value, normalize_spo_component
from storage.models.fact import FactORM
from storage.models.pending_conflict import PendingConflictORM

KIND_FACT = "fact"
RULE_FACT_BOOL_V1 = "fact-bool-v1"
STATUSES = ("open", "resolved", "all")

_COUNTERPART_SQL = (
    "SELECT id, subject, predicate, object, owner FROM facts "
    f"WHERE lifecycle_state IN ({','.join(repr(s) for s in ACTIVE_LIFECYCLE_STATES)}) "
    "AND dedup_key >= :prefix AND dedup_key < :upper "
)
_PROFILE_COUNTERPARTS_SQL = text(_COUNTERPART_SQL + "AND owner IS NOT NULL ORDER BY id")
_COMMON_COUNTERPARTS_SQL = text(_COUNTERPART_SQL + "AND owner IS NULL ORDER BY id")


def _invalid(message: str) -> ValueError:
    return ValueError("E_CONFLICT_INVALID: " + message)


def _not_found(conflict_id: str) -> ValueError:
    return ValueError("E_CONFLICT_NOT_FOUND: conflict not found: " + conflict_id)


def _stamp(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc).isoformat()
    return value.astimezone(timezone.utc).isoformat()


def _row_payload(row: Any) -> dict[str, Any]:
    return {
        "id": str(row.id),
        "kind": str(row.kind),
        "rule": str(row.rule),
        "status": str(row.status),
        "common_record_id": str(row.common_record_id),
        "profile_record_id": str(row.profile_record_id),
        "profile_owner": str(row.profile_owner),
        "subject": str(row.subject),
        "predicate": str(row.predicate),
        "common_object": str(row.common_object),
        "profile_object": str(row.profile_object),
        "created_at": _stamp(row.created_at),
        "resolved_at": _stamp(row.resolved_at),
        "reason": None if row.reason is None else str(row.reason),
    }


def _conflict_columns(common, profile):
    return (
        PendingConflictORM.id.label("id"),
        PendingConflictORM.kind.label("kind"),
        PendingConflictORM.rule.label("rule"),
        PendingConflictORM.status.label("status"),
        PendingConflictORM.common_record_id.label("common_record_id"),
        PendingConflictORM.profile_record_id.label("profile_record_id"),
        PendingConflictORM.profile_owner.label("profile_owner"),
        common.subject.label("subject"),
        common.predicate.label("predicate"),
        common.object.label("common_object"),
        profile.object.label("profile_object"),
        PendingConflictORM.created_at.label("created_at"),
        PendingConflictORM.resolved_at.label("resolved_at"),
        PendingConflictORM.reason.label("reason"),
    )


class ConflictRepository:
    KIND_FACT = KIND_FACT
    RULE_FACT_BOOL_V1 = RULE_FACT_BOOL_V1

    def __init__(self, session: AsyncSession):
        self._session = session

    async def record_fact_write(
        self,
        *,
        fact_id: str,
        subject: str,
        predicate: str,
        object: object,
        owner: str | None,
    ) -> None:
        written_boolean = fact_boolean_value(object)
        if written_boolean is None:
            return
        normalized_subject = normalize_spo_component(subject)
        normalized_predicate = normalize_spo_component(predicate)
        prefix = normalized_subject + "\x1f" + normalized_predicate + "\x1f"
        upper = prefix + "\U0010ffff"
        query = _COMMON_COUNTERPARTS_SQL if owner is not None else _PROFILE_COUNTERPARTS_SQL
        rows = (await self._session.execute(query, {"prefix": prefix, "upper": upper})).all()
        now = datetime.now(timezone.utc)
        for row in rows:
            if normalize_spo_component(row.subject) != normalized_subject:
                continue
            if normalize_spo_component(row.predicate) != normalized_predicate:
                continue
            if fact_boolean_value(row.object) != (not written_boolean):
                continue
            if owner is None:
                common_record_id = fact_id
                profile_record_id = str(row.id)
                profile_owner = str(row.owner)
            else:
                common_record_id = str(row.id)
                profile_record_id = fact_id
                profile_owner = owner
            stmt = (
                sqlite_insert(PendingConflictORM)
                .values(
                    id=str(uuid.uuid4()),
                    kind=KIND_FACT,
                    common_record_id=common_record_id,
                    profile_record_id=profile_record_id,
                    profile_owner=profile_owner,
                    rule=RULE_FACT_BOOL_V1,
                    status="open",
                    created_at=now,
                    resolved_at=None,
                    reason=None,
                )
                .on_conflict_do_nothing(
                    index_elements=["kind", "common_record_id", "profile_record_id", "rule"]
                )
            )
            await self._session.execute(stmt)

    async def list_conflicts(
        self, profile_owner: str | None, *, status: str = "open"
    ) -> list[dict[str, Any]]:
        if status not in STATUSES:
            raise _invalid("status must be one of: open, resolved, all")
        if profile_owner is None:
            return []
        common = aliased(FactORM, name="common_fact")
        profile = aliased(FactORM, name="profile_fact")
        stmt = (
            select(*_conflict_columns(common, profile))
            .select_from(PendingConflictORM)
            .outerjoin(common, common.id == PendingConflictORM.common_record_id)
            .outerjoin(profile, profile.id == PendingConflictORM.profile_record_id)
            .where(PendingConflictORM.profile_owner == profile_owner)
        )
        if status != "all":
            stmt = stmt.where(PendingConflictORM.status == status)
        stmt = stmt.order_by(PendingConflictORM.created_at.asc(), PendingConflictORM.id.asc())
        rows = (await self._session.execute(stmt)).all()
        return [_row_payload(row) for row in rows]

    async def resolve_conflict(
        self, conflict_id: str, reason: str, *, profile_owner: str | None
    ) -> dict[str, Any]:
        if not isinstance(conflict_id, str) or not conflict_id.strip():
            raise _invalid("conflict_id must be a non-empty string")
        if not isinstance(reason, str) or not reason.strip():
            raise _invalid("reason must be a non-empty string")
        if profile_owner is None:
            raise _not_found(conflict_id)
        orm = await self._session.get(PendingConflictORM, conflict_id)
        if orm is None or orm.profile_owner != profile_owner:
            raise _not_found(conflict_id)
        if orm.status == "open":
            orm.status = "resolved"
            orm.resolved_at = datetime.now(timezone.utc)
            orm.reason = reason
            await self._session.flush()
        payload = await self._load_conflict(conflict_id)
        if payload is None:
            raise _not_found(conflict_id)
        return payload

    async def _load_conflict(self, conflict_id: str) -> dict[str, Any] | None:
        common = aliased(FactORM, name="common_fact")
        profile = aliased(FactORM, name="profile_fact")
        stmt = (
            select(*_conflict_columns(common, profile))
            .select_from(PendingConflictORM)
            .outerjoin(common, common.id == PendingConflictORM.common_record_id)
            .outerjoin(profile, profile.id == PendingConflictORM.profile_record_id)
            .where(PendingConflictORM.id == conflict_id)
        )
        row = (await self._session.execute(stmt)).first()
        return None if row is None else _row_payload(row)
```

Key semantics locked: same session/no commit; `INSERT ... ON CONFLICT(kind, common_record_id, profile_record_id, rule) DO NOTHING` (SQLAlchemy SQLite `sqlite_insert...on_conflict_do_nothing`); fresh UUID per attempted pair, one `now` per write; existing resolved rows never reopened/duplicated because unique key covers lifetime and no-update on conflict; no updates to `facts`/`outbox_entries`/`receipts`; list filters caller `profile_owner` and optional status (`all` no status filter), joins facts for `subject`/`predicate` from common fact, `common_object` from common fact, `profile_object` from profile fact, orders `(created_at, id)` ascending; `profile_owner=None` list returns `[]` (after status validation), resolve raises `E_CONFLICT_NOT_FOUND`; resolve preconditions exact `conflict_id` non-empty stripped / `reason` non-empty stripped else `E_CONFLICT_INVALID`; not owned/missing `E_CONFLICT_NOT_FOUND`; already resolved returns original unchanged; open updates only `status/resolved_at/reason` (reason stored verbatim after strip-check); output dict key order/fields exactly as `_row_payload` above and timestamps ISO-8601 with UTC offset (`+00:00`). Export: add `from storage.repositories.conflict_repo import ConflictRepository` and `"ConflictRepository",` to `storage/repositories/__init__.py`.

## 5. Write-seam wiring (`src/memory_server/services/ingestion_service.py`)

Add `ConflictRepository,` to the existing `from storage.repositories import (...)` block (alphabetically after `BeliefRepository`). Add module-private helper immediately after `_owner_scope` (`:294-296`):

```python
async def _record_fact_conflicts(session: AsyncSession, fact: Fact) -> None:
    """Insert pending conflict rows for a stored fact in the caller's transaction."""
    await ConflictRepository(session).record_fact_write(
        fact_id=fact.id,
        subject=fact.subject,
        predicate=fact.predicate,
        object=fact.object,
        owner=getattr(fact, "_owner", None),
    )
```

Call it exactly once for every stored fact outcome, in the caller's existing session/transaction, no new session/commit and no try/except hiding DB errors:

1. `remember_in_session` existing-reinforce (`:410-419`): after `stored_fact, stored_receipt = await reinforce_memory_item(...)`, before `return {"receipt": ..., "fact": stored_fact}` add `await _record_fact_conflicts(session, stored_fact)`.
2. `remember_in_session` race-loser (`:462-470`): same call after the `reinforce_memory_item` assignment, before return.
3. `remember_in_session` create success (`:509-522`): after `await outbox_repo.add_entry(...)` (outbox block ends `:521`), before final `return {"receipt": ..., "fact": stored_fact}` add `await _record_fact_conflicts(session, stored_fact)`.
4. `learn` fact-loop existing-reinforce (`:721-738`): after `stored_fact, stored_receipt = await reinforce_memory_item(...)` at `:723-732`, before `facts_result.append(...)` add `await _record_fact_conflicts(session, stored_fact)` (still before `continue`).
5. `learn` race-loser (`:779-801`): after race-loser `reinforce_memory_item` at `:785-794`, before `facts_result.append(...)` add `await _record_fact_conflicts(session, stored_fact)` (still before `continue`).
6. `learn` create success (`:758` create then `:804-825` receipt/outbox): after `await outbox_repo.add_entry(...)` block `:815-825`, before `facts_result.append(...)` at `:827` add `await _record_fact_conflicts(session, stored_fact)`.
7. `_remote_fact` existing-reinforce (`:1338-1349`): after `item, receipt = await reinforce_memory_item(...)` at `:1340-1347`, before `reinforced.append(str(item.id))` add `await _record_fact_conflicts(session, item)`.
8. `_remote_fact` race-loser (`:1364-1378`): after `item, receipt = await reinforce_memory_item(...)` at `:1369-1376`, before `reinforced.append(str(item.id))` add `await _record_fact_conflicts(session, item)`.
9. `_remote_fact` create success (`:1350-1383`): after `await _outbox(...)` at `:1380-1382`, before final `return item, receipt` add `await _record_fact_conflicts(session, item)`.

No changes to response dicts/keys/model dumps, receipts, outbox payloads/counts, common row selection/writes, owner assignment, or low-level repositories. `_record_fact_conflicts` reads `stored_fact`/`item` returned by `FactRepository.create`/`reinforce_memory_item` (which use `FactORM.to_pydantic` and preserve `_owner` at `storage/models/fact.py:76-77`), so common writes check profile rows and profile writes check common rows.

## 6. `conflicts` MCP tool (`src/memory_server/transports/mcp_stdio.py`)

Append after `tag_tool` (`:1627-1663`) and before `run()` (`:1666`), exact:

```python
@_register_tool(name="conflicts")
@_runtime_admitted
async def conflicts_tool(
    action: Literal["list", "resolve"],
    status: Literal["open", "resolved", "all"] = "open",
    conflict_id: str = "",
    reason: str = "",
) -> str:
    """List caller-profile pending conflicts or mark one resolved without modifying memory rows."""
    from storage.repositories.conflict_repo import ConflictRepository

    collector = get_collector()
    with collector.tool_call("conflicts") as _ctx:
        if action not in ("list", "resolve"):
            raise ValueError("E_CONFLICT_INVALID: action must be one of: list, resolve")
        identity = _request_identity.get()
        caller = identity.canonical if identity is not None else None
        provider = await _get_provider()
        async with await provider._get_session() as session:
            repo = ConflictRepository(session)
            if action == "list":
                conflicts = await repo.list_conflicts(caller, status=status)
                return json.dumps({"status": "ok", "conflicts": conflicts})
            conflict = await repo.resolve_conflict(conflict_id, reason, profile_owner=caller)
            await session.commit()
            return json.dumps({"status": "resolved", "conflict": conflict})
```

Do not modify any existing tool signature/docstring/body. No identity/owner/limit argument; `profile_owner` comes only from `_request_identity.get()` canonical. List never commits; resolve commits only after mark update; resolve never modifies any memory row (facts/decisions/beliefs/outbox/receipts/evidence); no identity → `list` returns `{"status":"ok","conflicts":[]}` and `resolve` raises `E_CONFLICT_NOT_FOUND` (no caller-owned row); no `all_owners`/admin surface.

## 7. Contract `contracts/conflicts.schema.json` (new)

Exact file:

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://memory-server.nousresearch.com/contracts/conflicts.schema.json",
  "title": "conflicts — MCP Tool Schema",
  "description": "List caller-profile pending conflicts or mark one resolved without modifying memory rows.",
  "version": "1.0.0",
  "api_version": "1.0.0",
  "schema_version": "1.0.0",

  "tool": {
    "name": "conflicts",
    "description": "List caller-profile pending conflicts or mark one resolved without modifying memory rows."
  },

  "input": {
    "type": "object",
    "properties": {
      "action": {
        "type": "string",
        "enum": ["list", "resolve"],
        "description": "Operation to perform"
      },
      "conflict_id": {
        "type": "string",
        "description": "Pending conflict ID for resolve",
        "default": ""
      },
      "reason": {
        "type": "string",
        "description": "Non-empty resolution reason for resolve",
        "default": ""
      },
      "status": {
        "type": "string",
        "enum": ["open", "resolved", "all"],
        "description": "Status filter for list",
        "default": "open"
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
        "enum": ["ok", "resolved"]
      },
      "conflicts": {
        "type": "array",
        "items": { "$ref": "#/definitions/conflict" }
      },
      "conflict": {
        "oneOf": [
          { "$ref": "#/definitions/conflict" },
          { "type": "null" }
        ]
      }
    },
    "required": ["status"],
    "additionalProperties": false
  },

  "definitions": {
    "conflict": {
      "type": "object",
      "properties": {
        "id": { "type": "string" },
        "kind": { "type": "string", "enum": ["fact"] },
        "rule": { "type": "string", "enum": ["fact-bool-v1"] },
        "status": { "type": "string", "enum": ["open", "resolved"] },
        "common_record_id": { "type": "string" },
        "profile_record_id": { "type": "string" },
        "profile_owner": { "type": "string" },
        "subject": { "type": "string" },
        "predicate": { "type": "string" },
        "common_object": { "type": "string" },
        "profile_object": { "type": "string" },
        "created_at": { "type": "string", "format": "date-time" },
        "resolved_at": { "type": ["string", "null"], "format": "date-time" },
        "reason": { "type": ["string", "null"] }
      },
      "required": [
        "id", "kind", "rule", "status", "common_record_id", "profile_record_id",
        "profile_owner", "subject", "predicate", "common_object", "profile_object",
        "created_at", "resolved_at", "reason"
      ],
      "additionalProperties": false
    }
  },

  "errors": {
    "$ref": "common.schema.json#/definitions/error_envelope"
  }
}
```

## 8. Head `0012` pin edits (exact minimal changes)

- `src/memory_server/profile_migration.py:359`: comment word `0011` → `0012`; `:374`: `ACCEPTED_SQLITE_SCHEMA_REVISIONS = frozenset({"0012"})`.
- `tests/test_pr3_migration_graph.py:20`: `HEAD = "0012"`; `:139` skip set add `"pending_conflicts"` → `{"tags", "tag_aliases", "belief_tags", "pending_conflicts"}` (keep `# noqa: E501`); `:291`: `assert "0012 (head)" in run.stdout`.
- `tests/test_profile_migration.py:2142`: `assert heads == frozenset({"0012"}), heads`; `:7116`: `INSERT INTO alembic_version VALUES ('0012');`; `:7258`: `assert verdict.snapshot_revision == "0012"`.
- `tests/test_migration_decision_context.py:38`: `_HEAD = "0012"`.
- `tests/gateway/test_relation_versions.py:1156`: `... == frozenset({"0012"})`.
- `tests/gateway/test_online_rebuild.py:29,470`: `INSERT INTO alembic_version VALUES ('0012')`; `:890`: `assert observations == [("ok", "0012", [])], "S20A_SNAPSHOT: integrity/revision"`.
- `tests/test_v4_entrypoint_eligibility.py:512-547` (V4A-landing amendment; only this node): rename function line 512 `test_v4_head_0011_no_migration_delta` → `test_v4_head_0012_migration_delta`; line 519 `frozenset({"0012"})`; line 521 `["0012"]`; line 533 add `"0012_pending_conflicts.py",` as next list item; replace the lines 542-547 no-delta loop with allowed-only assertion:
```python
    allowed = {"alembic/versions/0012_pending_conflicts.py"}
    for args in (
        ["git", "diff", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "diff", "--cached", "--name-only", "HEAD", "--", "alembic/versions", "migrations/versions"],
        ["git", "ls-files", "--others", "--exclude-standard", "--", "alembic/versions", "migrations/versions"],
    ):
        changed = set(subprocess.check_output(args, cwd=root, text=True).strip().splitlines())
        assert changed <= allowed
```
No other edits to that file (its all_owners/contract assertions remain valid because `conflicts` has no `all_owners`).

## 9. Inventory / contract pin edits

- `tests/test_mcp_contract_parity.py:28-46`: append `"conflicts",` after `"tag",` inside `EXPECTED_TOOLS`. Keep `HAPPY_CASES`/`INVALID_CASES` unchanged (V3A template; fixture JSON untouched).
- `tests/test_v3_canonical_tags.py` node 5 only: line 604 → `assert len(names) == 18 and names[-4:] == ["resolve_conflict", "reflect", "tag", "conflicts"]`; contract file list lines 611-615 insert `"conflicts.schema.json"` between `"common.schema.json"` and `"get_belief.schema.json"` (alphabetical sorted list). No other edits in that file.
- `tests/test_v1_owner_identity.py`: `_seed` matrix line 202 append `"conflicts": {"action": "list"},` after `"tag": ...`; line 413 `_CONTRACT_STRIPPED = frozenset({"tag", "conflicts"})`. No other edits (`_wire` `:466` already validates stripped tools against live schema).
- `tests/test_runtime_baseline.py` (current anchors):
  - Append `"conflicts",` after `"tag",` in `EXPECTED_MCP_TOOLS` `:69-73`; update comment `:68` to describe 16 historical + tag + conflicts if desired.
  - Add after `TAG_TOOL_SCHEMA`:
```python
CONFLICTS_TOOL_SCHEMA = {
    "name": "conflicts",
    "description": "List caller-profile pending conflicts or mark one resolved without modifying memory rows.",
    "input_schema": {
        "properties": {
            "action": {"enum": ["list", "resolve"], "title": "Action", "type": "string"},
            "conflict_id": {"default": "", "title": "Conflict Id", "type": "string"},
            "reason": {"default": "", "title": "Reason", "type": "string"},
            "status": {
                "default": "open",
                "enum": ["open", "resolved", "all"],
                "title": "Status",
                "type": "string",
            },
        },
        "required": ["action"],
        "title": "conflicts_toolArguments",
        "type": "object",
    },
}
```
  - Add after `TAG_HAPPY_OBSERVED` `:132`:
```python
CONFLICTS_HAPPY_KEY = "happy.20.conflicts"
CONFLICTS_HAPPY_OBSERVED = _normalize('{"status": "ok", "conflicts": []}')
```
  - `canonical_mcp_tools` dedented set `:154-157`: add `"conflicts"`.
  - `expected_current_mcp_tools` `:164-168`: replace its two assertions/append with:
```python
    assert [tool["name"] for tool in tools] == list(EXPECTED_MCP_TOOLS[:-2])
    tools.append(deepcopy(TAG_TOOL_SCHEMA))
    assert [tool["name"] for tool in tools] == list(EXPECTED_MCP_TOOLS[:-1])
    tools.append(deepcopy(CONFLICTS_TOOL_SCHEMA))
    assert [tool["name"] for tool in tools] == list(EXPECTED_MCP_TOOLS)
```
  - `expected_current_contract_inventory` after tag additions (`:231-233`) add:
```python
    assert "conflicts.schema.json" not in contracts["files"] and "conflicts" not in tools
    contracts["files"] = sorted([*contracts["files"], "conflicts.schema.json"])
    tools["conflicts"] = ["action", "conflict_id", "reason", "status"]
```
  - `MCP_HAPPY_ARGS` `:283-304` append `("conflicts", {"action": "list"}),` after tag item (index 20 → key `happy.20.conflicts`).
  - `MCP_INVALID_ARGS` `:306-317` add `"conflicts": {"action": 7},`.
  - `test_baseline_provenance...`: line 733 `assert provenance["tool_names"] == list(EXPECTED_MCP_TOOLS[:-2])`; line 734 stays `== "reflect"`; `_build_fixture` provenance `:648` also use `list(EXPECTED_MCP_TOOLS[:-2])` for historical coherence.
  - `test_mcp_stdio_tool_inventory...` `:763-766`: line 764 slice → `EXPECTED_MCP_TOOLS[:-2]`; line 765 full `EXPECTED_MCP_TOOLS` stays.
  - `test_mcp_stdio_call_tool_happy_paths...` `:778-783`: add `if tool == "conflicts":` branch analogous to tag using `CONFLICTS_HAPPY_KEY`/`CONFLICTS_HAPPY_OBSERVED` (`isError is False`, hash self-consistency, return).
  - `test_mcp_stdio_invalid_input...` `:800-804`: add `if tool == "conflicts":` branch asserting `isError is True` and `raw.startswith("Error executing tool conflicts: ")`, return.
  - `test_baseline_snapshots...` `:895`: live key set `{TAG_HAPPY_KEY, "invalid.tag", CONFLICTS_HAPPY_KEY, "invalid.conflicts"}`; after tag assertions `:896-902` add same four checks for conflicts (`observed == CONFLICTS_HAPPY_OBSERVED`, `isError is False`, hash; invalid conflicts `isError is True`, prefix). Fixture digest loop remains over `entries` only.

No fixture JSON edits; no native/plugin-dist schema changes; no `test_application_memory` change (its AST scanner counts only literal `@mcp.tool`, still 16).

## 10. New tests — `tests/test_v5_pending_conflicts.py` (complete executable body)

Create this file exactly (seven SPEC nodes; all synthetic disposable SQLite under pytest `tmp_path`; no live DB/network/LLM):

```python
"""V5: durable pending owner-conflict rows and minimal conflicts MCP tool."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from jsonschema import Draft202012Validator
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from storage.dedup import normalize_spo_component
from storage.models import Base, PendingConflictORM
from storage.repositories import ConflictRepository

from memory_server.api.remember import remember as api_remember
from memory_server.application.contracts import DirectCallerIdentity
from memory_server.application.remote_ingestion import LearnPlan
from memory_server.models import Belief, Decision, Evidence, Fact
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.services.ingestion_service import (
    MemoryIngestionService,
    remote_learn_in_session,
)
from tests.test_pr3_migration_graph import _ini, _run

PROD = Path(__file__).resolve().parents[1]


def _provider(tmp_path, name="memory.db"):
    return SQLiteProvider(f"sqlite+aiosqlite:///{tmp_path / name}", busy_timeout_ms=5000)


def _db_path(provider):
    return provider._url.split("///", 1)[1]


def _version(db):
    with sqlite3.connect(db) as c:
        return [r[0] for r in c.execute("SELECT version_num FROM alembic_version ORDER BY 1")]


def _sub(tmp_path, name):
    d = tmp_path / name
    d.mkdir()
    db = d / "memory.db"
    return db, _ini(d, db)


def _load_migration():
    spec = importlib.util.spec_from_file_location(
        "v5_migration_0012", PROD / "alembic/versions/0012_pending_conflicts.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _pending_shape(db):
    with closing(sqlite3.connect(db)) as c:
        sql = c.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='pending_conflicts'"
        ).fetchone()[0]
        columns = [tuple(r) for r in c.execute("PRAGMA table_xinfo('pending_conflicts')").fetchall()]
        indexes = []
        for row in c.execute("PRAGMA index_list('pending_conflicts')").fetchall():
            name = row[1]
            isql = c.execute(
                "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (name,)
            ).fetchone()
            indexes.append(
                (name, int(row[2]), str(row[3]), " ".join((isql[0] or "").split()) if isql else "")
            )
        fks = sorted(tuple(r) for r in c.execute("PRAGMA foreign_key_list('pending_conflicts')").fetchall())
        return (" ".join(sql.split()), sorted(indexes), columns, fks)


def _rows(db, table):
    with closing(sqlite3.connect(db)) as c:
        c.row_factory = sqlite3.Row
        cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
        order = ", ".join(f'"{name}"' for name in cols)
        return [dict(r) for r in c.execute(f'SELECT * FROM "{table}" ORDER BY {order}')]


def _snapshot(db, tables=("facts", "beliefs", "decisions", "outbox_entries", "receipts", "evidence")):
    return {table: _rows(db, table) for table in tables}


def _pending(db):
    with closing(sqlite3.connect(db)) as c:
        c.row_factory = sqlite3.Row
        return [dict(r) for r in c.execute("SELECT * FROM pending_conflicts ORDER BY created_at, id")]


def _fact(db, fact_id):
    with closing(sqlite3.connect(db)) as c:
        c.row_factory = sqlite3.Row
        row = c.execute("SELECT * FROM facts WHERE id = ?", (fact_id,)).fetchone()
        return None if row is None else dict(row)


def _insert_fact(db, fact_id, *, subject="Migration Sentinel", predicate="flag", object_="false", owner=None):
    dedup_key = "\x1f".join(
        normalize_spo_component(part) for part in (subject, predicate, object_)
    )
    with sqlite3.connect(db) as c:
        c.execute(
            "INSERT INTO facts (id, subject, predicate, object, dedup_key, confidence, source, creator, "
            "created_at, updated_at, verification_status, lifecycle_state, version, owner, creator_kind) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                fact_id, subject, predicate, object_, dedup_key, 1.0, "test", "test",
                "2026-01-01 00:00:00.000000", "2026-01-01 00:00:00.000000",
                "verified", "active", "1", owner, "legacy_label" if owner is None else "known_identity",
            ),
        )


async def _seed_fact(provider, fact_id, *, subject, predicate, object_, owner=None,
                     kind="legacy_label", lifecycle="active"):
    fact = Fact(
        id=fact_id, subject=subject, predicate=predicate, object=object_,
        lifecycle_state=lifecycle,
    )
    fact._owner = owner
    fact._creator_kind = kind
    await provider.create_fact(fact)


def _identity(owner):
    return None if owner is None else DirectCallerIdentity(owner)


async def _write_remember(provider, *, subject, predicate, object_, owner):
    return await api_remember(
        provider, subject=subject, predicate=predicate, object=object_,
        source="v5", caller_identity=_identity(owner),
    )


async def _write_learn(provider, *, subject, predicate, object_, owner):
    payload = {
        "facts": [{"subject": subject, "predicate": predicate, "object": object_, "confidence": 0.95}],
        "decisions": [],
    }
    service = MemoryIngestionService(provider._session_factory)
    return await service.learn(
        "v5 conflict extraction",
        source="v5",
        llm_extractor=lambda _text: payload,
        caller_identity=_identity(owner),
    )


async def _write_remote(provider, *, subject, predicate, object_):
    plan = LearnPlan(
        facts=[{"subject": subject, "predicate": predicate, "object": object_, "confidence": 0.95}],
        decisions=[], skills=[], admission=[],
    )
    async with provider._session_factory() as session:
        async with session.begin():
            return await remote_learn_in_session(
                session, text="v5 remote", source="v5", admitted=plan,
                extract_beliefs=False, min_belief_confidence=0.6, expected_versions={},
            )


@pytest.mark.asyncio
async def test_v5_migration_0012_schema_shape_idempotent_and_downgrade(tmp_path):
    migration = _load_migration()
    assert migration.revision == "0012" and migration.down_revision == "0011"
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0011").returncode == 0
    _insert_fact(db, "m1")
    memory_before = _snapshot(db, ("facts",))
    assert _run(ini, "upgrade", "0012").returncode == 0
    assert _version(db) == ["0012"]
    fresh = tmp_path / "fresh.db"
    engine = create_engine(f"sqlite:///{fresh}")
    Base.metadata.create_all(engine)
    engine.dispose()
    assert _pending_shape(db) == _pending_shape(fresh)
    assert _rows(db, "pending_conflicts") == []
    assert _snapshot(db, ("facts",)) == memory_before
    assert _run(ini, "upgrade", "0012").returncode == 0
    assert _version(db) == ["0012"]

    pre_db, pre_ini = _sub(tmp_path, "precreated")
    assert _run(pre_ini, "upgrade", "0011").returncode == 0
    engine = create_engine(f"sqlite:///{pre_db}")
    PendingConflictORM.__table__.create(engine)
    engine.dispose()
    assert _run(pre_ini, "upgrade", "0012").returncode == 0
    assert _version(pre_db) == ["0012"] and _pending_shape(pre_db) == _pending_shape(fresh)

    partial_db, partial_ini = _sub(tmp_path, "partial")
    assert _run(partial_ini, "upgrade", "0011").returncode == 0
    with sqlite3.connect(partial_db) as c:
        c.execute("CREATE TABLE pending_conflicts (id TEXT NOT NULL PRIMARY KEY)")
    partial_before = _pending_shape(partial_db)
    result = _run(partial_ini, "upgrade", "0012")
    assert result.returncode != 0 and "0012 incompatible pending conflict schema" in result.stderr
    assert _version(partial_db) == ["0011"] and _pending_shape(partial_db) == partial_before

    wrong_db, wrong_ini = _sub(tmp_path, "wrong")
    assert _run(wrong_ini, "upgrade", "0011").returncode == 0
    with sqlite3.connect(wrong_db) as c:
        c.execute(
            migration._TABLE_DDL["pending_conflicts"].replace(
                "IN ('open','resolved')", "IN ('open')"
            )
        )
        for name in ("uq_pending_conflicts_pair_rule", "ix_pending_conflicts_profile_owner_status"):
            c.execute(migration._INDEX_DDL[name])
    wrong_before = _pending_shape(wrong_db)
    result = _run(wrong_ini, "upgrade", "0012")
    assert result.returncode != 0 and "0012 incompatible pending conflict schema" in result.stderr
    assert _version(wrong_db) == ["0011"] and _pending_shape(wrong_db) == wrong_before

    fault_db, fault_ini = _sub(tmp_path, "fault")
    assert _run(fault_ini, "upgrade", "0011").returncode == 0
    _insert_fact(fault_db, "f1")
    fault_before = _snapshot(fault_db, ("facts",))
    fired = []

    def fail_index(conn, cursor, statement, params, context, many):
        if "CREATE INDEX uq_pending_conflicts_pair_rule" in statement and not fired:
            fired.append(statement)
            raise RuntimeError("injected 0012 DDL fault")

    event.listen(Engine, "after_cursor_execute", fail_index)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(fault_ini)), "0012")
    finally:
        event.remove(Engine, "after_cursor_execute", fail_index)
    assert fired and _version(fault_db) == ["0011"]
    assert _snapshot(fault_db, ("facts",)) == fault_before
    with sqlite3.connect(fault_db) as c:
        assert c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='pending_conflicts'"
        ).fetchone()[0] == 0

    down_db, down_ini = _sub(tmp_path, "down")
    assert _run(down_ini, "upgrade", "0011").returncode == 0
    _insert_fact(down_db, "d1")
    snapshot_before = _snapshot(down_db, ("facts",))
    assert _run(down_ini, "upgrade", "0012").returncode == 0
    assert _run(down_ini, "downgrade", "0011").returncode == 0
    assert _version(down_db) == ["0011"]
    with sqlite3.connect(down_db) as c:
        assert c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='pending_conflicts'"
        ).fetchone()[0] == 0
        assert c.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    assert _snapshot(down_db, ("facts",)) == snapshot_before
    assert _run(down_ini, "upgrade", "0012").returncode == 0 and _version(down_db) == ["0012"]

    nofacts_db, nofacts_ini = _sub(tmp_path, "nofacts")
    with sqlite3.connect(nofacts_db) as c:
        c.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)")
        c.execute("INSERT INTO alembic_version VALUES ('0011')")
    result = _run(nofacts_ini, "upgrade", "0012")
    assert result.returncode != 0 and "0012 requires facts table" in result.stderr
    assert _version(nofacts_db) == ["0011"]


@pytest.mark.asyncio
async def test_v5_conflict_detection_both_write_orders_and_both_boolean_directions(tmp_path):
    provider = _provider(tmp_path, "seams.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        cases = (
            (None, "false", "direct:desk-a", " True "),
            ("direct:desk-a", "false", None, " true "),
            (None, "true", "direct:desk-a", " FALSE "),
            ("direct:desk-a", " True ", None, "false"),
        )
        for seam in ("remember", "learn"):
            for index, (first_owner, first_obj, second_owner, second_obj) in enumerate(cases):
                subject_a = f"  V5   {seam} {index}  "
                subject_b = f"V5 {seam} {index}"
                predicate_a = "  flag  now "
                predicate_b = "flag now"
                writer = _write_remember if seam == "remember" else _write_learn
                await writer(provider, subject=subject_a, predicate=predicate_a,
                             object_=first_obj, owner=first_owner)
                first_rows = [
                    row for row in _rows(db, "facts")
                    if normalize_spo_component(row["subject"]) == normalize_spo_component(subject_b)
                ]
                assert len(first_rows) == 1
                first_snapshot = dict(first_rows[0])
                await writer(provider, subject=subject_b, predicate=predicate_b,
                             object_=second_obj, owner=second_owner)
                matched = [
                    row for row in _rows(db, "facts")
                    if normalize_spo_component(row["subject"]) == normalize_spo_component(subject_b)
                ]
                assert len(matched) == 2
                common = next(r for r in matched if r["owner"] is None)
                profile = next(r for r in matched if r["owner"] == "direct:desk-a")
                assert _fact(db, first_snapshot["id"]) == first_snapshot
                assert common["owner"] is None and profile["owner"] == "direct:desk-a"
                assert profile["creator"] == "direct:desk-a"
                rows = [
                    p for p in _pending(db)
                    if p["common_record_id"] == common["id"]
                    and p["profile_record_id"] == profile["id"]
                ]
                assert len(rows) == 1
                pending = rows[0]
                assert pending["kind"] == "fact" and pending["rule"] == "fact-bool-v1"
                assert pending["status"] == "open" and pending["profile_owner"] == "direct:desk-a"
                assert pending["resolved_at"] is None and pending["reason"] is None
                assert pending["created_at"]
        assert all(row["record_type"] == "fact" for row in _rows(db, "outbox_entries"))

        for idx, (profile_obj, common_obj) in enumerate((("true", " false "), (" FALSE ", "true"))):
            subject = f"V5 remote create {idx}"
            await _seed_fact(provider, f"rp{idx}", subject=subject, predicate="flag",
                             object_=profile_obj, owner="direct:desk-a", kind="known_identity")
            await _write_remote(provider, subject=subject, predicate="flag", object_=common_obj)
            common = next(
                r for r in _rows(db, "facts")
                if normalize_spo_component(r["subject"]) == subject and r["owner"] is None
            )
            profile = next(
                r for r in _rows(db, "facts")
                if normalize_spo_component(r["subject"]) == subject and r["owner"] == "direct:desk-a"
            )
            rows = [
                p for p in _pending(db)
                if p["common_record_id"] == common["id"]
                and p["profile_record_id"] == profile["id"]
            ]
            assert len(rows) == 1 and rows[0]["profile_owner"] == "direct:desk-a"
        subject = "V5 remote reinforce"
        await _seed_fact(provider, "rr-profile", subject=subject, predicate="flag",
                         object_="true", owner="direct:desk-a", kind="known_identity")
        await _seed_fact(provider, "rr-common", subject=subject, predicate="flag",
                         object_="false", owner=None, kind="legacy_label")
        await _write_remote(provider, subject=subject, predicate="flag", object_="false")
        assert len([
            p for p in _pending(db)
            if p["common_record_id"] == "rr-common" and p["profile_record_id"] == "rr-profile"
        ]) == 1
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v5_no_conflict_same_value_profile_vs_profile_inactive_and_non_boolean(tmp_path):
    provider = _provider(tmp_path, "none.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        for idx, (common_obj, profile_obj) in enumerate((("true", " True "), ("false", " FALSE "))):
            subject = f"V5 same {idx}"
            await _write_remember(provider, subject=subject, predicate="flag", object_=common_obj, owner=None)
            await _write_remember(
                provider, subject=subject, predicate="flag", object_=profile_obj, owner="direct:desk-a"
            )
        await _write_remember(provider, subject="V5 pvp", predicate="flag", object_="true", owner="direct:desk-a")
        await _write_remember(provider, subject="V5 pvp", predicate="flag", object_="false", owner="direct:desk-b")
        await _write_remember(
            provider, subject="V5 sameprofile", predicate="flag", object_="true", owner="direct:desk-a"
        )
        await _write_remember(
            provider, subject="V5 sameprofile", predicate="flag", object_="false", owner="direct:desk-a"
        )
        await _seed_fact(provider, "inactive-common", subject="V5 inactive", predicate="flag",
                         object_="false", owner=None, kind="legacy_label", lifecycle="archived")
        await _write_remember(provider, subject="V5 inactive", predicate="flag", object_="true", owner="direct:desk-a")
        for idx, (common_obj, profile_obj) in enumerate((("yes", "no"), ("1", "0"), ("t rue", "true"))):
            subject = f"V5 nonbool {idx}"
            await _write_remember(provider, subject=subject, predicate="flag", object_=common_obj, owner=None)
            await _write_remember(
                provider, subject=subject, predicate="flag", object_=profile_obj, owner="direct:desk-a"
            )
        d1 = Decision(id="d-common", context="V5 decision", choice="true", reason="why")
        d1._owner = None
        d1._creator_kind = "legacy_label"
        d2 = Decision(id="d-profile", context="V5 decision", choice="false", reason="why")
        d2._owner = "direct:desk-a"
        d2._creator_kind = "known_identity"
        await provider.create_decision(d1)
        await provider.create_decision(d2)
        b1 = Belief(id="b-common", proposition="V5 belief true", confidence=0.5, source="test", creator="test")
        b1._owner = None
        b1._creator_kind = "legacy_label"
        b2 = Belief(id="b-profile", proposition="V5 belief false", confidence=0.5, source="test", creator="test")
        b2._owner = "direct:desk-a"
        b2._creator_kind = "known_identity"
        await provider.create_belief(b1)
        await provider.create_belief(b2)
        assert _pending(db) == []
        assert len(_rows(db, "facts")) > 0
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v5_repeat_race_unique_lifetime_and_resolved_no_reopen(tmp_path):
    provider = _provider(tmp_path, "race.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        subject, predicate = "V5 repeat", "flag"
        await _write_remember(provider, subject=subject, predicate=predicate, object_="false", owner=None)
        await _write_remember(provider, subject=subject, predicate=predicate, object_="true", owner="direct:desk-a")
        pending = _pending(db)
        assert len(pending) == 1
        pid = pending[0]["id"]
        for _ in range(2):
            await _write_remember(provider, subject=subject, predicate=predicate, object_="true", owner="direct:desk-a")
        pending = _pending(db)
        assert len(pending) == 1 and pending[0]["id"] == pid
        async with provider._session_factory() as session:
            first = await ConflictRepository(session).resolve_conflict(
                pid, "first reason", profile_owner="direct:desk-a"
            )
            await session.commit()
        assert first["status"] == "resolved" and first["reason"] == "first reason" and first["resolved_at"]
        resolved_at = first["resolved_at"]
        await _write_remember(provider, subject=subject, predicate=predicate, object_="true", owner="direct:desk-a")
        pending = _pending(db)
        assert len(pending) == 1
        assert pending[0]["status"] == "resolved" and pending[0]["resolved_at"]
        assert pending[0]["reason"] == "first reason"
        async with provider._session_factory() as session:
            second = await ConflictRepository(session).resolve_conflict(
                pid, "second reason", profile_owner="direct:desk-a"
            )
            await session.commit()
        assert second["reason"] == "first reason" and second["resolved_at"] == resolved_at

        subject2 = "V5 race"
        await _seed_fact(provider, "race-common", subject=subject2, predicate="flag",
                         object_="false", owner=None, kind="legacy_label")
        await _seed_fact(provider, "race-profile", subject=subject2, predicate="flag",
                         object_="true", owner="direct:desk-a", kind="known_identity")

        async def writer():
            async with provider._session_factory() as session:
                connection = await session.connection()
                raw = await connection.get_raw_connection()
                if not raw.dbapi_connection._connection.in_transaction:
                    await connection.exec_driver_sql("BEGIN IMMEDIATE")
                await ConflictRepository(session).record_fact_write(
                    fact_id="race-profile", subject=subject2, predicate="flag", object="true",
                    owner="direct:desk-a",
                )
                await session.commit()

        await asyncio.gather(writer(), writer())
        race_rows = [
            p for p in _pending(db)
            if p["common_record_id"] == "race-common" and p["profile_record_id"] == "race-profile"
        ]
        assert len(race_rows) == 1 and race_rows[0]["kind"] == "fact" and race_rows[0]["rule"] == "fact-bool-v1"
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v5_resolve_marks_pending_only_and_preserves_fact_owner_creator(tmp_path):
    provider = _provider(tmp_path, "resolve.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        common_result = await _write_remember(
            provider, subject="V5 resolve", predicate="flag", object_="false", owner=None
        )
        profile_result = await _write_remember(
            provider, subject="V5 resolve", predicate="flag", object_="true", owner="direct:desk-a"
        )
        common_id = common_result["fact"].id
        profile_id = profile_result["fact"].id
        decision = Decision(id="d5", context="V5 decision", choice="choice", reason="why")
        decision._owner = None
        decision._creator_kind = "legacy_label"
        await provider.create_decision(decision)
        belief = Belief(id="b5", proposition="V5 belief", confidence=0.5, source="test", creator="test")
        belief._owner = None
        belief._creator_kind = "legacy_label"
        evidence = Evidence(id="e5", belief_id="b5", source_type="fact", source_id=common_id,
                            weight=0.5, contributor="test")
        await provider.create_belief(belief, evidence=[evidence])
        before = _snapshot(db)
        common_before = _fact(db, common_id)
        profile_before = _fact(db, profile_id)
        pending = _pending(db)
        assert len(pending) == 1 and pending[0]["resolved_at"] is None and pending[0]["reason"] is None
        pid = pending[0]["id"]
        async with provider._session_factory() as session:
            payload = await ConflictRepository(session).resolve_conflict(
                pid, "resolved by test", profile_owner="direct:desk-a"
            )
            await session.commit()
        assert _snapshot(db) == before
        assert _fact(db, common_id) == common_before and _fact(db, profile_id) == profile_before
        assert common_before["owner"] is None and profile_before["owner"] == "direct:desk-a"
        assert profile_before["creator"] == "direct:desk-a"
        row = _pending(db)[0]
        assert row["status"] == "resolved" and row["resolved_at"] and row["reason"] == "resolved by test"
        assert payload["status"] == "resolved" and payload["reason"] == "resolved by test"
        async with provider._session_factory() as session:
            repo = ConflictRepository(session)
            with pytest.raises(ValueError, match="E_CONFLICT_NOT_FOUND"):
                await repo.resolve_conflict("missing", "why", profile_owner="direct:desk-a")
            with pytest.raises(ValueError, match="E_CONFLICT_NOT_FOUND"):
                await repo.resolve_conflict(pid, "why", profile_owner="direct:desk-b")
            with pytest.raises(ValueError, match="E_CONFLICT_NOT_FOUND"):
                await repo.resolve_conflict(pid, "why", profile_owner=None)
            with pytest.raises(ValueError, match="E_CONFLICT_INVALID"):
                await repo.resolve_conflict(pid, "   ", profile_owner="direct:desk-a")
            with pytest.raises(ValueError, match="E_CONFLICT_INVALID"):
                await repo.resolve_conflict("", "why", profile_owner="direct:desk-a")
        assert _snapshot(db) == before
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v5_conflicts_tool_list_resolve_visibility_and_no_identity(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from memory_server.transports import mcp_stdio

    provider = _provider(tmp_path, "tool.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        await _write_remember(provider, subject="V5 tool", predicate="flag", object_="false", owner=None)
        await _write_remember(provider, subject="V5 tool", predicate="flag", object_="true", owner="direct:desk-a")
        await _write_remember(provider, subject="V5 tool", predicate="flag", object_="true", owner="direct:desk-b")
        rows = _pending(db)
        assert len(rows) == 2
        by_owner = {r["profile_owner"]: r["id"] for r in rows}
        a_id, b_id = by_owner["direct:desk-a"], by_owner["direct:desk-b"]

        class Runtime:
            def __init__(self):
                self.admitted, self.released = [], []

            def admit(self):
                token = object()
                self.admitted.append(token)
                return token

            def release_admitted(self, token):
                self.released.append(token)

        composition = SimpleNamespace(runtime=Runtime())

        async def fake_provider():
            return provider

        monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
        monkeypatch.setattr(mcp_stdio, "_get_provider", fake_provider)

        async def call(owner, **kwargs):
            token = mcp_stdio._request_identity.set(
                None if owner is None else DirectCallerIdentity(owner)
            )
            try:
                return json.loads(await mcp_stdio.conflicts_tool(**kwargs))
            finally:
                mcp_stdio._request_identity.reset(token)

        payload = await call("direct:desk-a", action="list")
        assert set(payload) == {"status", "conflicts"} and payload["status"] == "ok"
        assert [c["id"] for c in payload["conflicts"]] == [a_id]
        conflict = payload["conflicts"][0]
        assert list(conflict) == [
            "id", "kind", "rule", "status", "common_record_id", "profile_record_id",
            "profile_owner", "subject", "predicate", "common_object", "profile_object",
            "created_at", "resolved_at", "reason",
        ]
        assert conflict["profile_owner"] == "direct:desk-a"
        assert conflict["subject"] == "V5 tool" and conflict["predicate"] == "flag"
        assert conflict["common_object"] == "false" and conflict["profile_object"] == "true"
        assert conflict["status"] == "open" and conflict["resolved_at"] is None and conflict["reason"] is None
        other = await call("direct:desk-b", action="list")
        assert [c["id"] for c in other["conflicts"]] == [b_id]
        assert (await call("direct:desk-a", action="list", status="resolved"))["conflicts"] == []
        resolved = await call("direct:desk-a", action="resolve", conflict_id=a_id, reason="handled")
        assert set(resolved) == {"status", "conflict"} and resolved["status"] == "resolved"
        assert resolved["conflict"]["id"] == a_id and resolved["conflict"]["status"] == "resolved"
        assert resolved["conflict"]["reason"] == "handled" and resolved["conflict"]["resolved_at"]
        assert (await call("direct:desk-a", action="list", status="open"))["conflicts"] == []
        assert [c["id"] for c in (await call("direct:desk-a", action="list", status="resolved"))["conflicts"]] == [a_id]
        assert [c["id"] for c in (await call("direct:desk-a", action="list", status="all"))["conflicts"]] == [a_id]
        with pytest.raises(ValueError, match="E_CONFLICT_NOT_FOUND"):
            await call("direct:desk-a", action="resolve", conflict_id=b_id, reason="no")
        assert await call(None, action="list") == {"status": "ok", "conflicts": []}
        with pytest.raises(ValueError, match="E_CONFLICT_NOT_FOUND"):
            await call(None, action="resolve", conflict_id=b_id, reason="no")
        with pytest.raises(ValueError, match="E_CONFLICT_INVALID"):
            await call("direct:desk-a", action="bogus")
        import inspect
        assert list(inspect.signature(mcp_stdio.conflicts_tool).parameters) == [
            "action", "status", "conflict_id", "reason",
        ]
        assert len(composition.runtime.admitted) == len(composition.runtime.released)
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v5_conflicts_contract_public_surface_write_shape_and_no_outbox(tmp_path):
    from memory_server.transports import mcp_stdio
    from tests.test_mcp_contract_parity import EXPECTED_TOOLS

    data = json.loads((PROD / "contracts/conflicts.schema.json").read_text(encoding="utf-8"))
    props = data["input"]["properties"]
    assert data["tool"]["name"] == "conflicts"
    assert data["tool"]["description"] == mcp_stdio.conflicts_tool.__doc__
    assert set(props) == {"action", "conflict_id", "reason", "status"}
    assert data["input"]["required"] == ["action"] and data["input"]["additionalProperties"] is False
    assert props["action"]["enum"] == ["list", "resolve"]
    assert props["status"]["enum"] == ["open", "resolved", "all"] and props["status"]["default"] == "open"
    assert props["conflict_id"]["default"] == "" and props["reason"]["default"] == ""
    forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner", "all_owners"}
    assert forbidden.isdisjoint(props)
    tools = await mcp_stdio.mcp.list_tools()
    names = [t.name for t in tools]
    assert names == list(EXPECTED_TOOLS) and len(names) == 18
    assert names[-1] == "conflicts" and names[-2:] == ["tag", "conflicts"]
    live = next(t for t in tools if t.name == "conflicts")
    assert set(live.inputSchema["properties"]) == set(props)
    assert live.inputSchema["properties"]["action"] == {
        "enum": ["list", "resolve"], "title": "Action", "type": "string",
    }
    assert live.inputSchema["properties"]["status"] == {
        "default": "open", "enum": ["open", "resolved", "all"], "title": "Status", "type": "string",
    }
    assert live.inputSchema["title"] == "conflicts_toolArguments"
    assert live.inputSchema["required"] == ["action"]
    validator = Draft202012Validator(
        {"$schema": data["$schema"], "definitions": data["definitions"], **data["output"]}
    )
    conflict_doc = {
        "id": "p1", "kind": "fact", "rule": "fact-bool-v1", "status": "open",
        "common_record_id": "c1", "profile_record_id": "p1", "profile_owner": "direct:desk-a",
        "subject": "S", "predicate": "P", "common_object": "false", "profile_object": "true",
        "created_at": "2026-01-01T00:00:00+00:00", "resolved_at": None, "reason": None,
    }
    validator.validate({"status": "ok", "conflicts": [conflict_doc]})
    validator.validate({"status": "resolved", "conflict": {**conflict_doc, "status": "resolved",
        "resolved_at": "2026-01-01T00:01:00+00:00", "reason": "handled"}})

    provider = _provider(tmp_path, "shape.db")
    await provider.initialize()
    try:
        db = _db_path(provider)
        common = await _write_remember(provider, subject="V5 shape", predicate="flag", object_="false", owner=None)
        assert set(common) == {"receipt", "fact"}
        fact_doc = common["fact"].model_dump(mode="json")
        assert set(fact_doc) == {
            "id", "subject", "predicate", "object", "dedup_key", "confidence", "source",
            "creator", "created_at", "updated_at", "verification_status", "lifecycle_state", "version",
        }
        learned = await _write_learn(provider, subject="V5 learn shape", predicate="flag", object_="false", owner=None)
        assert set(learned) == {"facts", "decisions", "skills", "beliefs", "receipts"}
        assert set(learned["facts"][0]) == {"receipt", "item"}
        await _write_remember(provider, subject="V5 shape", predicate="flag", object_="true", owner="direct:desk-a")
        assert len(_pending(db)) == 1
        outbox = _rows(db, "outbox_entries")
        assert len(outbox) == 3
        assert {r["operation"] for r in outbox} == {"index_fact"}
        assert {r["record_type"] for r in outbox} == {"fact"}
        assert all("conflict" not in r["record_id"] and "pending" not in r["record_type"] for r in outbox)
        assert len(_rows(db, "receipts")) == 3 and len(_rows(db, "facts")) == 3
        from memory_server.settings import get_settings
        fields = type(get_settings()).model_fields
        assert not any("pending_conflict" in name or "owner_conflict" in name for name in fields)
        assert "pending_conflicts" not in (PROD / "storage/outbox_worker.py").read_text(encoding="utf-8")
        assert "pending_conflicts" not in (PROD / "src/memory_server/settings.py").read_text(encoding="utf-8")
    finally:
        await provider.close()
```

## 11. Gate commands and evidence obligations

Isolated env (`env -i`; scratch paths under `/home/shtorm/.hermes/cache/scratch/v5-run-*`; no installs/live data/push/deploy): `HOME`, `TMPDIR`, `XDG_CACHE_HOME`, `PYTHONPATH=<candidate>/src:<candidate>`, `PYTHONDONTWRITEBYTECODE=1`, `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`, interpreter `/home/shtorm/memory-server/.venv/bin/python -B -m pytest -q -p pytest_asyncio.plugin -p no:cacheprovider --basetemp=<scratch>/basetemp-<group>`; `cwd=<candidate>`. Run on the same revision:
(a) `tests/test_v5_pending_conflicts.py tests/test_v4_entrypoint_eligibility.py` (7 + V4 nodes; D12 head pin must pass);
(b) `tests/test_application_memory.py tests/test_learn.py tests/test_lifecycle_p3.py tests/test_pr13_atomicity.py tests/test_v2_owner_fact_dedup.py tests/test_v2b_owner_decision_belief.py tests/test_v2c_owner_retrieval.py tests/test_v3_canonical_tags.py -k "not benchmark"`;
(c) `tests/test_pr3_migration_graph.py tests/test_profile_migration.py tests/test_migration_decision_context.py tests/test_migration_fact_dedup.py tests/test_migration_decision_dedup.py`;
(d) `tests/gateway/test_http_ingestion.py tests/gateway/test_mutation_uow.py tests/gateway/test_idempotency_crash.py tests/gateway/test_relation_versions.py tests/gateway/test_online_rebuild.py`;
(e) `tests/test_mcp_contract_parity.py tests/test_runtime_baseline.py tests/test_native_schema_contract.py` (record pre-existing C00 counts; do not claim new passes);
(f) `tests/test_cmms_series_review_gates.py` only confirm no new red beyond BASE f1 pair;
(g) `tests/test_v1_owner_identity.py` only in authorized clean capsule with `/inputs/base-wire-contract.json` and `/scratch/report/wire`; absence = `EVIDENCE_GAP`, not PASS.
Run `ruff check` on exact changed Python files (including new migration/model/repo/test), `git diff --check`, and `gitleaks dir --no-banner --redact .` if binary present (absence = evidence gap; triage only; pre-existing canary not a V5 regression). Record argv/cwd/exit/HEAD/tree/log SHA-256 and baseline failures separately. Verify changed-path count is 21 (with D12 amendment) or STOP; net LOC ≤1400 including JSON; active work ≤6h; head exactly `0012`; no forbidden paths. Then independent code review by `opencode-go / glm-5.3` on frozen diff/HEAD; no push/merge/deploy/live CMMS. V1 clean capsule absent (`EVIDENCE_GAP`) and pre-existing C00/f1 failures must never be reported as new PASS. Parent V5 acceptance does not imply S3/admin visibility, notification windows, or transfer of any common row/owner.

## 12. STOP conditions (from SPEC/PLAN plus this DETAIL)

STOP if owner ruling/predicate/boolean/partition is reinterpreted or the `conflicts` schema widened; if decisions/beliefs or profile-vs-profile comparison is needed; if any outbox event/notification window/worker is needed; if a common row must be modified/merged or owner transferred; if a new facts index is proposed or the `dedup_key` range query cannot use `uq_facts_spo_active`; if migration `0012` cannot be idempotent/fail-closed/atomic/head `0012`; if the tool schema is wider than `action,status,conflict_id,reason` or accepts identity/owner/all_owners; if any read-only suite needs edits beyond the named pins; if the 21st-path V4A pin amendment is refused while `tests/test_v4_entrypoint_eligibility.py` remains in gate (a); if V1 clean capsule absence is claimed PASS; if pre-existing C00/f1 errors are claimed new passes; if path/LOC/time caps are breached; or if scope is ambiguous. Amend/re-review rather than widening silently.
