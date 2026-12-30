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
