"""Decision repository — CRUD operations for decisions."""

from typing import Optional

from sqlalchemy import select
from sqlalchemy import text as sql_text
from sqlalchemy.ext.asyncio import AsyncSession

from memory_server.models import Decision
from storage.dedup import (
    ACTIVE_LIFECYCLE_STATES,
    canonical_context,
    decision_dedup_key,
)
from storage.models.decision import DecisionORM
from storage.repositories.tag_repo import TagRepository


def _tag_predicate(terms):
    clauses, params = [], {}
    for i, (tag_id, _raw) in enumerate(terms):
        if tag_id is None:
            clauses.append("(1 = 0)")
        else:
            params[f"tid{i}"] = tag_id
            clauses.append(
                f"(EXISTS (SELECT 1 FROM decision_tags dt{i} INDEXED BY ix_decision_tags_tag_id_decision_id "
                f"WHERE dt{i}.decision_id = decisions.id AND dt{i}.tag_id = :tid{i}))"
            )
    return " AND ".join(clauses), params


class DecisionRepository:
    """Repository for decision CRUD operations."""

    def __init__(self, session: AsyncSession):
        self._session = session

    async def create(self, decision: Decision) -> Decision:
        orm = DecisionORM.from_pydantic(decision)
        self._session.add(orm)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def get(self, decision_id: str) -> Optional[Decision]:
        result = await self._session.get(DecisionORM, decision_id)
        if result is None:
            return None
        return (await self._with_display_tags([result.to_pydantic()]))[0]

    async def update(self, decision_id: str, **kwargs) -> Optional[Decision]:
        orm = await self._session.get(DecisionORM, decision_id)
        if orm is None:
            return None
        for key, value in kwargs.items():
            if hasattr(orm, key):
                # DB-4: the context column stores ONLY the canonical value, so
                # every write seam applies the same normalization as the ORM
                # factory and the backfill migration.
                if key == "context":
                    value = canonical_context(value)
                setattr(orm, key, value)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def find_existing(
        self, context: str, choice: str, *, owner: str | None = None
    ) -> Optional[Decision]:
        """Return the best ACTIVE decision matching a normalized (context, choice) key.

        Used by the ingestion write path to deduplicate decisions: the same
        decision can arrive repeatedly (e.g. under different ``hermes_turn_*``
        session sources, or as near-duplicate variants whose ``choice`` grew a
        parenthetical), and should be skipped instead of creating a new row.

        Matching uses the NORMALIZED dedup key (context stripped, choice
        whitespace-collapsed to a 200-char prefix) — the same key the read
        path (``get_context``) and the DB partial unique index use, so
        write-path skip, read-path collapse, and DB constraint all agree.

        Only ACTIVE rows (candidate/validated/active) participate (W3): a
        rejected/archived decision must NOT permanently block re-ingestion of
        the same key.

        Among matching rows the BEST one is returned: higher confidence first
        (W4 — a high-confidence decision must never be hidden behind a
        low-confidence duplicate), then newest, then highest id.

        Args:
            context: The decision context (matched after stripping).
            choice: The decision choice (matched after normalization).

        Returns:
            The best matching active Decision, or None if none exists.
        """
        norm_context, norm_choice = decision_dedup_key(context, choice)
        owner_predicate = (
            DecisionORM.owner.is_(None) if owner is None else DecisionORM.owner == owner
        )
        stmt = (
            select(DecisionORM)
            .where(
                DecisionORM.context == norm_context,
                DecisionORM.dedup_key == norm_choice,
                DecisionORM.lifecycle_state.in_(ACTIVE_LIFECYCLE_STATES),
                owner_predicate,
            )
            .order_by(
                DecisionORM.confidence.desc(),
                DecisionORM.created_at.desc(),
                DecisionORM.id.desc(),
            )
            .limit(1)
        )
        result = await self._session.execute(stmt)
        row = result.scalar_one_or_none()
        return row.to_pydantic() if row else None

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
        tags: list[str] | None = None,
    ) -> list[Decision]:
        terms = await TagRepository(self._session).resolve_filter_terms(tags) if tags else []
        stmt = select(DecisionORM)
        if terms:
            clause, tag_params = _tag_predicate(terms)
            stmt = stmt.where(sql_text(clause))
        if context is not None:
            # DB-4: stored context is canonical, so the filter is canonicalized
            # with the same contract (' ctx ' finds 'ctx').
            stmt = stmt.where(DecisionORM.context == canonical_context(context))
        if choice is not None:
            stmt = stmt.where(DecisionORM.choice == choice)
        if reason is not None:
            stmt = stmt.where(DecisionORM.reason == reason)
        if source is not None:
            stmt = stmt.where(DecisionORM.source == source)
        if creator is not None:
            stmt = stmt.where(DecisionORM.creator == creator)
        if text is not None:
            pattern = f"%{text}%"
            stmt = stmt.where(
                DecisionORM.context.like(pattern)
                | DecisionORM.choice.like(pattern)
                | DecisionORM.reason.like(pattern)
            )
        if owner_scope is not None:
            stmt = stmt.where(
                ((DecisionORM.creator_kind == "legacy_label") & DecisionORM.owner.is_(None))
                | ((DecisionORM.creator_kind == "known_identity") & (DecisionORM.owner == owner_scope))
            )
        if active_only:
            stmt = stmt.where(DecisionORM.lifecycle_state.in_(ACTIVE_LIFECYCLE_STATES))
        # Deterministic ordering: newest first, id DESC as final tie-break so
        # rows sharing a created_at (same ingestion batch) have a stable order.
        stmt = stmt.order_by(
            DecisionORM.created_at.desc(), DecisionORM.id.desc()
        ).limit(limit)
        if terms:
            result = await self._session.execute(stmt, tag_params)
        else:
            result = await self._session.execute(stmt)
        return await self._with_display_tags([row.to_pydantic() for row in result.scalars().all()])

    async def _with_display_tags(self, decisions):
        if not decisions:
            return decisions
        names = await TagRepository(self._session).load_decision_tag_names([d.id for d in decisions])
        for decision in decisions:
            if names.get(decision.id):
                decision._tags = list(names[decision.id])
        return decisions

    async def delete(self, decision_id: str) -> bool:
        orm = await self._session.get(DecisionORM, decision_id)
        if orm is None:
            return False
        await self._session.delete(orm)
        await self._session.flush()
        return True
