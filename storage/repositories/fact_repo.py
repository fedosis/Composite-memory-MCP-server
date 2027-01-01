"""Fact repository — CRUD operations for facts.

v0.6 Phase 6: Uses SQLite FTS5 full-text search when available,
with backward-compatible LIKE fallback.

FTS-fallback classification (Card 2, D7): the fallback catches ONLY the
expected SQLite "FTS unavailable / malformed query" situations — catching
``(SQLAlchemyOperationalError, sqlite3.OperationalError)`` whose message
matches an FTS marker (``no such table: facts_fts``, ``malformed MATCH
expression``, ``unable to use function MATCH in the requested context``,
``no such module: fts5``) means the FTS path is not usable and falling back
to LIKE/WHERE is correct. ANY other exception type (IntegrityError,
ProgrammingError, ...) or an OperationalError whose message does NOT match
(e.g. ``database is locked``, ``database disk image is malformed``,
``disk I/O error``, ``unable to open database file``) is a REAL DB
operational failure and must propagate — it is NOT evidence that FTS is
unavailable, and must never silently fall back or permanently cache
``_fts5_available = False``.
"""

import logging
import sqlite3
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import select, text
from sqlalchemy import text as sql_text
from sqlalchemy.exc import OperationalError as SQLAlchemyOperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from memory_server.models import Fact
from storage.dedup import ACTIVE_LIFECYCLE_STATES, normalize_spo_component
from storage.models.fact import FactORM
from storage.repositories.lifecycle_repo import _cas_transition
from storage.repositories.tag_repo import TagRepository

logger = logging.getLogger(__name__)

# FTS5 MATCH query wrapper — turns a user text query into an FTS5 query.
# Supports stemmed search (FTS5's default porter stemmer) and prefix matching.
# We sanitise the input to prevent FTS5 syntax errors while preserving
# the search intent.
FTS5_SEARCH_SQL = text("""
    SELECT facts.id, facts.subject, facts.predicate,
           facts.object, facts.confidence, facts.source, facts.creator,
           facts.created_at, facts.updated_at, facts.verification_status,
           facts.lifecycle_state, facts.version, facts.owner, facts.creator_kind
    FROM facts_fts
    JOIN facts ON facts_fts.rowid = facts.rowid
    WHERE facts_fts MATCH :query
      AND (:subject IS NULL OR facts.subject = :subject)
      AND (:predicate IS NULL OR facts.predicate = :predicate)
      AND (:object IS NULL OR facts.object = :object)
      AND (:source IS NULL OR facts.source = :source)
      AND (:min_confidence IS NULL OR facts.confidence >= :min_confidence)
      AND (:max_confidence IS NULL OR facts.confidence <= :max_confidence)
      AND (
          :lifecycle_state IS NULL
          OR (
              :lifecycle_state = 'active'
              AND facts.lifecycle_state IN ('candidate', 'validated', 'active')
          )
          OR (
              :lifecycle_state != 'active'
              AND facts.lifecycle_state = :lifecycle_state
          )
      )
    ORDER BY rank
    LIMIT :limit
""")
_CONTEXT_FTS5_SEARCH_SQL = text(FTS5_SEARCH_SQL.text.replace("ORDER BY rank", "ORDER BY rank, facts.id ASC"))


def _scoped_fts_sql(sql):
    return text(sql.text.replace(
        "ORDER BY rank",
        "AND ((facts.creator_kind = 'legacy_label' AND facts.owner IS NULL) "
        "OR (facts.creator_kind = 'known_identity' AND facts.owner = :owner_scope))\n    ORDER BY rank",
    ))


_SCOPED_FTS5_SEARCH_SQL = _scoped_fts_sql(FTS5_SEARCH_SQL)
_SCOPED_CONTEXT_FTS5_SEARCH_SQL = _scoped_fts_sql(_CONTEXT_FTS5_SEARCH_SQL)

# Narrow catch tuple for the FTS fallback (see module docstring).
_FTS_FALLBACK_ERRORS = (SQLAlchemyOperationalError, sqlite3.OperationalError)

# Messages that prove the failure is FTS-related, not a real DB problem.
_FTS_FALLBACK_MARKERS = (
    "no such table: facts_fts",
    "malformed MATCH expression",
    "unable to use function MATCH in the requested context",
    "no such module: fts5",
)


def _is_expected_fts_failure(exc: BaseException) -> bool:
    """Return True if *exc* indicates FTS is unavailable or the query malformed.

    Checks ``str(exc)`` and, for SQLAlchemy-wrapped DBAPI errors, the original
    driver exception (``.orig``).
    """
    messages = [str(exc)]
    orig = getattr(exc, "orig", None)
    if orig is not None and orig is not exc:
        messages.append(str(orig))
    return any(marker in msg for marker in _FTS_FALLBACK_MARKERS for msg in messages)


def _tag_predicate(terms):
    clauses, params = [], {}
    for i, (tag_id, _raw) in enumerate(terms):
        if tag_id is None:
            clauses.append("(1 = 0)")
        else:
            params[f"tid{i}"] = tag_id
            clauses.append(
                f"(EXISTS (SELECT 1 FROM fact_tags ft{i} INDEXED BY ix_fact_tags_tag_id_fact_id "
                f"WHERE ft{i}.fact_id = facts.id AND ft{i}.tag_id = :tid{i}))"
            )
    return " AND ".join(clauses), params


class FactRepository:
    """Repository for fact CRUD operations."""

    def __init__(self, session: AsyncSession):
        self._session = session
        self._fts5_available: Optional[bool] = None

    async def _check_fts5(self) -> bool:
        """Check if FTS5 virtual table exists in this database."""
        if self._fts5_available is not None:
            return self._fts5_available
        try:
            result = await self._session.execute(
                text("SELECT name FROM sqlite_master WHERE type='table' AND name='facts_fts'")
            )
            self._fts5_available = result.scalar() is not None
        except _FTS_FALLBACK_ERRORS as exc:
            if _is_expected_fts_failure(exc):
                logger.debug("FTS5 probe failed (%s); FTS unavailable — using fallback", exc)
                self._fts5_available = False
            else:
                # Real DB operational failure (e.g. "database is locked") is
                # NOT evidence that FTS is unavailable — propagate it and do
                # NOT cache _fts5_available=False (a transient failure must
                # not permanently disable FTS for this repo instance).
                raise
        return self._fts5_available

    @staticmethod
    def _fts5_query(text_query: str) -> str:
        """Convert a plain-text query into FTS5 query syntax.

        - Splits on whitespace
        - Appends * for prefix matching on each term
        - Quotes each term; FTS5 string literals make operator chars
          (^ + - * ( ) ~ < > { } [ ]) literal, so the ONLY character that
          needs escaping inside a term is the double quote itself, and FTS5
          escapes it by DOUBLING (""), not by backslash (FTS5 has no
          backslash escape — \" terminates the string early).
        - Joins with AND (all terms must match)
        """
        if not text_query or not text_query.strip():
            return ""
        terms = []
        for term in text_query.strip().split():
            sanitized = term.replace('"', '""')
            if sanitized:
                # Add prefix wildcard so "run" matches "running", "runner", etc.
                terms.append(f'"{sanitized}"*')
        return " AND ".join(terms)

    async def create(self, fact: Fact) -> Fact:
        orm = FactORM.from_pydantic(fact)
        self._session.add(orm)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def get(self, fact_id: str) -> Optional[Fact]:
        result = await self._session.get(FactORM, fact_id)
        if result is None:
            return None
        return (await self._with_display_tags([result.to_pydantic()]))[0]

    async def non_active_ids(self) -> set[str]:
        """Select only IDs positively known to be retired."""
        result = await self._session.execute(
            select(FactORM.id).where(FactORM.lifecycle_state.notin_(ACTIVE_LIFECYCLE_STATES))
        )
        return set(result.scalars().all())

    async def find_existing(
        self, subject: str, predicate: str, object: str, *, owner: str | None = None
    ) -> Optional[Fact]:
        target_subject = normalize_spo_component(subject)
        target_predicate = normalize_spo_component(predicate)
        target_object = normalize_spo_component(object)
        components = (
            (FactORM.subject, target_subject),
            (FactORM.predicate, target_predicate),
            (FactORM.object, target_object),
        )
        predicates = [FactORM.lifecycle_state.in_(ACTIVE_LIFECYCLE_STATES)]
        if owner is None:
            predicates.append(FactORM.owner.is_(None))
        else:
            predicates.append(FactORM.owner == owner)
        for column, component in components:
            for token in component.split():
                predicates.append(column.contains(token, autoescape=True))
        stmt = (
            select(FactORM)
            .where(*predicates)
            .order_by(
                FactORM.confidence.desc(),
                FactORM.created_at.desc(),
                FactORM.id.desc(),
            )
        )
        result = await self._session.execute(stmt)
        for row in result.scalars().all():
            if (
                normalize_spo_component(row.subject) == target_subject
                and normalize_spo_component(row.predicate) == target_predicate
                and normalize_spo_component(row.object) == target_object
            ):
                return row.to_pydantic()
        return None

    async def search(
        self,
        subject: Optional[str] = None,
        predicate: Optional[str] = None,
        object: Optional[str] = None,
        source: Optional[str] = None,
        text: Optional[str] = None,
        min_confidence: Optional[float] = None,
        max_confidence: Optional[float] = None,
        lifecycle_state: Optional[str] = None,
        limit: int = 50,
        *,
        context_order: bool = False,
        owner_scope: str | None = None,
        tags: list[str] | None = None,
    ) -> list[Fact]:
        """Search facts with FTS5 full-text search or LIKE fallback.

        When `text` is provided, attempts FTS5 MATCH first (with stemmed
        prefix matching). Falls back to LIKE if FTS5 is not available or
        if the FTS5 query yields no results.
        """
        terms = await TagRepository(self._session).resolve_filter_terms(tags) if tags else []
        # If text search is requested, try FTS5 first
        if text and await self._check_fts5():
            fts5_q = self._fts5_query(text)
            if fts5_q:
                try:
                    sql = _CONTEXT_FTS5_SEARCH_SQL if context_order else FTS5_SEARCH_SQL
                    params = {
                        "query": fts5_q,
                        "limit": limit,
                        "subject": subject,
                        "predicate": predicate,
                        "object": object,
                        "source": source,
                        "min_confidence": min_confidence,
                        "max_confidence": max_confidence,
                        "lifecycle_state": lifecycle_state,
                    }
                    if owner_scope is not None:
                        sql = _SCOPED_CONTEXT_FTS5_SEARCH_SQL if context_order else _SCOPED_FTS5_SEARCH_SQL
                        params["owner_scope"] = owner_scope
                    if terms:
                        clause, tag_params = _tag_predicate(terms)
                        sql = sql_text(sql.text.replace("ORDER BY rank", f"AND {clause}\n    ORDER BY rank"))
                        params.update(tag_params)
                    result = await self._session.execute(sql, params)
                    rows = result.mappings().all()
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
                        return await self._with_display_tags(facts)
                except _FTS_FALLBACK_ERRORS as exc:
                    if _is_expected_fts_failure(exc):
                        logger.debug("FTS5 search failed (%s); falling back to LIKE", exc)
                    else:
                        # Real DB failure — do not hide it behind the LIKE
                        # fallback (see module docstring).
                        raise
                # Fall through to LIKE

        # Fallback only for textual intent; punctuation must never mean all rows.
        if text is not None and not any(char.isalnum() for char in text):
            return []

        # Fallback: standard LIKE query with literal user text.
        stmt = select(FactORM)
        if terms:
            clause, tag_params = _tag_predicate(terms)
            stmt = stmt.where(sql_text(clause))
        if subject is not None:
            stmt = stmt.where(FactORM.subject == subject)
        if predicate is not None:
            stmt = stmt.where(FactORM.predicate == predicate)
        if object is not None:
            stmt = stmt.where(FactORM.object == object)
        if source is not None:
            stmt = stmt.where(FactORM.source == source)
        if min_confidence is not None:
            stmt = stmt.where(FactORM.confidence >= min_confidence)
        if max_confidence is not None:
            stmt = stmt.where(FactORM.confidence <= max_confidence)
        if lifecycle_state is not None:
            if lifecycle_state == "active":
                stmt = stmt.where(FactORM.lifecycle_state.in_(ACTIVE_LIFECYCLE_STATES))
            else:
                stmt = stmt.where(FactORM.lifecycle_state == lifecycle_state)
        if text is not None:
            escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            pattern = f"%{escaped}%"
            stmt = stmt.where(
                FactORM.subject.like(pattern, escape="\\")
                | FactORM.predicate.like(pattern, escape="\\")
                | FactORM.object.like(pattern, escape="\\")
            )
        if owner_scope is not None:
            stmt = stmt.where(
                ((FactORM.creator_kind == "legacy_label") & FactORM.owner.is_(None))
                | ((FactORM.creator_kind == "known_identity") & (FactORM.owner == owner_scope))
            )
        stmt = stmt.order_by(FactORM.created_at.desc())
        if context_order:
            stmt = stmt.order_by(FactORM.id.asc())
        if terms:
            result = await self._session.execute(stmt.limit(limit), tag_params)
        else:
            result = await self._session.execute(stmt.limit(limit))
        return await self._with_display_tags([row.to_pydantic() for row in result.scalars().all()])

    async def _with_display_tags(self, facts):
        if not facts:
            return facts
        names = await TagRepository(self._session).load_fact_tag_names([f.id for f in facts])
        for fact in facts:
            if names.get(fact.id):
                fact._tags = list(names[fact.id])
        return facts

    async def update(self, fact_id: str, **kwargs) -> Optional[Fact]:
        orm = await self._session.get(FactORM, fact_id)
        if orm is None:
            return None
        for key, value in kwargs.items():
            if hasattr(orm, key):
                setattr(orm, key, value)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def transition_lifecycle_state(
        self,
        memory_id: str,
        new_state: str,
        expected_state: str,
        expected_version: int,
        *,
        confidence: float | None = None,
    ) -> Fact:
        """Session-aware CAS; use LifecycleRepository.transition to add history/event."""
        return await _cas_transition(
            self._session,
            FactORM,
            memory_id,
            new_state,
            expected_state,
            expected_version,
            confidence,
        )

    async def update_lifecycle_state(self, fact_id: str, new_state: str) -> Optional[Fact]:
        orm = await self._session.get(FactORM, fact_id)
        if orm is None:
            return None
        orm.lifecycle_state = new_state
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def increment_version(self, fact_id: str) -> Optional[Fact]:
        orm = await self._session.get(FactORM, fact_id)
        if orm is None:
            return None
        raw_version = orm.version
        try:
            current_version = int(str(raw_version).strip())
        except (TypeError, ValueError):
            current_version = 0
        orm.version = str(max(1, current_version + 1))
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def delete(self, fact_id: str) -> bool:
        orm = await self._session.get(FactORM, fact_id)
        if orm is None:
            return False
        await self._session.delete(orm)
        await self._session.flush()
        return True
