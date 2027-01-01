"""Belief repository — CRUD operations for beliefs.

Supports FTS5 full-text search on proposition via beliefs_fts virtual table,
with backward-compatible LIKE fallback.

FTS-fallback classification (Card 2, D7): the fallback catches ONLY the
expected SQLite "FTS unavailable / malformed query" situations — catching
``(SQLAlchemyOperationalError, sqlite3.OperationalError)`` whose message
matches an FTS marker (``no such table: beliefs_fts``, ``malformed MATCH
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

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime, timezone
from typing import Optional

from pydantic import ValidationError
from sqlalchemy import exists, select, text
from sqlalchemy.exc import OperationalError as SQLAlchemyOperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from memory_server.models.belief import Belief
from storage.dedup import ACTIVE_LIFECYCLE_STATES
from storage.models.belief import BeliefORM, EvidenceORM
from storage.repositories.lifecycle_repo import _cas_transition
from storage.repositories.tag_repo import TagRepository

logger = logging.getLogger(__name__)

# FTS5 MATCH query wrapper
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


def _tag_terms_clause(terms: list[tuple[str | None, str]]) -> tuple[str, dict[str, str]]:
    clauses: list[str] = []
    params: dict[str, str] = {}
    for i, (tag_id, raw) in enumerate(terms):
        params[f"raw{i}"] = raw
        if tag_id is not None:
            params[f"tid{i}"] = tag_id
            clauses.append(
                f"(EXISTS (SELECT 1 FROM belief_tags AS bt{i} WHERE bt{i}.belief_id = beliefs.id AND bt{i}.tag_id = :tid{i}) "  # noqa: E501
                f"OR (NOT EXISTS (SELECT 1 FROM belief_tags AS bt2{i} WHERE bt2{i}.belief_id = beliefs.id) "
                f"AND EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(beliefs.tags) THEN beliefs.tags ELSE '[]' END) AS jt{i} "  # noqa: E501
                f"WHERE jt{i}.value = :raw{i})))"
            )
        else:
            clauses.append(
                f"(NOT EXISTS (SELECT 1 FROM belief_tags AS bt2{i} WHERE bt2{i}.belief_id = beliefs.id) "
                f"AND EXISTS (SELECT 1 FROM json_each(beliefs.tags) AS belief_tag{i} WHERE belief_tag{i}.value = :raw{i}))"  # noqa: E501
            )
    return " AND ".join(clauses), params


def _fts5_search_statement(terms: list[tuple[str | None, str]]):
    """Return the FTS statement with canonical/legacy tag predicates pushed into SQL."""
    statement = FTS5_SEARCH_SQL.text
    if terms:
        clause, params = _tag_terms_clause(terms)
        statement = statement.replace("ORDER BY rank", "AND " + clause + "\n    ORDER BY rank")
        return text(statement), params
    return text(statement), {}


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

# Narrow catch tuple for the FTS fallback (see module docstring).
_FTS_FALLBACK_ERRORS = (SQLAlchemyOperationalError, sqlite3.OperationalError)

# Messages that prove the failure is FTS-related, not a real DB problem.
_FTS_FALLBACK_MARKERS = (
    "no such table: beliefs_fts",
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


class BeliefRepository:
    """Repository for belief CRUD operations."""

    def __init__(self, session: AsyncSession):
        self._session = session
        self._fts5_available: Optional[bool] = None

    async def _check_fts5(self) -> bool:
        """Check if FTS5 virtual table exists in this database."""
        if self._fts5_available is not None:
            return self._fts5_available
        try:
            result = await self._session.execute(
                text("SELECT name FROM sqlite_master WHERE type='table' AND name='beliefs_fts'")
            )
            self._fts5_available = result.scalar() is not None
        except _FTS_FALLBACK_ERRORS as exc:
            if _is_expected_fts_failure(exc):
                logger.debug(
                    "FTS5 probe failed (%s); FTS unavailable — using fallback", exc
                )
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
                terms.append(f'"{sanitized}"*')
        return " AND ".join(terms)

    async def create(self, belief: Belief) -> Belief:
        """Create a new belief."""
        orm = BeliefORM.from_pydantic(belief)
        self._session.add(orm)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def get_by_id(self, belief_id: str) -> Optional[Belief]:
        """Get a belief by ID."""
        result = await self._session.get(BeliefORM, belief_id)
        if result is None:
            return None
        return (await self._with_display_tags([result.to_pydantic()]))[0]

    async def _with_display_tags(self, beliefs: list[Belief]) -> list[Belief]:
        if not beliefs:
            return beliefs
        names = await TagRepository(self._session).load_tag_names([b.id for b in beliefs])
        for belief in beliefs:
            if names.get(belief.id):
                belief.tags = list(names[belief.id])
        return beliefs

    async def non_active_ids(self) -> set[str]:
        """Select only IDs positively known to be retired."""
        result = await self._session.execute(
            select(BeliefORM.id).where(BeliefORM.lifecycle_state.notin_(ACTIVE_LIFECYCLE_STATES))
        )
        return set(result.scalars().all())

    async def search(
        self,
        proposition: Optional[str] = None,
        tags: Optional[list[str]] = None,
        lifecycle_state: Optional[str] = "active",
        min_confidence: Optional[float] = None,
        source: Optional[str] = None,
        creator: Optional[str] = None,
        source_id: Optional[str] = None,
        limit: int = 10,
        *,
        owner_scope: str | None = None,
    ) -> list[Belief]:
        """Search beliefs with FTS5 full-text search or LIKE/WHERE fallback."""
        terms: list[tuple[str | None, str]] = []
        if tags:
            tag_repo = TagRepository(self._session)
            for raw in dict.fromkeys(tags):
                if not isinstance(raw, str) or not raw.strip():
                    raise ValueError("E_TAG_INVALID: tag name must be a non-empty string")
                resolution = await tag_repo.resolve(raw)
                if resolution.status == "ambiguous":
                    raise ValueError(
                        "E_TAG_AMBIGUOUS: "
                        + raw
                        + ": candidates="
                        + json.dumps([c.as_dict() for c in resolution.candidates], sort_keys=True)
                    )
                if resolution.status == "match" and resolution.tag is not None:
                    terms.append((resolution.tag.id, resolution.tag.canonical_name))
                else:
                    terms.append((None, raw))
        # Try FTS5 first if proposition text search is requested
        if proposition and await self._check_fts5():
            fts5_q = self._fts5_query(proposition)
            if fts5_q:
                try:
                    sql, tag_params = _fts5_search_statement(terms)
                    result = await self._session.execute(
                        sql,
                        {
                            "query": fts5_q,
                            "limit": limit,
                            "source_id": source_id,
                            "owner_scope": owner_scope,
                            "lifecycle_state": lifecycle_state,
                            "min_confidence": min_confidence,
                            "source": source,
                            "creator": creator,
                            **tag_params,
                        },
                    )
                    rows = result.mappings().all()
                    if rows:
                        return await self._with_display_tags([_fts_belief(row) for row in rows])
                except _FTS_FALLBACK_ERRORS as exc:
                    if _is_expected_fts_failure(exc):
                        logger.debug(
                            "FTS5 search failed (%s); falling back to LIKE", exc
                        )
                    else:
                        # Real DB failure — do not hide it behind the LIKE
                        # fallback (see module docstring).
                        raise
                except ValidationError as exc:
                    # FTS result rows cannot be mapped to Belief: the JSON
                    # list columns (source_ids/tags) arrive as strings in the
                    # FTS5 result projection, so the FTS path is unusable for
                    # this store. Falling back to LIKE preserves the
                    # pre-existing behavior — but logged now instead of
                    # silently swallowed by the old bare except.
                    logger.debug(
                        "FTS5 result mapping failed (%s); falling back to LIKE", exc
                    )
                # Fall through to LIKE

        # Fallback: standard query
        stmt = select(BeliefORM)
        params: dict[str, str] = {}
        if proposition is not None:
            pattern = f"%{proposition}%"
            stmt = stmt.where(BeliefORM.proposition.like(pattern))
        if terms:
            clause, tag_params = _tag_terms_clause(terms)
            stmt = stmt.where(text(clause))
            params.update(tag_params)
        if lifecycle_state is not None:
            stmt = stmt.where(BeliefORM.lifecycle_state == lifecycle_state)
        if min_confidence is not None:
            stmt = stmt.where(BeliefORM.confidence >= min_confidence)
        if source is not None:
            stmt = stmt.where(BeliefORM.source == source)
        if creator is not None:
            stmt = stmt.where(BeliefORM.creator == creator)
        if source_id is not None:
            stmt = stmt.where(
                exists().where(EvidenceORM.belief_id == BeliefORM.id,
                               EvidenceORM.source_id == source_id)
            )
        if owner_scope is not None:
            stmt = stmt.where(
                ((BeliefORM.creator_kind == "legacy_label") & BeliefORM.owner.is_(None))
                | ((BeliefORM.creator_kind == "known_identity") & (BeliefORM.owner == owner_scope))
            )
        stmt = stmt.order_by(BeliefORM.created_at.desc())
        if limit > 0:
            stmt = stmt.limit(limit)
        result = await self._session.execute(stmt, params)
        beliefs = [row.to_pydantic() for row in result.scalars().all()]
        return await self._with_display_tags(beliefs)

    async def find_active_exact(
        self, proposition: str, *, owner: str | None = None, limit: int | None = None
    ) -> Optional[Belief]:
        """Exact active proposition match within one owner partition (common by default).

        Owner predicate is applied in SQL before any LIMIT; the Unicode
        case/whitespace-insensitive exact comparison mirrors the previous
        in-memory match.
        """
        owner_predicate = (
            BeliefORM.owner.is_(None) if owner is None else BeliefORM.owner == owner
        )
        stmt = (
            select(BeliefORM)
            .where(BeliefORM.lifecycle_state == "active", owner_predicate)
            .order_by(BeliefORM.created_at.desc(), BeliefORM.id.desc())
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        result = await self._session.execute(stmt)
        norm = proposition.strip().lower()
        for row in result.scalars().all():
            if row.proposition.strip().lower() == norm:
                return row.to_pydantic()
        return None

    async def update_confidence(self, belief_id: str, new_confidence: float) -> Optional[Belief]:
        """Update the confidence of a belief."""
        orm = await self._session.get(BeliefORM, belief_id)
        if orm is None:
            return None
        orm.confidence = max(0.0, min(1.0, new_confidence))
        orm.updated_at = datetime.now(timezone.utc)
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
    ) -> Belief:
        """Session-aware CAS; use LifecycleRepository.transition to add history/event."""
        return await _cas_transition(
            self._session, BeliefORM, memory_id, new_state,
            expected_state, expected_version, confidence,
        )

    async def update_lifecycle_state(self, belief_id: str, new_state: str) -> Optional[Belief]:
        """Update the lifecycle state of a belief."""
        orm = await self._session.get(BeliefORM, belief_id)
        if orm is None:
            return None
        orm.lifecycle_state = new_state
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def update_reinforced_at(self, belief_id: str) -> Optional[Belief]:
        """Update last_reinforced_at timestamp."""
        orm = await self._session.get(BeliefORM, belief_id)
        if orm is None:
            return None
        orm.last_reinforced_at = datetime.now(timezone.utc)
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()

    async def increment_version(self, belief_id: str) -> Optional[Belief]:
        """Increment the version counter."""
        orm = await self._session.get(BeliefORM, belief_id)
        if orm is None:
            return None
        orm.version = (orm.version or 1) + 1
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        await self._session.refresh(orm)
        return orm.to_pydantic()
