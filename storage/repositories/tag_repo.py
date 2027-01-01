"""Canonical tag registry repository: resolve, create, alias, rename, membership."""
from __future__ import annotations

import json
import logging
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from storage.models.tag import BeliefTagORM, DecisionTagORM, FactTagORM, TagAliasORM, TagORM

TAG_NAME_MAX_LENGTH = 128
TAG_ID_PREFIX = "cmms-tag:"
TAG_ID_NAMESPACE = uuid.NAMESPACE_URL

logger = logging.getLogger(__name__)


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


def _invalid(message):
    return ValueError("E_TAG_INVALID: " + message)


def _validate_lookup(name):
    if not isinstance(name, str) or not name.strip():
        raise _invalid("tag name must be a non-empty string")


def _validate_name(name):
    if not isinstance(name, str) or not name.strip() or len(name) > TAG_NAME_MAX_LENGTH:
        raise _invalid(f"tag name must be a non-empty string of at most {TAG_NAME_MAX_LENGTH} characters")


def _validate_alias(alias):
    if not isinstance(alias, str) or not alias.strip() or len(alias) > TAG_NAME_MAX_LENGTH:
        raise _invalid(f"alias must be a non-empty string of at most {TAG_NAME_MAX_LENGTH} characters")


def _validate_tag_id(tag_id):
    if not isinstance(tag_id, str) or not tag_id:
        raise _invalid("tag_id must be a non-empty string")


def _ambiguous(name, candidates):
    detail = json.dumps([c.as_dict() for c in candidates], sort_keys=True)
    return ValueError("E_TAG_AMBIGUOUS: " + name + ": candidates=" + detail)


class TagRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    @staticmethod
    def normalize_name(name: str) -> str:
        return normalize_tag_name(name)

    async def _aliases_for(self, tag_ids: Iterable[str]) -> dict[str, tuple[str, ...]]:
        ids = tuple(dict.fromkeys(tag_ids))
        if not ids:
            return {}
        rows = await self._session.execute(select(TagAliasORM.tag_id, TagAliasORM.alias).where(TagAliasORM.tag_id.in_(ids)))  # noqa: E501
        aliases: dict[str, list[str]] = {}
        for tag_id, alias in rows.all():
            aliases.setdefault(tag_id, []).append(alias)
        return {tag_id: tuple(sorted(names)) for tag_id, names in aliases.items()}

    async def _record(self, orm: TagORM) -> TagRecord:
        aliases = (await self._aliases_for([orm.id])).get(orm.id, ())
        return TagRecord(id=orm.id, canonical_name=orm.canonical_name, aliases=aliases)

    async def resolve(self, name: str) -> TagResolution:
        _validate_lookup(name)
        orm = await self._session.get(TagORM, name)
        if orm is not None:
            return TagResolution("match", await self._record(orm))
        result = await self._session.execute(select(TagORM).where(TagORM.canonical_name == name))
        orm = result.scalars().first()
        if orm is not None:
            return TagResolution("match", await self._record(orm))
        result = await self._session.execute(select(TagAliasORM).where(TagAliasORM.alias == name))
        alias_row = result.scalars().first()
        if alias_row is not None:
            orm = await self._session.get(TagORM, alias_row.tag_id)
            if orm is not None:
                return TagResolution("match", await self._record(orm))
        normalized = normalize_tag_name(name)
        tag_ids = set((await self._session.execute(select(TagORM.id).where(TagORM.normalized_name == normalized))).scalars().all())  # noqa: E501
        tag_ids |= set((await self._session.execute(select(TagAliasORM.tag_id).where(TagAliasORM.normalized_alias == normalized))).scalars().all())  # noqa: E501
        if not tag_ids:
            return TagResolution("none")
        result = await self._session.execute(select(TagORM).where(TagORM.id.in_(sorted(tag_ids))))
        records = sorted([await self._record(row) for row in result.scalars().all()], key=lambda r: (r.canonical_name, r.id))  # noqa: E501
        if len(records) == 1:
            return TagResolution("match", records[0])
        return TagResolution("ambiguous", None, tuple(records))

    async def get(self, tag_id: str) -> TagRecord | None:
        _validate_tag_id(tag_id)
        orm = await self._session.get(TagORM, tag_id)
        return await self._record(orm) if orm is not None else None

    async def resolve_required(self, name: str) -> TagRecord:
        resolution = await self.resolve(name)
        if resolution.status == "ambiguous":
            raise _ambiguous(name, resolution.candidates)
        if resolution.status == "none" or resolution.tag is None:
            raise ValueError(f"E_TAG_NOT_FOUND: tag not found: {name}")
        return resolution.tag

    async def create(self, name: str) -> tuple[TagRecord, bool]:
        _validate_name(name)
        resolution = await self.resolve(name)
        if resolution.status == "ambiguous":
            raise _ambiguous(name, resolution.candidates)
        if resolution.status == "match" and resolution.tag is not None:
            return resolution.tag, False
        now = datetime.now(timezone.utc)
        orm = TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name=normalize_tag_name(name), created_at=now, updated_at=now)  # noqa: E501
        self._session.add(orm)
        await self._session.flush()
        return await self._record(orm), True

    async def rename(self, tag_id: str, new_name: str) -> TagRecord:
        _validate_tag_id(tag_id)
        orm = await self._session.get(TagORM, tag_id)
        if orm is None:
            raise ValueError(f"E_TAG_NOT_FOUND: tag not found: {tag_id}")
        _validate_name(new_name)
        resolution = await self.resolve(new_name)
        if resolution.status == "ambiguous":
            raise _ambiguous(new_name, resolution.candidates)
        if resolution.status == "match" and resolution.tag is not None and resolution.tag.id != tag_id:
            raise ValueError(f"E_TAG_ALIAS_CONFLICT: new name resolves to another tag: {resolution.tag.canonical_name}")
        orm.canonical_name = new_name
        orm.normalized_name = normalize_tag_name(new_name)
        orm.updated_at = datetime.now(timezone.utc)
        await self._session.flush()
        return await self._record(orm)

    async def add_alias(self, tag_id: str, alias: str) -> TagRecord:
        _validate_tag_id(tag_id)
        orm = await self._session.get(TagORM, tag_id)
        if orm is None:
            raise ValueError(f"E_TAG_NOT_FOUND: tag not found: {tag_id}")
        _validate_alias(alias)
        existing = (await self._session.execute(select(TagAliasORM).where(TagAliasORM.alias == alias))).scalars().first()  # noqa: E501
        if existing is not None:
            if existing.tag_id == tag_id:
                return await self._record(orm)
            other = await self._session.get(TagORM, existing.tag_id)
            other_name = other.canonical_name if other is not None else existing.tag_id
            raise ValueError(f"E_TAG_ALIAS_CONFLICT: alias collides with existing tag: {other_name}")
        normalized = normalize_tag_name(alias)
        other_canonical = (await self._session.execute(
            select(TagORM).where(TagORM.normalized_name == normalized, TagORM.id != tag_id))).scalars().first()
        if other_canonical is not None:
            raise ValueError(f"E_TAG_ALIAS_CONFLICT: alias collides with existing tag: {other_canonical.canonical_name}")  # noqa: E501
        other_alias = (await self._session.execute(
            select(TagAliasORM).where(TagAliasORM.normalized_alias == normalized, TagAliasORM.tag_id != tag_id))).scalars().first()  # noqa: E501
        if other_alias is not None:
            other = await self._session.get(TagORM, other_alias.tag_id)
            other_name = other.canonical_name if other is not None else other_alias.tag_id
            raise ValueError(f"E_TAG_ALIAS_CONFLICT: alias collides with existing tag: {other_name}")
        self._session.add(TagAliasORM(tag_id=tag_id, alias=alias, normalized_alias=normalized, created_at=datetime.now(timezone.utc)))  # noqa: E501
        await self._session.flush()
        return await self._record(orm)

    async def set_membership(self, belief_id: str, tag_ids: Sequence[str]) -> None:
        ordered = list(dict.fromkeys(tag_ids))
        if not ordered:
            return
        existing = set((await self._session.execute(select(BeliefTagORM.tag_id).where(BeliefTagORM.belief_id == belief_id))).scalars().all())  # noqa: E501
        for tag_id in ordered:
            if tag_id not in existing:
                self._session.add(BeliefTagORM(belief_id=belief_id, tag_id=tag_id))
                existing.add(tag_id)
        await self._session.flush()

    async def add_membership(self, belief_id: str, tag_id: str) -> None:
        await self.set_membership(belief_id, [tag_id])

    async def load_tag_names(self, belief_ids: Iterable[str]) -> dict[str, list[str]]:
        ids = tuple(dict.fromkeys(belief_ids))
        if not ids:
            return {}
        result = await self._session.execute(
            select(BeliefTagORM.belief_id, TagORM.canonical_name).join(TagORM, TagORM.id == BeliefTagORM.tag_id)
            .where(BeliefTagORM.belief_id.in_(ids)).order_by(BeliefTagORM.belief_id, TagORM.canonical_name, TagORM.id))
        names: dict[str, list[str]] = {}
        for belief_id, canonical_name in result.all():
            names.setdefault(belief_id, []).append(canonical_name)
        return names

    async def resolve_many_strict(self, names: Sequence[str]) -> tuple[list[str], list[str]]:
        tag_ids: list[str] = []
        canonical_names: list[str] = []
        seen: set[str] = set()
        for raw in names:
            if isinstance(raw, str):
                if raw in seen:
                    continue
                seen.add(raw)
            tag = await self.resolve_required(raw)
            if tag.id not in tag_ids:
                tag_ids.append(tag.id)
            if tag.canonical_name not in canonical_names:
                canonical_names.append(tag.canonical_name)
        return tag_ids, canonical_names

    async def resolve_many_learn(self, names: Sequence[str]) -> tuple[list[str], list[str]]:
        tag_ids: list[str] = []
        canonical_names: list[str] = []
        for raw in names or []:
            if not isinstance(raw, str) or not raw.strip():
                logger.warning("Dropped unresolved learn tag %r (status=invalid)", raw)
                continue
            res = await self.resolve(raw)
            if res.status != "match":
                logger.warning("Dropped unresolved learn tag %r (status=%s)", raw, res.status)
                continue
            if res.tag.id not in tag_ids:
                tag_ids.append(res.tag.id)
            if res.tag.canonical_name not in canonical_names:
                canonical_names.append(res.tag.canonical_name)
        return tag_ids, canonical_names

    async def resolve_filter_terms(self, names: Sequence[str]) -> list[tuple[str | None, str]]:
        terms: list[tuple[str | None, str]] = []
        seen: set[str] = set()
        for raw in names or []:
            if isinstance(raw, str):
                if raw in seen:
                    continue
                seen.add(raw)
            res = await self.resolve(raw)
            if res.status == "ambiguous":
                raise _ambiguous(raw, res.candidates)
            terms.append((res.tag.id if res.status == "match" and res.tag is not None else None, raw))
        return terms

    async def _set_membership(self, orm_cls, column_name, record_id, tag_ids):
        ordered = list(dict.fromkeys(tag_ids))
        if not ordered:
            return
        column = getattr(orm_cls, column_name)
        existing = set(
            (await self._session.execute(select(orm_cls.tag_id).where(column == record_id))).scalars().all()
        )
        for tag_id in ordered:
            if tag_id not in existing:
                self._session.add(orm_cls(**{column_name: record_id, "tag_id": tag_id}))
                existing.add(tag_id)
        await self._session.flush()

    async def set_fact_membership(self, fact_id: str, tag_ids: Sequence[str]) -> None:
        await self._set_membership(FactTagORM, "fact_id", fact_id, tag_ids)

    async def set_decision_membership(self, decision_id: str, tag_ids: Sequence[str]) -> None:
        await self._set_membership(DecisionTagORM, "decision_id", decision_id, tag_ids)

    async def _load_membership_names(self, orm_cls, column_name, record_ids) -> dict[str, list[str]]:
        ids = tuple(dict.fromkeys(record_ids))
        if not ids:
            return {}
        column = getattr(orm_cls, column_name)
        result = await self._session.execute(
            select(column, TagORM.canonical_name)
            .join(TagORM, TagORM.id == orm_cls.tag_id)
            .where(column.in_(ids))
            .order_by(column, TagORM.canonical_name, TagORM.id)
        )
        names: dict[str, list[str]] = {}
        for record_id, canonical_name in result.all():
            names.setdefault(record_id, []).append(canonical_name)
        return names

    async def load_fact_tag_names(self, fact_ids: Iterable[str]) -> dict[str, list[str]]:
        return await self._load_membership_names(FactTagORM, "fact_id", fact_ids)

    async def load_decision_tag_names(self, decision_ids: Iterable[str]) -> dict[str, list[str]]:
        return await self._load_membership_names(DecisionTagORM, "decision_id", decision_ids)
