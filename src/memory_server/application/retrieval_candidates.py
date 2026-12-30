"""Resolve projection candidates against a caller-owned canonical snapshot."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Literal, TypeGuard, cast

if TYPE_CHECKING:
    from memory_server.application.graph_service import GraphOutcome
    from memory_server.application.memory_read_service import ReadRecord
    from memory_server.router.embedding_router import SourceOutcome


class CandidateReadError(Exception):
    def __init__(self, code: Literal["E_INTERNAL", "E_STORAGE"]) -> None:
        super().__init__(code)
        self.code = code


_FIELDS = ("subject", "predicate", "object", "lifecycle_state", "confidence")


def finite_number(value: object) -> TypeGuard[int | float]:
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(cast(int | float, value))
    except OverflowError:
        return False


def _valid_triple(triple, active_indexed):
    return all(type(value) is str and value and (not active_indexed or len(value) <= 8192) for value in triple)


async def _resolve_rows(provider, session, triples, expected, *, include_inactive, active_indexed, owner_scope=None):
    if active_indexed:
        rows = await provider.resolve_fact_rows(
            session,
            triples,
            include_inactive=include_inactive,
            active_indexed=True,
            owner_scope=owner_scope,
        )
    else:
        rows = await provider.resolve_fact_rows(
            session, triples, include_inactive=include_inactive, owner_scope=owner_scope
        )
    seen, groups = set(), {triple: [] for triple in triples}
    for row in rows:
        triple = (row.subject, row.predicate, row.object)
        if (
            triple not in groups
            or type(row.id) is not str
            or not row.id
            or row.id in seen
            or not finite_number(row.confidence)
            or not isinstance(row.created_at, datetime)
        ):
            raise CandidateReadError("E_INTERNAL")
        seen.add(row.id)
        prior = expected.get(row.id)
        if prior is not None and any(getattr(prior, field) != getattr(row, field) for field in _FIELDS):
            raise CandidateReadError("E_INTERNAL")
        expected[row.id] = row
        groups[triple].append(row)
    return groups


async def resolve_semantic(
    provider,
    session,
    outcome: SourceOutcome | None,
    expected: dict,
    *,
    limit: int,
    include_inactive: bool,
    eligible: Callable[[str, float], bool],
    active_indexed: bool = False,
    owner_scope: str | None = None,
) -> list[tuple[str, float]]:
    if outcome is None or outcome.state != "ok":
        return []
    from memory_server.projection_rebuild import deterministic_vector_id

    valid = []
    for hit in outcome.results:
        if type(hit) is not dict or type(hit.get("payload")) is not dict:
            continue
        payload, ident, score = hit["payload"], hit.get("id"), hit.get("score")
        triple = tuple(payload.get(field) for field in ("subject", "predicate", "object"))
        if (
            payload.get("memory_type") != "fact"
            or type(ident) is not str
            or not ident
            or not _valid_triple(triple, active_indexed)
            or not finite_number(score)
        ):
            continue
        valid.append((ident, float(score), triple))
    triples = tuple(dict.fromkeys(item[2] for item in valid))
    groups = await _resolve_rows(
        provider,
        session,
        triples,
        expected,
        include_inactive=include_inactive,
        active_indexed=active_indexed,
        owner_scope=owner_scope,
    )
    candidates = {}
    for ident, score, triple in valid:
        matched = [row for row in groups[triple] if deterministic_vector_id("fact", row.id) == ident]
        if len(matched) > 1:
            raise CandidateReadError("E_INTERNAL")
        if matched:
            row = matched[0]
            if eligible(row.lifecycle_state, row.confidence):
                candidates[row.id] = max(score, candidates.get(row.id, -math.inf))
    return list(candidates.items())[:limit]


async def resolve_graph(
    provider,
    session,
    outcome: GraphOutcome | None,
    expected: dict,
    *,
    limit: int,
    include_inactive: bool,
    eligible: Callable[[str, float], bool],
    active_indexed: bool = False,
    owner_scope: str | None = None,
) -> list[tuple[str, float]]:
    if outcome is None or outcome.state != "ok":
        return []
    triples = []
    seen = set()
    for relation in outcome.relations:
        if type(relation) is not dict:
            continue
        triple = tuple(relation.get(field) for field in ("source_name", "relation", "target_name"))
        if not _valid_triple(triple, active_indexed) or triple in seen:
            continue
        seen.add(triple)
        if len(triples) < limit:
            triples.append(triple)
    groups = await _resolve_rows(
        provider,
        session,
        tuple(triples),
        expected,
        include_inactive=include_inactive,
        active_indexed=active_indexed,
        owner_scope=owner_scope,
    )
    candidates = {}
    for triple in triples:
        for row in groups[triple]:
            if eligible(row.lifecycle_state, row.confidence):
                candidates.setdefault(row.id, 0.8)
    return list(candidates.items())[:limit]


async def hydrate_candidates(
    provider, session, batches: Mapping[str, list[tuple[str, float]]], expected: dict
) -> dict[str, ReadRecord]:
    ids = tuple(dict.fromkeys(ident for batch in batches.values() for ident, _ in batch))
    if len(ids) > 300:
        raise CandidateReadError("E_INTERNAL")
    records = {}
    for start in range(0, len(ids), 100):
        chunk = ids[start : start + 100]
        hydrated = await provider.read_fact_records(session, chunk)
        for record in hydrated:
            key = (record.memory_type, record.memory["id"])
            if key[0] != "fact" or key[1] not in chunk or key[1] in records:
                raise CandidateReadError("E_INTERNAL")
            row = expected[key[1]]
            if any(record.memory[field] != getattr(row, field) for field in _FIELDS):
                raise CandidateReadError("E_INTERNAL")
            records[key[1]] = record
        if any(ident not in records for ident in chunk):
            raise CandidateReadError("E_STORAGE")
    return records
