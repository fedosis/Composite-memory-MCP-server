"""MCP tool: get_context — retrieve structured context about a task.

Scans facts and decisions for relevant information about the given task
or subject and returns structured context to the agent.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from itertools import zip_longest
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from storage.dedup import ACTIVE_LIFECYCLE_STATES, decision_dedup_key

from memory_server.api.retrieval_filter import response_row
from memory_server.models import Decision, Fact
from memory_server.router.ranking import RankMerger, RankResult

if TYPE_CHECKING:
    from memory_server.application.graph_service import GraphOutcome
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.router.embedding_router import SourceOutcome


def _words(task: str) -> list[str]:
    words = {}
    for match in re.finditer(r"[^\W_]+", task, re.UNICODE):
        word = match.group()
        if 3 <= len(word) <= 48:
            words.setdefault(word.casefold(), word)
            if len(words) == 4:
                break
    return list(words.values())


async def _lexical(repo, task, subject, *, limit, include_inactive, active_intent, owner_scope=None, tags=None):
    filters: dict[str, Any] = {
        "lifecycle_state": None if include_inactive else "active",
        "owner_scope": owner_scope,
    }
    if tags:
        filters["tags"] = list(tags)
    if not include_inactive and task:
        filters["context_order"] = True
    facts = await repo.search(text=task or None, subject=subject, limit=limit, **filters)
    if task and not subject:
        facts += await repo.search(subject=task, limit=limit, **filters)
    if not facts and active_intent:
        words = _words(task)
        if len(words) >= 2:
            lanes = [await repo.search(text=word, subject=subject, limit=(limit + 3) // 4, **filters) for word in words]
            facts = [fact for group in zip_longest(*lanes) for fact in group if fact is not None]
    unique = {}
    for fact in facts:
        if subject is None or fact.subject == subject:
            unique.setdefault(fact.id, fact)
            if len(unique) == limit:
                break
    return list(unique.values())


async def _canonical_facts(provider, session, facts, outcomes, *, subject, limit, candidates, owner_scope=None):
    from memory_server.application.retrieval_candidates import hydrate_candidates, resolve_graph, resolve_semantic

    lexical = {fact.id: fact for fact in facts}
    expected = dict(lexical)

    def eligible(state, confidence):
        return state in ACTIVE_LIFECYCLE_STATES

    semantic, graph = outcomes
    batches = {"fts": [(f.id, rank.score) for f, rank in zip(facts, RankMerger.fts_from_facts(facts), strict=True)]}
    for source, resolve, outcome in (("semantic", resolve_semantic, semantic), ("graph", resolve_graph, graph)):
        batch = await resolve(
            provider,
            session,
            outcome,
            expected,
            limit=candidates,
            include_inactive=False,
            eligible=eligible,
            active_indexed=True,
            owner_scope=owner_scope,
        )
        batches[source] = sorted(
            ((ident, score) for ident, score in batch if subject is None or expected[ident].subject == subject),
            key=lambda hit: (-hit[1], hit[0]),
        )
    records = await hydrate_candidates(provider, session, batches, expected)
    ranked_batches = [
        [
            RankResult(
                content=f"fact:{ident}",
                score=score,
                source=source,
                confidence=records[ident].memory["confidence"],
                metadata={"id": ident},
            )
            for ident, score in batch
            if records[ident].memory["lifecycle_state"] in ACTIVE_LIFECYCLE_STATES
        ]
        for source, batch in batches.items()
    ]
    ranked = RankMerger().merge(*ranked_batches)[:limit]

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


async def get_context(
    provider: SQLiteProvider,
    task: str,
    subject: str | None = None,
    max_results: int | None = None,
    include_inactive: bool = False,
    *,
    overfetch_factor: int | None = None,
    context_sources: Callable[[str, int], Awaitable[tuple[SourceOutcome | None, GraphOutcome | None]]] | None = None,
    owner_scope: str | None = None,
    all_owners: bool = False,
    tags: list[str] | None = None,
) -> dict:
    """Retrieve structured context for a task.

    Args:
        provider: Initialized SQLiteProvider instance.
        task: The task description or search query.
        subject: Optional subject filter.
        max_results: Maximum number of results to return. When None
            (default), resolves from Settings.

    Returns:
        Dict with 'facts', 'decisions', and 'total' keys.
    """
    if all_owners and owner_scope is not None:
        raise ValueError("E_VALIDATION")
    scope = None if all_owners else owner_scope
    tag_filter = bool(tags)
    tag_values = list(tags) if tag_filter else None
    if max_results is None or overfetch_factor is None:
        from memory_server.settings import get_settings

        settings = get_settings()
        if max_results is None:
            max_results = settings.context_default_limit
        if overfetch_factor is None:
            overfetch_factor = settings.context_dedup_overfetch_factor
    if type(max_results) is not int or not 1 <= max_results <= 100:
        raise ValueError("E_VALIDATION")
    decision_limit = max_results * min(max(overfetch_factor, 1), 4)
    task = task if include_inactive else task[:4096]
    if not callable(getattr(provider, "_get_session", None)):
        if context_sources is not None:
            from memory_server.application.errors import UnknownDependencyError

            raise UnknownDependencyError("context SQLite session")
        facts, decisions = await _legacy_reads(
            provider, task, subject, max_results, decision_limit, include_inactive, owner_scope=scope,
            tags=tag_values,
        )
    else:
        active_intent = not include_inactive and any(char.isalnum() for char in task)
        candidates = min(100, 2 * max_results)
        if tag_filter:
            outcomes = (None, None)
        else:
            outcomes = await context_sources(task, candidates) if active_intent and context_sources else (None, None)
        async with await provider._get_session() as session, session.begin():
            # SQLAlchemy's logical begin alone does not establish SQLite read custody.
            await session.execute(text("BEGIN"))
            fact_repo = await provider._get_fact_repo(session)
            decision_repo = await provider._get_decision_repo(session)
            facts = await _lexical(
                fact_repo,
                task,
                subject,
                limit=candidates if active_intent else max_results,
                include_inactive=include_inactive,
                active_intent=active_intent,
                owner_scope=scope,
                tags=tag_values,
            )
            if active_intent and not tag_filter:
                facts = await _canonical_facts(
                    provider,
                    session,
                    facts,
                    outcomes,
                    subject=subject,
                    limit=max_results,
                    candidates=candidates,
                    owner_scope=scope,
                )
            decision_kwargs: dict[str, Any] = {
                "text": task or None,
                "limit": decision_limit,
                "owner_scope": scope,
                "active_only": not include_inactive,
            }
            if tag_filter:
                decision_kwargs["tags"] = tag_values
            decisions = await decision_repo.search(**decision_kwargs)
    return _package(
        facts,
        decisions,
        max_results,
        include_inactive,
        include_owner=all_owners or owner_scope is not None,
    )


async def _legacy_reads(
    provider, task, subject, max_results, decision_limit, include_inactive, *, owner_scope=None, tags=None
):
    """Compatibility for non-SQLite callers without projection custody."""
    fact_scope = {"owner_scope": owner_scope} if owner_scope is not None else {}
    if tags:
        fact_scope["tags"] = list(tags)
    facts = await provider.search_facts(
        text=task if task else None,
        subject=subject,
        limit=max_results,
        include_inactive=include_inactive,
        **fact_scope,
    )

    # Also search by subject if task is a name or entity
    if task and not subject:
        subject_facts = await provider.search_facts(
            subject=task,
            limit=max_results,
            include_inactive=include_inactive,
            **fact_scope,
        )
        # Merge deduped
        existing_ids = {f.id for f in facts}
        for f in subject_facts:
            if f.id not in existing_ids:
                facts.append(f)

    decision_kwargs: dict[str, Any] = {
        "text": task if task else None,
        "limit": decision_limit,
        "owner_scope": owner_scope,
        "active_only": not include_inactive,
    }
    if tags:
        decision_kwargs["tags"] = list(tags)
    decisions = await provider.search_decisions(**decision_kwargs)
    return facts, decisions


def _package(
    facts: list[Fact],
    decisions: list[Decision],
    max_results: int,
    include_inactive: bool,
    *,
    include_owner: bool = False,
) -> dict:
    if not include_inactive:
        decisions = [d for d in decisions if d.lifecycle_state in ACTIVE_LIFECYCLE_STATES]
    # Dedup by the NORMALIZED (context, choice) key — (context.strip(),
    # whitespace-collapsed 200-char prefix of choice) — the same key the write
    # path (find_existing) and the DB partial unique index use, so
    # near-duplicate variants of the same decision collapse (W1).
    # The winner per key is chosen best-first: ACTIVE rows beat inactive ones
    # (W3 — archived/rejected rows can't evict active ones even with
    # include_inactive=True), then HIGHER confidence wins (W4 — a
    # high-confidence decision must never be hidden behind a low-confidence
    # duplicate), then newest, then highest id (deterministic tie-break).
    decisions.sort(
        key=lambda d: (
            d.lifecycle_state in ACTIVE_LIFECYCLE_STATES,
            d.confidence,
            d.created_at,
            d.id,
        ),
        reverse=True,
    )
    seen: dict[tuple[str | None, str, str], Decision] = {}
    for d in decisions:
        seen.setdefault((getattr(d, "_owner", None), *decision_dedup_key(d.context, d.choice)), d)
    decisions = list(seen.values())[:max_results]

    # Limit to max_results
    facts = facts[:max_results]

    return {
        "facts": [response_row(f, include_owner=include_owner) for f in facts],
        "decisions": [response_row(d, include_owner=include_owner) for d in decisions],
        "total": len(facts) + len(decisions),
    }
