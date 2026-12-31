"""MCP tool: search — keyword text search over stored facts.

Wraps SQLiteProvider.search_facts with keyword text search (SQL LIKE)
and returns matched facts with confidence scores.
"""

from typing import Optional

from memory_server.api.retrieval_filter import response_row
from memory_server.models import Fact
from memory_server.providers.sqlite_provider import SQLiteProvider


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
    tags: list[str] | None = None,
) -> dict:
    """Search facts by keyword text with optional filters.

    Args:
        provider: Initialized SQLiteProvider instance.
        query: Free-text keyword to search across subject, predicate, object.
        subject: Optional subject filter (exact match).
        predicate: Optional predicate filter (exact match).
        limit: Maximum number of results to return. When None (default),
            resolves from ``MEMORY_SERVER_SEARCH_DEFAULT_LIMIT`` via Settings.

    Returns:
        Dict with 'results' (list of fact dicts) and 'total' (int).
    """
    if all_owners and owner_scope is not None:
        raise ValueError("E_VALIDATION")
    from memory_server.settings import get_settings

    if limit is None:
        limit = get_settings().search_default_limit
    search_kwargs = {
        "text": query if query else None,
        "subject": subject,
        "predicate": predicate,
        "limit": limit,
        "include_inactive": include_inactive,
        "owner_scope": None if all_owners else owner_scope,
    }
    if tags:
        search_kwargs["tags"] = list(tags)
    facts: list[Fact] = await provider.search_facts(**search_kwargs)

    from storage.repositories.relation_repo import RelationRepository

    async with await provider._get_session() as session:
        targets = await RelationRepository(session)._superseded_targets([f.id for f in facts])
    results = []
    include_owner = all_owners or owner_scope is not None
    for fact in facts:
        item = response_row(fact, include_owner=include_owner)
        if fact.id in targets:
            item["superseded_by"] = targets[fact.id]
        results.append(item)
    return {"results": results, "total": len(results)}
