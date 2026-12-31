"""V2C: owner-scoped retrieval, explicit all_owners, and owner metadata in reads."""

from __future__ import annotations

import inspect
import json
import logging
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import fields
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from memory_server.api.get_context import get_context
from memory_server.api.search import search
from memory_server.models import Belief, Decision, Evidence, Fact
from memory_server.providers.sqlite_provider import SQLiteProvider


def _provider(tmp_path, name="memory.db"):
    return SQLiteProvider(f"sqlite+aiosqlite:///{tmp_path / name}")


def _db_path(provider):
    return provider._url.split("///", 1)[1]


def _with_owner(model, owner, kind):
    model._owner = owner
    model._creator_kind = kind
    return model


@contextmanager
def _capture(provider):
    statements = []

    def trace(conn, cursor, statement, params, context, many):
        statements.append((statement, params))

    engine = provider.engine.sync_engine
    event_listener = trace
    from sqlalchemy import event

    event.listen(engine, "before_cursor_execute", event_listener)
    try:
        yield statements
    finally:
        event.remove(engine, "before_cursor_execute", event_listener)


def _rows_for(provider, table):
    with closing(sqlite3.connect(_db_path(provider))) as conn:
        return {
            row[0]: (row[1], row[2])
            for row in conn.execute(f"SELECT id, owner, creator_kind FROM {table}")
        }


def _single(statements, needle, *, exclude=None):
    hits = [
        (statement, params)
        for statement, params in statements
        if needle in statement and (exclude is None or exclude not in statement)
    ]
    assert len(hits) == 1, [statement for statement, _ in statements]
    return hits[0]


def _stamp(day):
    return datetime(2026, 1, day, tzinfo=timezone.utc)


async def _seed_fact(provider, ident, *, owner, kind, subject=None, predicate="relates", object=None, **kwargs):
    fact = Fact(
        id=ident,
        subject=subject if subject is not None else ident,
        predicate=predicate,
        object=object if object is not None else ident,
        **kwargs,
    )
    await provider.create_fact(_with_owner(fact, owner, kind))


async def _seed_decision(provider, ident, *, owner, kind, context, choice, reason="reason", **kwargs):
    decision = Decision(
        id=ident, context=context, choice=choice, reason=reason, **kwargs
    )
    await provider.create_decision(_with_owner(decision, owner, kind))


async def _seed_belief(provider, ident, *, owner, kind, proposition, tags=None, evidence=None, **kwargs):
    belief = Belief(id=ident, proposition=proposition, tags=tags or [], **kwargs)
    await provider.create_belief(_with_owner(belief, owner, kind), evidence=evidence)


async def _seed_corpus(provider, token):
    rows = (
        ("common", None, "legacy_label"),
        ("own-a", "direct:desk-a", "known_identity"),
        ("own-b", "direct:desk-b", "known_identity"),
        ("unclassified", None, "unclassified"),
    )
    for name, owner, kind in rows:
        await _seed_fact(
            provider, f"fact-{name}", owner=owner, kind=kind,
            subject=f"{token} {name} fact", predicate="supports", object=f"{name} object",
        )
        await _seed_decision(
            provider, f"decision-{name}", owner=owner, kind=kind,
            context=token, choice=f"{token} choice {name}", reason=f"{token} reason {name}",
            confidence=0.8,
        )
        await _seed_belief(
            provider, f"belief-{name}", owner=owner, kind=kind,
            proposition=f"{token} proposition {name}", tags=["tag"], confidence=0.8,
        )


def _fake_mcp(provider):
    class Runtime:
        def __init__(self):
            self.admitted = 0
            self.released = 0

        def admit(self):
            self.admitted += 1
            return "token"

        def release_admitted(self, token):
            assert token == "token"
            self.released += 1

    class Retrieval:
        def __init__(self):
            self.commands = []

        async def get_context(self, command):
            self.commands.append(command)
            return {"facts": [], "decisions": [], "total": 0}

    runtime = Runtime()
    retrieval = Retrieval()
    composition = SimpleNamespace(runtime=runtime, app=SimpleNamespace(retrieval=retrieval))

    async def get_provider():
        return provider

    return composition, retrieval, get_provider


@pytest.mark.asyncio
async def test_v2c_search_default_scope_all_owners_and_metadata(tmp_path):
    provider = _provider(tmp_path)
    await provider.initialize()
    try:
        await _seed_fact(provider, "common", owner=None, kind="legacy_label",
                         subject="v2csearch common", object="common")
        await _seed_fact(provider, "own-a", owner="direct:desk-a", kind="known_identity",
                         subject="v2csearch own a", object="a")
        await _seed_fact(provider, "own-b", owner="direct:desk-b", kind="known_identity",
                         subject="v2csearch " * 8 + "peer b", object="b")
        await _seed_fact(provider, "unclassified", owner=None, kind="unclassified",
                         subject="v2csearch " * 8 + "unclassified", object="u")

        with _capture(provider) as captured:
            scoped = await search(provider, query="v2csearch", limit=2, owner_scope="direct:desk-a")
        rows = {row["id"]: row for row in scoped["results"]}
        assert set(rows) == {"common", "own-a"}
        assert (rows["common"]["owner"], rows["common"]["creator_kind"]) == (None, "legacy_label")
        assert (rows["own-a"]["owner"], rows["own-a"]["creator_kind"]) == (
            "direct:desk-a", "known_identity"
        )
        statement, params = _single(captured, "FROM facts_fts")
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        assert "facts.owner = ?" in where and "facts.owner IS NULL" in where
        assert "facts.creator_kind" in where
        assert statement.index("facts.owner = ?") < statement.index("ORDER BY rank")
        assert statement.index("LIMIT ?") > statement.index("ORDER BY rank")
        assert "direct:desk-a" in params

        with _capture(provider) as captured:
            unscoped = await search(provider, query="v2csearch", limit=10)
        assert {row["id"] for row in unscoped["results"]} == {
            "common", "own-a", "own-b", "unclassified"
        }
        assert all({"owner", "creator_kind"}.isdisjoint(row) for row in unscoped["results"])
        statement, _ = _single(captured, "FROM facts_fts")
        assert "facts.owner, facts.creator_kind" in statement
        assert "facts.owner = ?" not in statement and "facts.owner IS NULL" not in statement

        with _capture(provider) as captured:
            wide = await search(provider, query="v2csearch", limit=10, all_owners=True)
        wide_rows = {row["id"]: row for row in wide["results"]}
        assert set(wide_rows) == {"common", "own-a", "own-b", "unclassified"}
        assert (wide_rows["common"]["owner"], wide_rows["common"]["creator_kind"]) == (
            None, "legacy_label"
        )
        assert (wide_rows["unclassified"]["owner"], wide_rows["unclassified"]["creator_kind"]) == (
            None, "unclassified"
        )
        statement, _ = _single(captured, "FROM facts_fts")
        assert "facts.owner, facts.creator_kind" in statement
        assert "facts.owner = ?" not in statement

        with pytest.raises(ValueError, match="E_VALIDATION"):
            await search(provider, query="v2csearch", owner_scope="direct:desk-a", all_owners=True)

        async with provider.engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE facts_fts")
        with _capture(provider) as captured:
            like_scoped = await search(
                provider, query="v2csearch", limit=2, owner_scope="direct:desk-a"
            )
        like_rows = {row["id"]: row for row in like_scoped["results"]}
        assert set(like_rows) == {"common", "own-a"}
        assert (like_rows["common"]["owner"], like_rows["common"]["creator_kind"]) == (
            None, "legacy_label"
        )
        assert (like_rows["own-a"]["owner"], like_rows["own-a"]["creator_kind"]) == (
            "direct:desk-a", "known_identity"
        )
        statement, params = _single(captured, "FROM facts", exclude="facts_fts")
        assert " LIKE " in statement
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        assert "facts.owner = ?" in where and "facts.owner IS NULL" in where
        assert "facts.creator_kind" in where
        assert statement.index("facts.owner = ?") < statement.index("ORDER BY")
        assert statement.index("facts.owner IS NULL") < statement.index("LIMIT")
        assert "direct:desk-a" in params
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2c_get_context_owner_scope_facts_decisions_and_partitioned_dedup(tmp_path):
    provider = _provider(tmp_path)
    await provider.initialize()
    try:
        async with provider.engine.begin() as conn:
            await conn.exec_driver_sql("DROP INDEX IF EXISTS uq_decisions_context_dedup_active")
            await conn.exec_driver_sql(
                "DROP INDEX IF EXISTS uq_decisions_owner_context_dedup_active"
            )
        for name, owner, kind in (
            ("common", None, "legacy_label"),
            ("a", "direct:desk-a", "known_identity"),
            ("b", "direct:desk-b", "known_identity"),
            ("unclassified", None, "unclassified"),
        ):
            await _seed_fact(
                provider, f"f-{name}", owner=owner, kind=kind,
                subject=f"v2cdecision {name} fact", object=name,
            )
        choice = "Pick v2c decision option"
        for ident, owner, kind, confidence, day in (
            ("c-best", None, "legacy_label", 0.9, 1),
            ("c-dup", None, "legacy_label", 0.5, 2),
            ("a-best", "direct:desk-a", "known_identity", 0.8, 3),
            ("a-dup", "direct:desk-a", "known_identity", 0.4, 4),
            ("b-best", "direct:desk-b", "known_identity", 0.95, 5),
        ):
            await _seed_decision(
                provider, ident, owner=owner, kind=kind, context="v2cdecision",
                choice=choice, reason="v2cdecision reason", confidence=confidence,
                created_at=_stamp(day), updated_at=_stamp(day),
            )
        await _seed_decision(
            provider, "a-archived", owner="direct:desk-a", kind="known_identity",
            context="v2cdecision", choice="Archived own v2c decision", reason="v2cdecision archived",
            confidence=0.7, lifecycle_state="archived",
            created_at=_stamp(6), updated_at=_stamp(6),
        )
        for i in range(10):
            day = 7 + i
            await _seed_decision(
                provider, f"b-peer-{i}", owner="direct:desk-b", kind="known_identity",
                context="v2cdecision", choice=f"Peer v2c decision {i}", reason="v2cdecision peer",
                confidence=0.3, created_at=_stamp(day), updated_at=_stamp(day),
            )

        with _capture(provider) as captured:
            result = await get_context(
                provider, task="v2cdecision", max_results=2, owner_scope="direct:desk-a"
            )
        facts = {row["id"]: row for row in result["facts"]}
        assert set(facts) == {"f-common", "f-a"}
        assert (facts["f-common"]["owner"], facts["f-common"]["creator_kind"]) == (
            None, "legacy_label"
        )
        assert (facts["f-a"]["owner"], facts["f-a"]["creator_kind"]) == (
            "direct:desk-a", "known_identity"
        )
        decisions = {row["id"]: row for row in result["decisions"]}
        assert set(decisions) == {"c-best", "a-best"}
        assert (decisions["c-best"]["owner"], decisions["c-best"]["creator_kind"]) == (
            None, "legacy_label"
        )
        assert (decisions["a-best"]["owner"], decisions["a-best"]["creator_kind"]) == (
            "direct:desk-a", "known_identity"
        )
        statement, params = _single(captured, "FROM decisions")
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        assert "decisions.owner = ?" in where and "decisions.owner IS NULL" in where
        assert "decisions.creator_kind" in where
        assert "decisions.lifecycle_state IN (" in where
        assert statement.index("decisions.owner = ?") < statement.index("ORDER BY")
        assert statement.index("decisions.lifecycle_state IN (") < statement.index("ORDER BY")
        assert "direct:desk-a" in params
        fact_sql = [s for s, _ in captured if "FROM facts_fts" in s]
        assert fact_sql and all("facts.owner = ?" in s and "facts.owner IS NULL" in s for s in fact_sql)

        active = await get_context(
            provider, task="v2cdecision", max_results=10, owner_scope="direct:desk-a"
        )
        assert "a-archived" not in {row["id"] for row in active["decisions"]}
        inclusive = await get_context(
            provider, task="v2cdecision", max_results=10,
            owner_scope="direct:desk-a", include_inactive=True,
        )
        assert "a-archived" in {row["id"] for row in inclusive["decisions"]}

        wide = await get_context(provider, task="v2cdecision", max_results=20, all_owners=True)
        wide_decisions = {row["id"]: row for row in wide["decisions"]}
        assert {"c-best", "a-best", "b-best"} <= set(wide_decisions)
        assert "c-dup" not in wide_decisions and "a-dup" not in wide_decisions
        assert "a-archived" not in wide_decisions
        assert (wide_decisions["b-best"]["owner"], wide_decisions["b-best"]["creator_kind"]) == (
            "direct:desk-b", "known_identity"
        )
        assert (wide_decisions["c-best"]["owner"], wide_decisions["c-best"]["creator_kind"]) == (
            None, "legacy_label"
        )
        assert all("owner" in row and "creator_kind" in row for row in wide["facts"])

        with pytest.raises(ValueError, match="E_VALIDATION"):
            await get_context(
                provider, task="v2cdecision", owner_scope="x", all_owners=True
            )
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2c_get_context_secondary_lanes_filtered_before_limit(tmp_path):
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.application.graph_service import GraphOutcome
    from memory_server.projection_rebuild import deterministic_vector_id
    from memory_server.router.embedding_router import SourceOutcome

    subject, predicate, object_ = "needlealpha", "relates", "needlebeta"
    triple = ((subject, predicate, object_),)
    provider = _provider(tmp_path)
    await provider.initialize()
    try:
        async with provider.engine.begin() as conn:
            await conn.exec_driver_sql("DROP INDEX IF EXISTS uq_facts_spo_common_active")
            await conn.exec_driver_sql("DROP INDEX IF EXISTS uq_facts_owner_spo_active")
        await _seed_fact(provider, "common", owner=None, kind="legacy_label",
                         subject=subject, predicate=predicate, object=object_,
                         created_at=_stamp(1), updated_at=_stamp(1))
        await _seed_fact(provider, "own-a", owner="direct:desk-a", kind="known_identity",
                         subject=subject, predicate=predicate, object=object_,
                         created_at=_stamp(2), updated_at=_stamp(2))
        await _seed_fact(provider, "peer-b", owner="direct:desk-b", kind="known_identity",
                         subject=subject, predicate=predicate, object=object_,
                         created_at=_stamp(3), updated_at=_stamp(3))
        await _seed_fact(provider, "unclassified", owner=None, kind="unclassified",
                         subject=subject, predicate=predicate, object=object_,
                         created_at=_stamp(4), updated_at=_stamp(4))
        await _seed_fact(provider, "a-archived", owner="direct:desk-a", kind="known_identity",
                         subject=subject, predicate=predicate, object=object_,
                         lifecycle_state="archived", created_at=_stamp(5), updated_at=_stamp(5))
        await _seed_fact(provider, "b-archived", owner="direct:desk-b", kind="known_identity",
                         subject=subject, predicate=predicate, object=object_,
                         lifecycle_state="archived", created_at=_stamp(6), updated_at=_stamp(6))

        async with await provider._get_session() as session:
            with _capture(provider) as captured:
                rows = await provider.resolve_fact_rows(
                    session, triple, include_inactive=False, active_indexed=True,
                    owner_scope="direct:desk-a",
                )
            assert {row.id for row in rows} == {"common", "own-a"}
            statement, params = captured[0]
            assert "INDEXED BY uq_facts_spo_active" in statement
            where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
            assert "creator_kind = 'legacy_label' AND owner IS NULL" in where
            assert "creator_kind = 'known_identity' AND owner = ?" in where
            assert "direct:desk-a" in params
            assert statement.index("owner = ?") < statement.index("ORDER BY")

            with _capture(provider) as captured:
                all_rows = await provider.resolve_fact_rows(
                    session, triple, include_inactive=False, active_indexed=True
                )
            assert {row.id for row in all_rows} == {
                "common", "own-a", "peer-b", "unclassified"
            }
            statement, params = captured[0]
            assert "owner = ?" not in statement and "owner IS NULL" not in statement
            conn = await session.connection()
            plan = (await conn.exec_driver_sql("EXPLAIN QUERY PLAN " + statement, params)).all()
            assert any("SEARCH facts USING INDEX uq_facts_spo_active" in row[-1] for row in plan)
            assert not any("SCAN facts" in row[-1] for row in plan)

            with _capture(provider) as captured:
                plain_rows = await provider.resolve_fact_rows(
                    session, triple, include_inactive=False, active_indexed=False,
                    owner_scope="direct:desk-a",
                )
            assert {row.id for row in plain_rows} == {"common", "own-a"}
            statement, _ = captured[0]
            where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
            assert "creator_kind = 'legacy_label' AND owner IS NULL" in where
            assert "creator_kind = 'known_identity' AND owner = ?" in where
            assert statement.index("owner = ?") < statement.index("ORDER BY")

            with _capture(provider) as captured:
                inactive_rows = await provider.resolve_fact_rows(
                    session, triple, include_inactive=True, active_indexed=False,
                    owner_scope="direct:desk-a",
                )
            assert {row.id for row in inactive_rows} == {"common", "own-a", "a-archived"}
            inner, _ = _single(captured, "ROW_NUMBER()")
            assert "f.creator_kind = 'legacy_label' AND f.owner IS NULL" in inner
            assert "f.creator_kind = 'known_identity' AND f.owner = ?" in inner
            assert inner.index("f.owner IS NULL") < inner.index("rn <=")
            assert "peer-b" not in inner

        def point(fact_id, score):
            return {
                "id": deterministic_vector_id("fact", fact_id),
                "score": score,
                "payload": {
                    "memory_type": "fact",
                    "subject": subject,
                    "predicate": predicate,
                    "object": object_,
                },
            }

        semantic = SourceOutcome(
            "ok", (point("own-a", 1.0), point("peer-b", 0.99), point("unclassified", 0.98)), None
        )
        relation = {"source_name": subject, "relation": predicate, "target_name": object_}
        graph = GraphOutcome("ok", (relation, relation, relation), None)

        async def sources(task, limit):
            assert task == "v2cneedle"
            return semantic, graph

        replay = await get_context(
            provider, task="v2cneedle", max_results=2, owner_scope="direct:desk-a",
            context_sources=sources,
        )
        facts = {row["id"]: row for row in replay["facts"]}
        assert set(facts) == {"common", "own-a"}
        assert (facts["own-a"]["owner"], facts["own-a"]["creator_kind"]) == (
            "direct:desk-a", "known_identity"
        )
        assert "peer-b" not in facts and "unclassified" not in facts
        assert DirectCallerIdentity  # imported for the identity contract surface
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2c_get_belief_fts_and_like_owner_scope_pre_limit(tmp_path, caplog):
    caplog.set_level(logging.DEBUG, logger="storage.repositories.belief_repo")
    provider = _provider(tmp_path)
    await provider.initialize()
    try:
        await _seed_belief(
            provider, "belief-common", owner=None, kind="legacy_label",
            proposition="v2cbelief common", tags=["prod"], source="src", creator="common",
            confidence=0.9, created_at=_stamp(1), updated_at=_stamp(1),
        )
        await _seed_belief(
            provider, "belief-own-a", owner="direct:desk-a", kind="known_identity",
            proposition="v2cbelief " * 3 + "own a", tags=["prod"], source="src", creator="own",
            confidence=0.8, created_at=_stamp(2), updated_at=_stamp(2),
            evidence=[Evidence(belief_id="pending", source_type="user_statement", source_id="ev-1")],
        )
        await _seed_belief(
            provider, "belief-own-a-othertag", owner="direct:desk-a", kind="known_identity",
            proposition="v2cbelief " * 4 + "othertag", tags=["production"], source="src",
            creator="own", confidence=0.95, created_at=_stamp(3), updated_at=_stamp(3),
        )
        await _seed_belief(
            provider, "belief-own-b", owner="direct:desk-b", kind="known_identity",
            proposition="v2cbelief " * 8 + "peer b", tags=["prod"], source="src", creator="peer",
            confidence=0.99, created_at=_stamp(4), updated_at=_stamp(4),
        )
        await _seed_belief(
            provider, "belief-unclassified", owner=None, kind="unclassified",
            proposition="v2cbelief " * 8 + "unclassified", tags=["prod"], source="src",
            creator="unclassified", confidence=0.99, created_at=_stamp(5), updated_at=_stamp(5),
        )
        await _seed_belief(
            provider, "belief-own-a-archived", owner="direct:desk-a", kind="known_identity",
            proposition="v2cbelief " * 8 + "archived own", tags=["prod"], source="src",
            creator="own", confidence=0.99, lifecycle_state="archived",
            created_at=_stamp(6), updated_at=_stamp(6),
        )
        await _seed_belief(
            provider, "belief-peer-high", owner="direct:desk-b", kind="known_identity",
            proposition="v2cbelief " * 8 + "peer high", tags=["prod"], source="src",
            creator="peer", confidence=0.99, created_at=_stamp(7), updated_at=_stamp(7),
        )

        query = dict(
            proposition="v2cbelief", tags=["prod"], min_confidence=0.5,
            lifecycle_state="active", owner_scope="direct:desk-a", limit=1,
        )
        with _capture(provider) as captured:
            results = await provider.search_beliefs(**query)
        assert len(results) == 1 and results[0].id == "belief-own-a"
        assert results[0]._owner == "direct:desk-a"
        assert results[0]._creator_kind == "known_identity"
        assert "result mapping failed" not in caplog.text
        statement, params = _single(captured, "FROM beliefs_fts")
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        for predicate in (
            "beliefs.owner = ?", "beliefs.owner IS NULL", "beliefs.creator_kind",
            "json_each(beliefs.tags)", "beliefs.lifecycle_state = ?",
            "beliefs.confidence >= ?", "beliefs.source = ?", "beliefs.creator = ?",
            "evidence.source_id = ?",
        ):
            assert predicate in where, predicate
        assert statement.index("beliefs.owner = ?") < statement.index("ORDER BY rank")
        assert "direct:desk-a" in params and "prod" in params

        with _capture(provider) as captured:
            tagged = await provider.search_beliefs(
                proposition="v2cbelief", tags=["prod"], owner_scope="direct:desk-a", limit=10
            )
        assert {row.id for row in tagged} == {"belief-common", "belief-own-a"}
        assert "belief-own-a-othertag" not in {row.id for row in tagged}
        other = await provider.search_beliefs(
            proposition="v2cbelief", tags=["production"], owner_scope="direct:desk-a", limit=10
        )
        assert {row.id for row in other} == {"belief-own-a-othertag"}
        for tags in (None, []):
            with _capture(provider) as captured:
                await provider.search_beliefs(
                    proposition="v2cbelief", tags=tags, owner_scope="direct:desk-a", limit=10
                )
            statement, _ = _single(captured, "FROM beliefs_fts")
            assert "json_each(beliefs.tags)" not in statement
        plain = await provider.search_beliefs(proposition="v2cbelief", limit=10)
        assert {"belief-own-b", "belief-unclassified"} <= {row.id for row in plain}
        assert all(isinstance(row, Belief) for row in plain)

        async with provider.engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE beliefs_fts")
        with _capture(provider) as captured:
            like_results = await provider.search_beliefs(**query)
        assert len(like_results) == 1 and like_results[0].id == "belief-own-a"
        assert like_results[0]._owner == "direct:desk-a"
        assert like_results[0]._creator_kind == "known_identity"
        statement, params = _single(captured, "FROM beliefs", exclude="beliefs_fts")
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        for predicate in (
            "beliefs.owner = ?", "beliefs.owner IS NULL", "beliefs.creator_kind",
            "json_each(beliefs.tags)", "beliefs.lifecycle_state = ?",
            "beliefs.confidence >= ?",
        ):
            assert predicate in where, predicate
        assert statement.index("beliefs.owner = ?") < statement.index("ORDER BY beliefs.created_at DESC")
        assert "LIMIT ?" in statement
        assert "direct:desk-a" in params and "prod" in params

        with _capture(provider) as captured:
            filtered = await provider.search_beliefs(
                proposition="v2cbelief", tags=["prod"], min_confidence=0.5,
                lifecycle_state="active", source="src", creator="own", source_id="ev-1",
                owner_scope="direct:desk-a", limit=10,
            )
        assert [row.id for row in filtered] == ["belief-own-a"]
        statement, _ = _single(captured, "FROM beliefs", exclude="beliefs_fts")
        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
        assert "beliefs.source = ?" in where and "beliefs.creator = ?" in where
        assert "evidence.source_id = ?" in where

        tagged = await provider.search_beliefs(
            proposition="v2cbelief", tags=["prod"], owner_scope="direct:desk-a", limit=10
        )
        assert {row.id for row in tagged} == {"belief-common", "belief-own-a"}
        other = await provider.search_beliefs(
            proposition="v2cbelief", tags=["production"], owner_scope="direct:desk-a", limit=10
        )
        assert {row.id for row in other} == {"belief-own-a-othertag"}
        for tags in (None, []):
            with _capture(provider) as captured:
                await provider.search_beliefs(
                    proposition="v2cbelief", tags=tags, owner_scope="direct:desk-a", limit=10
                )
            statement, _ = _single(captured, "FROM beliefs", exclude="beliefs_fts")
            assert "json_each(beliefs.tags)" not in statement
        plain = await provider.search_beliefs(proposition="v2cbelief", limit=10)
        assert {"belief-own-b", "belief-unclassified"} <= {row.id for row in plain}
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2c_retrieval_service_and_tool_identity_forwarding_schema(tmp_path, monkeypatch):
    from memory_server.application import retrieval_service as rs
    from memory_server.application.contracts import (
        ContextCommand,
        DirectCallerIdentity,
        GetBeliefCommand,
        RetrievalPolicy,
        SearchCommand,
    )
    from memory_server.application.retrieval_service import RetrievalService
    from memory_server.transports import mcp_stdio

    recorded = []

    async def record_search(provider, **kwargs):
        recorded.append(("search", kwargs))
        return {"results": [], "total": 0}

    async def record_context(provider, **kwargs):
        recorded.append(("context", kwargs))
        return {"facts": [], "decisions": [], "total": 0}

    original_search, original_context = rs.search, rs.get_context
    monkeypatch.setattr(rs, "search", record_search)
    monkeypatch.setattr(rs, "get_context", record_context)
    svc = RetrievalService(object(), policy=RetrievalPolicy(50, 10, 4, 10, 0.0))
    identity = DirectCallerIdentity("direct:desk-a")
    await svc.search(SearchCommand(query="q", caller_identity=identity))
    await svc.search(SearchCommand(query="q", caller_identity=identity, all_owners=True))
    await svc.search(SearchCommand(query="q", caller_identity=None))
    await svc.get_context(ContextCommand(task="t", caller_identity=identity))
    await svc.get_context(ContextCommand(task="t", caller_identity=identity, all_owners=True))
    await svc.get_context(ContextCommand(task="t", caller_identity=None))
    assert [(kind, kwargs["owner_scope"], kwargs["all_owners"]) for kind, kwargs in recorded] == [
        ("search", "direct:desk-a", False),
        ("search", None, True),
        ("search", None, False),
        ("context", "direct:desk-a", False),
        ("context", None, True),
        ("context", None, False),
    ]
    monkeypatch.setattr(rs, "search", original_search)
    monkeypatch.setattr(rs, "get_context", original_context)

    search_fields = [f.name for f in fields(SearchCommand)]
    assert search_fields[:5] == ["query", "subject", "predicate", "limit", "include_inactive"]
    assert search_fields[5:] == ["caller_identity", "all_owners", "tags"]
    assert SearchCommand().caller_identity is None and SearchCommand().all_owners is False
    assert SearchCommand().tags is None
    context_fields = [f.name for f in fields(ContextCommand)]
    assert context_fields[:4] == ["task", "subject", "max_results", "include_inactive"]
    assert context_fields[4:] == ["caller_identity", "all_owners", "tags"]
    assert ContextCommand(task="t").caller_identity is None
    assert ContextCommand(task="t").all_owners is False
    assert ContextCommand(task="t").tags is None
    assert [f.name for f in fields(GetBeliefCommand)] == [
        "proposition", "lifecycle_state", "min_confidence", "tags",
        "source", "creator", "source_id", "limit",
    ]

    for name in ("search_tool", "get_context_tool"):
        signature = inspect.signature(getattr(mcp_stdio, name))
        parameters = list(signature.parameters.values())
        assert parameters[-2].name == "all_owners"
        assert parameters[-2].default is False
        assert parameters[-1].name == "tags"
        assert parameters[-1].default == ""
        assert parameters[-1].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        assert "caller_identity" not in signature.parameters
        assert "owner" not in signature.parameters
    signature = inspect.signature(mcp_stdio.get_belief_tool)
    assert list(signature.parameters.values())[-1].name == "all_owners"
    assert "caller_identity" not in signature.parameters
    assert "owner" not in signature.parameters

    provider = _provider(tmp_path, "tools.db")
    await provider.initialize()
    try:
        await _seed_corpus(provider, "v2ctool")
        composition, fake_retrieval, get_provider = _fake_mcp(provider)
        monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
        monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)

        token = mcp_stdio._request_identity.set(identity)
        try:
            await mcp_stdio.get_context_tool(task="v2ctool")
        finally:
            mcp_stdio._request_identity.reset(token)
        command = fake_retrieval.commands[-1]
        assert isinstance(command, ContextCommand)
        assert command.caller_identity is not None
        assert command.caller_identity.canonical == "direct:desk-a"
        assert command.all_owners is False

        token = mcp_stdio._request_identity.set(identity)
        try:
            await mcp_stdio.get_context_tool(task="v2ctool", all_owners=True)
        finally:
            mcp_stdio._request_identity.reset(token)
        command = fake_retrieval.commands[-1]
        assert command.caller_identity is not None
        assert command.caller_identity.canonical == "direct:desk-a"
        assert command.all_owners is True

        await mcp_stdio.get_context_tool(task="v2ctool")
        command = fake_retrieval.commands[-1]
        assert command.caller_identity is None and command.all_owners is False

        token = mcp_stdio._request_identity.set(identity)
        try:
            searched = json.loads(await mcp_stdio.search_tool(query="v2ctool", limit=10))
            beliefs = json.loads(
                await mcp_stdio.get_belief_tool(proposition="v2ctool", limit=10)
            )
        finally:
            mcp_stdio._request_identity.reset(token)
        assert {row["id"] for row in searched["results"]} == {"fact-common", "fact-own-a"}
        assert all("owner" in row and "creator_kind" in row for row in searched["results"])
        assert {(r["owner"], r["creator_kind"]) for r in searched["results"]} == {
            (None, "legacy_label"), ("direct:desk-a", "known_identity")
        }
        assert {row["id"] for row in beliefs["beliefs"]} == {"belief-common", "belief-own-a"}
        assert all("owner" in row and "creator_kind" in row for row in beliefs["beliefs"])

        plain_search = json.loads(await mcp_stdio.search_tool(query="v2ctool", limit=10))
        assert {row["id"] for row in plain_search["results"]} == {
            "fact-common", "fact-own-a", "fact-own-b", "fact-unclassified"
        }
        assert all(
            {"owner", "creator_kind"}.isdisjoint(row) for row in plain_search["results"]
        )
        plain_beliefs = json.loads(
            await mcp_stdio.get_belief_tool(proposition="v2ctool", limit=10)
        )
        assert {row["id"] for row in plain_beliefs["beliefs"]} == {
            "belief-common", "belief-own-a", "belief-own-b", "belief-unclassified"
        }
        assert all(
            {"owner", "creator_kind"}.isdisjoint(row) for row in plain_beliefs["beliefs"]
        )

        fake_app = composition.app
        fake_app.retrieval = RetrievalService(
            provider, policy=RetrievalPolicy(50, 10, 4, 10, 0.0)
        )
        token = mcp_stdio._request_identity.set(identity)
        try:
            context = json.loads(
                await mcp_stdio.get_context_tool(task="v2ctool", max_results=10)
            )
        finally:
            mcp_stdio._request_identity.reset(token)
            fake_app.retrieval = fake_retrieval
        assert {row["id"] for row in context["facts"]} == {"fact-common", "fact-own-a"}
        assert {row["id"] for row in context["decisions"]} == {
            "decision-common", "decision-own-a"
        }
        rows = context["facts"] + context["decisions"]
        assert all("owner" in row and "creator_kind" in row for row in rows)

        tools = {tool.name: tool.inputSchema for tool in await mcp_stdio.mcp.list_tools()}
        expected = {"default": False, "title": "All Owners", "type": "boolean"}
        allowed = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
        for name in allowed:
            assert tools[name]["properties"]["all_owners"] == expected, name
        forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
        for name, schema in tools.items():
            properties = schema.get("properties", {})
            assert forbidden.isdisjoint(properties), name
            if name not in allowed:
                assert "all_owners" not in properties, name
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2c_no_identity_legacy_visibility_and_shape(tmp_path, monkeypatch):
    from memory_server.application.contracts import (
        ContextCommand,
        DirectCallerIdentity,
        RetrievalPolicy,
        SearchCommand,
    )
    from memory_server.application.retrieval_service import RetrievalService
    from memory_server.transports import mcp_stdio

    token = "v2cshape"
    provider = _provider(tmp_path, "shape.db")
    await provider.initialize()
    try:
        await _seed_corpus(provider, token)
        expected_fact_keys = set(Fact(id="x", subject="s", predicate="p", object="o").model_dump(mode="json"))
        expected_decision_keys = set(
            Decision(id="x", context="c", choice="ch", reason="r").model_dump(mode="json")
        )
        expected_belief_keys = set(Belief(proposition="p").model_dump(mode="json"))

        searched = await search(provider, query=token, limit=10)
        assert {row["id"] for row in searched["results"]} == {
            "fact-common", "fact-own-a", "fact-own-b", "fact-unclassified"
        }
        for row in searched["results"]:
            assert "owner" not in row and "creator_kind" not in row
            assert set(row) == expected_fact_keys

        context = await get_context(provider, task=token, max_results=10)
        assert {row["id"] for row in context["facts"]} == {
            "fact-common", "fact-own-a", "fact-own-b", "fact-unclassified"
        }
        assert {row["id"] for row in context["decisions"]} == {
            "decision-common", "decision-own-a", "decision-own-b", "decision-unclassified"
        }
        for row in context["facts"]:
            assert "owner" not in row and "creator_kind" not in row
            assert set(row) == expected_fact_keys
        for row in context["decisions"]:
            assert "owner" not in row and "creator_kind" not in row
            assert set(row) == expected_decision_keys

        composition, _, get_provider = _fake_mcp(provider)
        monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
        monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
        beliefs = json.loads(
            await mcp_stdio.get_belief_tool(proposition=token, limit=10)
        )
        assert set(beliefs) == {"total", "beliefs", "query"}
        assert set(beliefs["query"]) == {
            "proposition", "lifecycle_state", "min_confidence", "tags",
            "source", "creator", "source_id", "limit",
        }
        assert beliefs["total"] == 4
        assert {row["id"] for row in beliefs["beliefs"]} == {
            "belief-common", "belief-own-a", "belief-own-b", "belief-unclassified"
        }
        for row in beliefs["beliefs"]:
            assert "owner" not in row and "creator_kind" not in row
            assert set(row) == expected_belief_keys

        service = RetrievalService(provider, policy=RetrievalPolicy(50, 10, 4, 10, 0.0))
        direct_search = await search(provider, query=token, limit=50)
        assert await service.search(SearchCommand(query=token)) == direct_search
        direct_context = await get_context(
            provider, task=token, max_results=10, overfetch_factor=4
        )
        assert await service.get_context(
            ContextCommand(task=token, max_results=10)
        ) == direct_context

        async with await provider._get_session() as session:
            (record,) = await provider.read_fact_records(session, ("fact-own-a",))
        assert "owner" not in record.memory and "creator_kind" not in record.memory

        scoped = await search(provider, query=token, limit=10, owner_scope="direct:desk-a")
        assert {row["id"] for row in scoped["results"]} == {"fact-common", "fact-own-a"}
        assert all("owner" in row and "creator_kind" in row for row in scoped["results"])
        wide = await search(provider, query=token, limit=10, all_owners=True)
        assert {row["id"] for row in wide["results"]} == {
            "fact-common", "fact-own-a", "fact-own-b", "fact-unclassified"
        }
        assert all("owner" in row and "creator_kind" in row for row in wide["results"])
        scoped_context = await get_context(
            provider, task=token, max_results=10, owner_scope="direct:desk-a"
        )
        assert all(
            "owner" in row and "creator_kind" in row
            for row in scoped_context["facts"] + scoped_context["decisions"]
        )
        wide_context = await get_context(
            provider, task=token, max_results=10, all_owners=True
        )
        assert {row["id"] for row in wide_context["facts"]} == {
            "fact-common", "fact-own-a", "fact-own-b", "fact-unclassified"
        }
        assert all(
            "owner" in row and "creator_kind" in row
            for row in wide_context["facts"] + wide_context["decisions"]
        )

        subject_spoof = await search(
            provider, query=token, limit=10, subject=f"{token} own-a fact"
        )
        assert {row["id"] for row in subject_spoof["results"]} == {"fact-own-a"}
        assert all(
            {"owner", "creator_kind"}.isdisjoint(row) for row in subject_spoof["results"]
        )
        with pytest.raises(TypeError):
            await mcp_stdio.search_tool(query=token, owner="direct:desk-a")
        with pytest.raises(TypeError):
            await mcp_stdio.get_context_tool(
                task=token, caller_identity=DirectCallerIdentity("direct:desk-a")
            )
        with pytest.raises(TypeError):
            await mcp_stdio.get_belief_tool(proposition=token, owner="direct:desk-a")
    finally:
        await provider.close()
