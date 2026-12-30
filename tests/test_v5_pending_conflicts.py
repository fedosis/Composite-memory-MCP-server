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


async def _write_remote(provider, *, subject, predicate, object_, expected_versions=None):
    plan = LearnPlan(
        facts=[{"subject": subject, "predicate": predicate, "object": object_, "confidence": 0.95}],
        decisions=[], skills=[], admission=[],
    )
    async with provider._session_factory() as session:
        async with session.begin():
            return await remote_learn_in_session(
                session, text="v5 remote", source="v5", admitted=plan,
                extract_beliefs=False, min_belief_confidence=0.6,
                expected_versions=expected_versions or {},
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
        if "CREATE UNIQUE INDEX uq_pending_conflicts_pair_rule" in statement and not fired:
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
        await _write_remote(
            provider, subject=subject, predicate="flag", object_="false",
            expected_versions={"rr-common": 1},
        )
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
