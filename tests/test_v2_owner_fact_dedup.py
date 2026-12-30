"""V2A: owner-partitioned fact dedup and SQL-before-limit reads (synthetic DBs only)."""

from __future__ import annotations

import asyncio
import sqlite3
from unittest.mock import patch

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from tests.test_pr3_migration_graph import HEAD, _ini, _run, _seed, _snapshot

_ACTIVE_WHERE = "lifecycle_state IN ('candidate', 'validated', 'active')"
_DROP_INDEX = "DROP " + "INDEX"
_DROP_TABLE = "DROP " + "TABLE"
_TRIO = {
    "uq_facts_spo_active": f"CREATE INDEX uq_facts_spo_active ON facts (dedup_key) WHERE {_ACTIVE_WHERE}",
    "uq_facts_spo_common_active": (
        f"CREATE UNIQUE INDEX uq_facts_spo_common_active ON facts (dedup_key) "
        f"WHERE {_ACTIVE_WHERE} AND owner IS NULL"
    ),
    "uq_facts_owner_spo_active": (
        f"CREATE UNIQUE INDEX uq_facts_owner_spo_active ON facts (owner, dedup_key) "
        f"WHERE {_ACTIVE_WHERE} AND owner IS NOT NULL"
    ),
}
_TRIO_FLAGS = {
    "uq_facts_spo_active": (0, "c", 1),
    "uq_facts_spo_common_active": (1, "c", 1),
    "uq_facts_owner_spo_active": (1, "c", 1),
}
_OLD_UNIQUE_DDL = (
    f"CREATE UNIQUE INDEX uq_facts_spo_active ON facts (dedup_key) WHERE {_ACTIVE_WHERE}"
)


def _index_sql(db):
    with sqlite3.connect(db) as conn:
        return dict(
            conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name='facts' "
                "AND name IN ('uq_facts_spo_active', 'uq_facts_spo_common_active', 'uq_facts_owner_spo_active')"
            ).fetchall()
        )


def _trio_flags(db):
    with sqlite3.connect(db) as conn:
        return {
            row[1]: (int(row[2]), str(row[3]), int(row[4]))
            for row in conn.execute("PRAGMA index_list('facts')")
            if row[1] in _TRIO
        }


def _version(db):
    with sqlite3.connect(db) as conn:
        return [row[0] for row in conn.execute("SELECT version_num FROM alembic_version")]


def _schema_snapshot(db):
    with sqlite3.connect(db) as conn:
        return conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()


def _insert_fact(db, *, fact_id, key, owner, state="active", subject="Widget", predicate="uses",
                 obj="Caddy", source="src", confidence=1.0):
    with sqlite3.connect(db) as conn:
        conn.execute(
            "INSERT INTO facts(id, subject, predicate, object, dedup_key, confidence, creator, source, "
            "created_at, updated_at, verification_status, lifecycle_state, version, owner, creator_kind) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01', '2026-01-01', 'candidate', ?, '1', ?, ?)",
            (
                fact_id, subject, predicate, obj, key, confidence, owner or "system", source, state,
                owner, "known_identity" if owner else "legacy_label",
            ),
        )


def test_v2_upgrade_create_all_parity_and_resolver(tmp_path):
    from storage.models import Base

    from memory_server.providers.sqlite_provider import SQLiteProvider

    upgraded = tmp_path / "upgraded.db"
    result = _run(_ini(tmp_path, upgraded))
    assert result.returncode == 0, result.stderr
    assert _version(upgraded) == [HEAD]
    fresh = tmp_path / "fresh.db"
    engine = create_engine(f"sqlite:///{fresh}")
    Base.metadata.create_all(engine)
    engine.dispose()
    assert _index_sql(upgraded) == _TRIO
    assert _index_sql(fresh) == _TRIO
    assert _trio_flags(upgraded) == _TRIO_FLAGS
    assert _trio_flags(fresh) == _TRIO_FLAGS

    from storage.dedup import fact_dedup_key

    key = fact_dedup_key("Widget", "uses", "Caddy")
    _insert_fact(upgraded, fact_id="common", key=key, owner=None)
    _insert_fact(upgraded, fact_id="own-a", key=key, owner="direct:desk-a")
    _insert_fact(upgraded, fact_id="own-b", key=key, owner="direct:desk-b")
    with pytest.raises(sqlite3.IntegrityError) as error:
        _insert_fact(upgraded, fact_id="own-a2", key=key, owner="direct:desk-a")
    assert "UNIQUE constraint failed: facts.owner, facts.dedup_key" in str(error.value)
    with pytest.raises(sqlite3.IntegrityError) as error:
        _insert_fact(upgraded, fact_id="common2", key=key, owner=None)
    assert "UNIQUE constraint failed: facts.dedup_key" in str(error.value)
    _insert_fact(upgraded, fact_id="own-a-old", key=key, owner="direct:desk-a", state="archived")
    with sqlite3.connect(upgraded) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []

    async def resolve():
        provider = SQLiteProvider(f"sqlite+aiosqlite:///{upgraded}")
        await provider.initialize()
        try:
            async with provider._session_factory() as session:
                rows = await provider.resolve_fact_rows(
                    session, (("Widget", "uses", "Caddy"),), include_inactive=False, active_indexed=True
                )
            return sorted(row.id for row in rows)
        finally:
            await provider.close()

    assert asyncio.run(resolve()) == ["common", "own-a", "own-b"]


def test_v2_precreated_bridge_exact_trio_and_fail_closed(tmp_path):
    from storage.models import Base

    def precreated(path):
        engine = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(engine)
        engine.dispose()
        _seed(path)

    db = tmp_path / "runtime.db"
    precreated(db)
    before = _snapshot(db)
    expected = {table: (columns.copy(), rows.copy()) for table, (columns, rows) in before.items()}
    for table in ("facts", "decisions", "beliefs"):
        columns, rows = expected[table]
        kind_idx = columns.index("creator_kind")
        for i, row in enumerate(rows):
            rows[i] = row[:kind_idx] + ("legacy_label",) + row[kind_idx + 1 :]
    result = _run(_ini(tmp_path, db))
    assert result.returncode == 0, result.stderr
    assert _version(db) == [HEAD]
    assert _index_sql(db) == _TRIO
    assert _snapshot(db) == expected

    for variant in ("missing_owner", "non_unique_common"):
        broken = tmp_path / f"{variant}.db"
        precreated(broken)
        with sqlite3.connect(broken) as conn:
            if variant == "missing_owner":
                conn.execute(f"{_DROP_INDEX} uq_facts_owner_spo_active")
            else:
                conn.execute(f"{_DROP_INDEX} uq_facts_spo_common_active")
                conn.execute(
                    f"CREATE INDEX uq_facts_spo_common_active ON facts (dedup_key) "
                    f"WHERE {_ACTIVE_WHERE} AND owner IS NULL"
                )
        trio_before = _index_sql(broken)
        rows_before = _snapshot(broken)["facts"]
        result = _run(_ini(tmp_path, broken))
        assert result.returncode != 0, f"{variant}: expected fail-closed upgrade rejection"
        assert _version(broken) != [HEAD]
        assert _index_sql(broken) == trio_before, f"{variant}: index silently rewritten"
        assert _snapshot(broken)["facts"] == rows_before, f"{variant}: row data mutated"


def test_v2_upgrade_ddl_fault_is_atomic(tmp_path):
    db = tmp_path / "fault.db"
    ini = _ini(tmp_path, db)
    result = _run(ini, "upgrade", "0008")
    assert result.returncode == 0, result.stderr
    schema_before = _schema_snapshot(db)
    rows_before = _snapshot(db)
    fired = []

    def fault(conn, cursor, statement, params, context, many):
        if statement.startswith(f"{_DROP_INDEX} uq_facts_spo_active") and not fired:
            fired.append(statement)
            raise RuntimeError("injected DDL fault after drop")

    event.listen(Engine, "after_cursor_execute", fault)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(ini)), "head")
    finally:
        event.remove(Engine, "after_cursor_execute", fault)
    assert fired
    assert _version(db) == ["0008"]
    assert _schema_snapshot(db) == schema_before
    assert _snapshot(db) == rows_before


def test_v2_upgrade_rejects_malformed_indexes(tmp_path):
    db = tmp_path / "malformed.db"
    ini = _ini(tmp_path, db)
    assert _run(ini, "upgrade", "0008").returncode == 0
    with sqlite3.connect(db) as conn:
        conn.execute(f"{_DROP_INDEX} uq_facts_spo_active")
        conn.execute("CREATE UNIQUE INDEX uq_facts_spo_active ON facts (dedup_key)")
    schema_before = _schema_snapshot(db)
    result = _run(ini)
    assert result.returncode != 0
    assert "0009 incompatible fact indexes" in result.stderr
    assert _version(db) == ["0008"]
    assert _schema_snapshot(db) == schema_before


def test_v2_downgrade_collision_is_atomic(tmp_path):
    db = tmp_path / "collision.db"
    ini = _ini(tmp_path, db)
    assert _run(ini).returncode == 0
    _insert_fact(db, fact_id="own-a", key="dup-key", owner="direct:desk-a")
    _insert_fact(db, fact_id="own-b", key="dup-key", owner="direct:desk-b")
    schema_before = _schema_snapshot(db)
    rows_before = _snapshot(db)
    result = _run(ini, "downgrade", "0008")
    assert result.returncode != 0
    assert "cannot downgrade: active dedup_key collision across owners" in result.stderr
    assert _version(db) == [HEAD]
    assert _schema_snapshot(db) == schema_before
    assert _snapshot(db) == rows_before


def test_v2_downgrade_without_collision_restores_0008(tmp_path):
    db = tmp_path / "downgrade.db"
    ini = _ini(tmp_path, db)
    assert _run(ini).returncode == 0
    _insert_fact(db, fact_id="common", key="one-key", owner=None)
    rows_before = _snapshot(db)
    result = _run(ini, "downgrade", "0008")
    assert result.returncode == 0, result.stderr
    assert _version(db) == ["0008"]
    assert _index_sql(db) == {"uq_facts_spo_active": _OLD_UNIQUE_DDL}
    assert _snapshot(db) == rows_before


async def _service(db):
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.services.ingestion_service import MemoryIngestionService

    provider = SQLiteProvider(f"sqlite+aiosqlite:///{db}")
    await provider.initialize()
    service = MemoryIngestionService(provider._session_factory, max_active_beliefs=10)
    return provider, service


@pytest.mark.asyncio
async def test_v2_remember_partitions_and_inactive_reuse(tmp_path):
    from memory_server.application.contracts import DirectCallerIdentity

    db = tmp_path / "memory.db"
    provider, service = await _service(db)
    try:
        desk_a = DirectCallerIdentity("direct:desk-a")
        desk_b = DirectCallerIdentity("direct:desk-b")
        first = await service.remember("Widget", "uses", "Caddy", confidence=0.4, source="a",
                                       caller_identity=desk_a)
        second = await service.remember("Widget", "uses", "Caddy", source="b", caller_identity=desk_b)
        common = await service.remember("Widget", "uses", "Caddy", source="c")
        ids = {first["fact"].id, second["fact"].id, common["fact"].id}
        assert len(ids) == 3
        repeat = await service.remember("Widget", "uses", "Caddy", confidence=0.9, source="a2",
                                        caller_identity=desk_a)
        assert repeat["fact"].id == first["fact"].id
        assert repeat["fact"].confidence == pytest.approx(0.9)
        with sqlite3.connect(db) as conn:
            rows = dict(conn.execute("SELECT id, owner FROM facts").fetchall())
            assert rows[first["fact"].id] == "direct:desk-a"
            assert rows[second["fact"].id] == "direct:desk-b"
            assert rows[common["fact"].id] is None
            assert conn.execute("SELECT COUNT(*) FROM receipts WHERE id=?", (first["fact"].id,)).fetchone() == (1,)
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE facts SET lifecycle_state='archived' WHERE id=?", (first["fact"].id,))
        reused = await service.remember("Widget", "uses", "Caddy", source="a3", caller_identity=desk_a)
        assert reused["fact"].id not in ids
        repeat_common = await service.remember("Widget", "uses", "Caddy", source="c2")
        assert repeat_common["fact"].id == common["fact"].id
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2_same_owner_race_and_different_owner_writes(tmp_path):
    from storage.repositories import FactRepository

    from memory_server.application.contracts import DirectCallerIdentity

    async def race(db, owner_a, owner_b):
        provider, service = await _service(db)
        try:
            factory = provider._session_factory
            original_find = FactRepository.find_existing
            loser_read, winner_done = asyncio.Event(), asyncio.Event()

            async def find(self, *args, **kwargs):
                result = await original_find(self, *args, **kwargs)
                if asyncio.current_task().get_name() == "race-loser" and not loser_read.is_set():
                    assert result is None
                    loser_read.set()
                    await winner_done.wait()
                return result

            async def lose():
                async with factory() as session, session.begin():
                    return await service.remember_in_session(
                        session, subject="Widget", predicate="uses", object="Caddy", source="loser",
                        caller_identity=DirectCallerIdentity(owner_b),
                    )

            with patch.object(FactRepository, "find_existing", find):
                async with asyncio.TaskGroup() as group:
                    loser = group.create_task(lose(), name="race-loser")
                    await asyncio.wait_for(loser_read.wait(), timeout=10)
                    winner = await service.remember(
                        "Widget", "uses", "Caddy", source="winner",
                        caller_identity=DirectCallerIdentity(owner_a),
                    )
                    winner_done.set()
            return winner["fact"].id, loser.result()["fact"].id
        finally:
            await provider.close()

    same_db = tmp_path / "same.db"
    same_winner, same_loser = await race(same_db, "direct:desk-a", "direct:desk-a")
    assert same_loser == same_winner
    with sqlite3.connect(same_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone() == (1,)

    other_db = tmp_path / "other.db"
    win, lose = await race(other_db, "direct:desk-a", "direct:desk-b")
    assert lose != win
    with sqlite3.connect(other_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone() == (2,)


@pytest.mark.asyncio
async def test_v2_nondedup_integrity_error_propagates(tmp_path):
    from storage.repositories import FactRepository

    db = tmp_path / "memory.db"
    provider, service = await _service(db)
    try:
        await service.remember("Widget", "uses", "Caddy", source="keeper")
        factory = provider._session_factory
        original_find = FactRepository.find_existing
        calls = []

        async def find(self, *args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                return None
            return await original_find(self, *args, **kwargs)

        captured = IntegrityError(
            "INSERT INTO receipts", {}, sqlite3.IntegrityError("UNIQUE constraint failed: receipts.id")
        )

        async def create(self, fact):
            raise captured

        with patch.object(FactRepository, "find_existing", find), patch.object(FactRepository, "create", create):
            with pytest.raises(IntegrityError) as excinfo:
                async with factory() as session, session.begin():
                    await service.remember_in_session(
                        session, subject="Widget", predicate="uses", object="Caddy", source="other"
                    )
        assert excinfo.value is captured
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM facts").fetchone() == (1,)
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2_search_scope_before_limit_fts_and_like(tmp_path):
    from storage.dedup import fact_dedup_key

    db = tmp_path / "search.db"
    assert _run(_ini(tmp_path, db)).returncode == 0
    key = ("v2orchid", "uses", "item")
    dedup = fact_dedup_key(*key)
    _insert_fact(db, fact_id="common", key=dedup, owner=None, subject="v2orchid", obj="common", source="s")
    _insert_fact(db, fact_id="own-a", key=dedup + "a", owner="direct:desk-a", subject="v2orchid",
                 obj="item-a", source="s")
    _insert_fact(db, fact_id="own-b", key=dedup + "b", owner="direct:desk-b", subject=" ".join(["v2orchid"] * 8),
                 obj="item-b", source="s")

    provider, _ = await _service(db)
    try:
        seen = []
        engine = provider.engine.sync_engine

        def trace(conn, cursor, statement, params, context, many):
            if "facts" in statement:
                seen.append((statement, params))

        event.listen(engine, "before_cursor_execute", trace)
        try:
            rows = await provider.search_facts(text="v2orchid", limit=2, owner_scope="direct:desk-a")
        finally:
            event.remove(engine, "before_cursor_execute", trace)
        assert {row.id for row in rows} == {"common", "own-a"}
        assert any("facts.owner = ?" in statement for statement, _ in seen)
        for statement, _ in seen:
            if "facts.owner = ?" in statement:
                where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
                assert "facts.owner = ?" in where and "facts.owner IS NULL" in where
                assert statement.index("WHERE") < statement.index("LIMIT")

        with sqlite3.connect(db) as conn:
            conn.execute(f"{_DROP_TABLE} facts_fts")
        fallback = await provider.search_facts(text="v2orchid", limit=2, owner_scope="direct:desk-a")
        assert {row.id for row in fallback} == {"common", "own-a"}
        unscoped = await provider.search_facts(text="v2orchid", limit=10, owner_scope=None)
        assert {"common", "own-a", "own-b"} <= {row.id for row in unscoped}
    finally:
        await provider.close()
