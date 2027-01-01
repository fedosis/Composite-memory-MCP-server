"""V2B: owner-partitioned decision dedup, identified learn/set_belief, belief partition lookup."""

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

from tests.test_migration_decision_context import (
    _fixture as _decision_fixture,
)
from tests.test_migration_decision_context import (
    _seed as _decision_seed,
)
from tests.test_pr3_migration_graph import HEAD, _ini, _run, _snapshot

_ACTIVE_WHERE = "lifecycle_state IN ('candidate', 'validated', 'active')"
_DROP_INDEX = "DROP " + "INDEX"
_OLD_UNIQUE_DDL = (
    f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) "
    f"WHERE {_ACTIVE_WHERE}"
)
_DEC_INDEXES = {
    "uq_decisions_context_dedup_active": (
        "CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) "
        f"WHERE {_ACTIVE_WHERE} AND owner IS NULL"
    ),
    "uq_decisions_owner_context_dedup_active": (
        "CREATE UNIQUE INDEX uq_decisions_owner_context_dedup_active ON decisions "
        f"(owner, context, dedup_key) WHERE {_ACTIVE_WHERE} AND owner IS NOT NULL"
    ),
}
_DECISION_TEXT = "we decided to use Caddy because Nginx proved too complex"
_COMBINED_TEXT = "Docker is container. We decided to use Caddy because Nginx proved too complex."


def _decision_index_sql(db):
    with sqlite3.connect(db) as conn:
        return dict(
            conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name='decisions' "
                "AND name IN ('uq_decisions_context_dedup_active', "
                "'uq_decisions_owner_context_dedup_active')"
            ).fetchall()
        )


def _decision_flags(db):
    with sqlite3.connect(db) as conn:
        return {
            row[1]: (int(row[2]), str(row[3]), int(row[4]))
            for row in conn.execute("PRAGMA index_list('decisions')")
            if row[1] in _DEC_INDEXES
        }


def _version(db):
    with sqlite3.connect(db) as conn:
        return [row[0] for row in conn.execute("SELECT version_num FROM alembic_version")]


def _schema_snapshot(db):
    with sqlite3.connect(db) as conn:
        return conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()


def _insert_decision(db, *, decision_id, owner, context="ctx", choice="pick Caddy",
                     key="pick Caddy", state="active", source="src"):
    with sqlite3.connect(db) as conn:
        conn.execute(
            "INSERT INTO decisions(id, context, choice, dedup_key, rejected_alternatives, reason, "
            "confidence, source, creator, created_at, updated_at, verification_status, "
            "lifecycle_state, version, owner, creator_kind) VALUES (?, ?, ?, ?, '[]', 'r', 1.0, "
            "?, ?, '2026-01-01', '2026-01-01', 'candidate', ?, '1', ?, ?)",
            (
                decision_id, context, choice, key, source, owner or "system", state, owner,
                "known_identity" if owner else "legacy_label",
            ),
        )


def _db_to_version(tmp_path, name, revision):
    db = tmp_path / f"{name}.db"
    ini = _ini(tmp_path, db)
    result = _run(ini, "upgrade", revision)
    assert result.returncode == 0, result.stderr
    return db, ini


def test_v2b_upgrade_create_all_parity_and_decision_indexes(tmp_path):
    from storage.models import Base

    migrated, _ = _db_to_version(tmp_path, "migrated", "head")
    assert _version(migrated) == [HEAD]
    fresh = tmp_path / "fresh.db"
    engine = create_engine(f"sqlite:///{fresh}")
    Base.metadata.create_all(engine)
    engine.dispose()
    assert _decision_index_sql(migrated) == _DEC_INDEXES
    assert _decision_index_sql(fresh) == _DEC_INDEXES
    assert _decision_flags(migrated) == {
        "uq_decisions_context_dedup_active": (1, "c", 1),
        "uq_decisions_owner_context_dedup_active": (1, "c", 1),
    }
    assert _decision_flags(fresh) == _decision_flags(migrated)

    _insert_decision(migrated, decision_id="common", owner=None)
    _insert_decision(migrated, decision_id="own-a", owner="direct:desk-a")
    _insert_decision(migrated, decision_id="own-b", owner="direct:desk-b")
    with pytest.raises(sqlite3.IntegrityError) as error:
        _insert_decision(migrated, decision_id="own-b2", owner="direct:desk-b")
    assert str(error.value) == (
        "UNIQUE constraint failed: decisions.owner, decisions.context, decisions.dedup_key"
    )
    with pytest.raises(sqlite3.IntegrityError) as error:
        _insert_decision(migrated, decision_id="common2", owner=None)
    assert str(error.value) == "UNIQUE constraint failed: decisions.context, decisions.dedup_key"
    _insert_decision(migrated, decision_id="own-a-old", owner="direct:desk-a", state="archived")
    with sqlite3.connect(migrated) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_v2b_upgrade_0009_to_0010_preserves_rows_and_precreated_noop(tmp_path):
    from storage.models import Base

    db = tmp_path / "legacy.db"
    _decision_fixture(db)
    _decision_seed(db)
    ini = _ini(tmp_path, db)
    result = _run(ini, "upgrade", "0009")
    assert result.returncode == 0, result.stderr
    before = _snapshot(db)
    result = _run(ini, "upgrade", "0010")
    assert result.returncode == 0, result.stderr
    assert _version(db) == ["0010"]
    assert _decision_index_sql(db) == _DEC_INDEXES
    assert _snapshot(db) == before
    result = _run(ini, "upgrade", "0010")
    assert result.returncode == 0, result.stderr
    assert _version(db) == ["0010"]
    assert _snapshot(db) == before

    precreated = tmp_path / "precreated.db"
    engine = create_engine(f"sqlite:///{precreated}")
    Base.metadata.create_all(engine)
    engine.dispose()
    result = _run(_ini(tmp_path, precreated), "upgrade", "0010")
    assert result.returncode == 0, result.stderr
    assert _version(precreated) == ["0010"]
    assert _decision_index_sql(precreated) == _DEC_INDEXES


def test_v2b_upgrade_ddl_fault_atomic_and_malformed_reject(tmp_path):
    db, ini = _db_to_version(tmp_path, "fault", "0009")
    schema_before = _schema_snapshot(db)
    rows_before = _snapshot(db)
    fired = []

    def fault(conn, cursor, statement, params, context, many):
        if statement.startswith(f"{_DROP_INDEX} uq_decisions_context_dedup_active") and not fired:
            fired.append(statement)
            raise RuntimeError("injected DDL fault after drop")

    event.listen(Engine, "after_cursor_execute", fault)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(ini)), "0010")
    finally:
        event.remove(Engine, "after_cursor_execute", fault)
    assert fired
    assert _version(db) == ["0009"]
    assert _schema_snapshot(db) == schema_before
    assert _snapshot(db) == rows_before

    variants = ("missing", "non_unique", "wrong_columns", "mixed_old_plus_owner")
    for variant in variants:
        bad, bad_ini = _db_to_version(tmp_path, f"bad-{variant}", "0009")
        with sqlite3.connect(bad) as conn:
            if variant == "missing":
                conn.execute(f"{_DROP_INDEX} uq_decisions_context_dedup_active")
            elif variant == "non_unique":
                conn.execute(f"{_DROP_INDEX} uq_decisions_context_dedup_active")
                conn.execute(
                    f"CREATE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) "
                    f"WHERE {_ACTIVE_WHERE}"
                )
            elif variant == "wrong_columns":
                conn.execute(f"{_DROP_INDEX} uq_decisions_context_dedup_active")
                conn.execute(
                    f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context) "
                    f"WHERE {_ACTIVE_WHERE}"
                )
            else:
                conn.execute(
                    "CREATE UNIQUE INDEX uq_decisions_owner_context_dedup_active ON decisions "
                    f"(owner, context, dedup_key) WHERE {_ACTIVE_WHERE} AND owner IS NOT NULL"
                )
        bad_schema = _schema_snapshot(bad)
        result = _run(bad_ini, "upgrade", "0010")
        assert result.returncode != 0, variant
        assert "0010 incompatible decision indexes" in result.stderr, (variant, result.stderr)
        assert _version(bad) == ["0009"], variant
        assert _schema_snapshot(bad) == bad_schema, variant


def test_v2b_downgrade_collision_atomic_and_safe_restore(tmp_path):
    db, ini = _db_to_version(tmp_path, "collide", "0010")
    _insert_decision(db, decision_id="common", owner=None)
    _insert_decision(db, decision_id="own-a", owner="direct:desk-a")
    schema_before = _schema_snapshot(db)
    rows_before = _snapshot(db)
    result = _run(ini, "downgrade", "0009")
    assert result.returncode != 0
    assert "0010 cannot downgrade: active decision dedup_key collision across owners" in result.stderr
    assert _version(db) == ["0010"]
    assert _schema_snapshot(db) == schema_before
    assert _snapshot(db) == rows_before

    with sqlite3.connect(db) as conn:
        conn.execute("DELETE FROM decisions WHERE id='own-a'")
    rows_before = _snapshot(db)
    result = _run(ini, "downgrade", "0009")
    assert result.returncode == 0, result.stderr
    assert _version(db) == ["0009"]
    assert _decision_index_sql(db) == {"uq_decisions_context_dedup_active": _OLD_UNIQUE_DDL}
    assert _snapshot(db) == rows_before

    inactive_db, inactive_ini = _db_to_version(tmp_path, "inactive", "0010")
    _insert_decision(inactive_db, decision_id="common", owner=None)
    _insert_decision(inactive_db, decision_id="own-a", owner="direct:desk-a", state="archived")
    result = _run(inactive_ini, "downgrade", "0009")
    assert result.returncode == 0, result.stderr
    assert _version(inactive_db) == ["0009"]

    fault_db, fault_ini = _db_to_version(tmp_path, "downfault", "0010")
    schema_before = _schema_snapshot(fault_db)
    fired = []

    def fault(conn, cursor, statement, params, context, many):
        if statement.startswith(f"{_DROP_INDEX} uq_decisions_context_dedup_active") and not fired:
            fired.append(statement)
            raise RuntimeError("injected downgrade fault")

    event.listen(Engine, "after_cursor_execute", fault)
    try:
        with pytest.raises(Exception):
            command.downgrade(Config(str(fault_ini)), "0009")
    finally:
        event.remove(Engine, "after_cursor_execute", fault)
    assert fired
    assert _version(fault_db) == ["0010"]
    assert _schema_snapshot(fault_db) == schema_before


async def _service(db):
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.services.ingestion_service import MemoryIngestionService

    provider = SQLiteProvider(f"sqlite+aiosqlite:///{db}")
    await provider.initialize()
    service = MemoryIngestionService(provider._session_factory, max_active_beliefs=10)
    return provider, service


@pytest.mark.asyncio
async def test_v2b_decision_dedup_partitions_and_inactive_reuse(tmp_path):
    from storage.repositories import DecisionRepository

    from memory_server.api.learn import learn as api_learn
    from memory_server.application.contracts import DirectCallerIdentity

    db = tmp_path / "memory.db"
    provider, _ = await _service(db)
    try:
        desk_a = DirectCallerIdentity("direct:desk-a")
        desk_b = DirectCallerIdentity("direct:desk-b")
        common = await api_learn(provider, _DECISION_TEXT, source="src-common")
        own_a = await api_learn(provider, _DECISION_TEXT, source="src-a", caller_identity=desk_a)
        own_b = await api_learn(provider, _DECISION_TEXT, source="src-b", caller_identity=desk_b)
        assert len(common["decisions"]) == len(own_a["decisions"]) == len(own_b["decisions"]) == 1
        ids = {
            common["decisions"][0]["item"]["id"],
            own_a["decisions"][0]["item"]["id"],
            own_b["decisions"][0]["item"]["id"],
        }
        assert len(ids) == 3
        with sqlite3.connect(db) as conn:
            rows = {
                r[0]: (r[1], r[2], r[3])
                for r in conn.execute("SELECT id, owner, creator, creator_kind FROM decisions")
            }
            assert rows[common["decisions"][0]["item"]["id"]] == (None, "src-common", "unclassified")
            assert rows[own_a["decisions"][0]["item"]["id"]] == (
                "direct:desk-a", "direct:desk-a", "known_identity"
            )
            assert rows[own_b["decisions"][0]["item"]["id"]] == (
                "direct:desk-b", "direct:desk-b", "known_identity"
            )

        repeat = await api_learn(provider, _DECISION_TEXT, source="src-a2", caller_identity=desk_a)
        assert repeat["decisions"] == []
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (3,)
            assert conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE memory_type='decision'"
            ).fetchone() == (3,)
            assert conn.execute(
                "SELECT COUNT(*) FROM outbox_entries WHERE record_type='decision'"
            ).fetchone() == (3,)

        async with provider._session_factory() as session:
            repo = DecisionRepository(session)
            found_common = await repo.find_existing("", "use Caddy", owner=None)
            found_a = await repo.find_existing("", "use Caddy", owner="direct:desk-a")
            found_other = await repo.find_existing("", "use Caddy", owner="direct:other")
        assert found_common.id == common["decisions"][0]["item"]["id"]
        assert found_a.id == own_a["decisions"][0]["item"]["id"]
        assert found_other is None

        with sqlite3.connect(db) as conn:
            conn.execute(
                "UPDATE decisions SET lifecycle_state='archived' WHERE id=?",
                (own_a["decisions"][0]["item"]["id"],),
            )
        fresh = await api_learn(provider, _DECISION_TEXT, source="src-a3", caller_identity=desk_a)
        assert len(fresh["decisions"]) == 1
        assert fresh["decisions"][0]["item"]["id"] != own_a["decisions"][0]["item"]["id"]
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2b_decision_same_owner_race_and_cross_owner_rows(tmp_path):
    from storage.repositories import DecisionRepository

    from memory_server.api.learn import learn as api_learn
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.sqlite_provider import SQLiteProvider

    async def race(db, identity_a, identity_b):
        provider_a = SQLiteProvider(url=f"sqlite+aiosqlite:///{db}")
        provider_b = SQLiteProvider(url=f"sqlite+aiosqlite:///{db}")
        await provider_a.initialize()
        await provider_b.initialize()
        original_find = DecisionRepository.find_existing
        first, second, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = []

        async def gated(self, *args, **kwargs):
            result = await original_find(self, *args, **kwargs)
            calls.append(1)
            (first if len(calls) == 1 else second).set()
            await release.wait()
            return result

        try:
            with patch.object(DecisionRepository, "find_existing", gated):
                task_a = asyncio.create_task(
                    api_learn(provider_a, _DECISION_TEXT, source="race-a", caller_identity=identity_a)
                )
                await asyncio.wait_for(first.wait(), timeout=10)
                task_b = asyncio.create_task(
                    api_learn(provider_b, _DECISION_TEXT, source="race-b", caller_identity=identity_b)
                )
                await asyncio.wait_for(second.wait(), timeout=10)
                release.set()
                results = await asyncio.gather(task_a, task_b)
            return results
        finally:
            await provider_a.close()
            await provider_b.close()

    same_db = tmp_path / "same.db"
    same_results = await race(
        same_db, DirectCallerIdentity("direct:desk-a"), DirectCallerIdentity("direct:desk-a")
    )
    assert sorted(len(r["decisions"]) for r in same_results) == [0, 1]
    with sqlite3.connect(same_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (1,)
        assert conn.execute("SELECT owner FROM decisions").fetchone() == ("direct:desk-a",)
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE memory_type='decision'"
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT COUNT(*) FROM outbox_entries WHERE record_type='decision'"
        ).fetchone() == (1,)

    other_db = tmp_path / "other.db"
    other_results = await race(
        other_db, DirectCallerIdentity("direct:desk-a"), DirectCallerIdentity("direct:desk-b")
    )
    assert sorted(len(r["decisions"]) for r in other_results) == [1, 1]
    with sqlite3.connect(other_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (2,)
        assert {
            r[0] for r in conn.execute("SELECT owner FROM decisions")
        } == {"direct:desk-a", "direct:desk-b"}


@pytest.mark.asyncio
async def test_v2b_decision_nondedup_integrity_error_propagates(tmp_path):
    from storage.repositories import DecisionRepository

    from memory_server.api.learn import learn as api_learn
    from memory_server.application.contracts import DirectCallerIdentity

    db = tmp_path / "memory.db"
    provider, _ = await _service(db)
    try:
        captured = IntegrityError(
            "INSERT INTO decisions", {}, sqlite3.IntegrityError("UNIQUE constraint failed: receipts.id")
        )

        async def create(self, decision):
            raise captured

        with patch.object(DecisionRepository, "create", create):
            with pytest.raises(IntegrityError) as excinfo:
                await api_learn(
                    provider, _DECISION_TEXT, source="src",
                    caller_identity=DirectCallerIdentity("direct:desk-a"),
                )
        assert excinfo.value is captured
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (0,)

        wrong_message = IntegrityError(
            "INSERT INTO decisions",
            {},
            sqlite3.IntegrityError("UNIQUE constraint failed: decisions.context, decisions.dedup_key"),
        )

        async def create_wrong(self, decision):
            raise wrong_message

        with patch.object(DecisionRepository, "create", create_wrong):
            with pytest.raises(IntegrityError) as excinfo:
                await api_learn(
                    provider, _DECISION_TEXT, source="src",
                    caller_identity=DirectCallerIdentity("direct:desk-b"),
                )
        assert excinfo.value is wrong_message
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (0,)
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2b_learn_identity_partitions_facts_decisions_beliefs(tmp_path, monkeypatch):
    from memory_server.api.learn import learn as api_learn
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.extractors.belief_extractor import BeliefExtractor, ExtractedBelief

    async def extract(self, text):
        return [ExtractedBelief(proposition="Docker container plugin is effective", confidence=0.9)]

    monkeypatch.setattr(BeliefExtractor, "extract", extract)
    db = tmp_path / "memory.db"
    provider, _ = await _service(db)
    try:
        desk_a = DirectCallerIdentity("direct:desk-a")
        desk_b = DirectCallerIdentity("direct:desk-b")
        common = await api_learn(
            provider, _COMBINED_TEXT, source="common-src", extract_beliefs=True,
            min_belief_confidence=0.1,
        )
        own_a = await api_learn(
            provider, _COMBINED_TEXT, source="a-src", extract_beliefs=True,
            min_belief_confidence=0.1, caller_identity=desk_a,
        )
        own_b = await api_learn(
            provider, _COMBINED_TEXT, source="b-src", extract_beliefs=True,
            min_belief_confidence=0.1, caller_identity=desk_b,
        )
        for result in (common, own_a, own_b):
            assert len(result["facts"]) == 1 and len(result["decisions"]) == 1
            assert len(result["beliefs"]) == 1
        with sqlite3.connect(db) as conn:
            fact_rows = {r[0]: r[1:] for r in conn.execute("SELECT id, owner, creator, creator_kind FROM facts")}
            decision_rows = {r[0]: r[1:] for r in conn.execute(
                "SELECT id, owner, creator, creator_kind FROM decisions"
            )}
            belief_rows = {r[0]: r[1:] for r in conn.execute(
                "SELECT id, owner, creator, creator_kind FROM beliefs"
            )}
        assert fact_rows[common["facts"][0]["item"]["id"]] == (None, "common-src", "unclassified")
        assert decision_rows[common["decisions"][0]["item"]["id"]] == (None, "common-src", "unclassified")
        assert belief_rows[common["beliefs"][0]["belief"]["id"]] == (None, "common-src", "unclassified")
        for result, owner in ((own_a, "direct:desk-a"), (own_b, "direct:desk-b")):
            assert fact_rows[result["facts"][0]["item"]["id"]] == (owner, owner, "known_identity")
            assert decision_rows[result["decisions"][0]["item"]["id"]] == (
                owner, owner, "known_identity"
            )
            assert belief_rows[result["beliefs"][0]["belief"]["id"]] == (
                owner, owner, "known_identity"
            )

        before_common = (fact_rows, decision_rows, belief_rows)
        repeat = await api_learn(
            provider, _COMBINED_TEXT, source="a-src2", extract_beliefs=True,
            min_belief_confidence=0.1, caller_identity=desk_a,
        )
        assert repeat["decisions"] == []
        assert repeat["facts"] and repeat["facts"][0]["item"]["id"] == own_a["facts"][0]["item"]["id"]
        assert repeat["beliefs"][0]["belief"]["id"] == own_a["beliefs"][0]["belief"]["id"]
        with sqlite3.connect(db) as conn:
            after = {
                r[0]: r[1:] for r in conn.execute("SELECT id, owner, creator, creator_kind FROM facts")
            }
            assert after[common["facts"][0]["item"]["id"]] == before_common[0][common["facts"][0]["item"]["id"]]
            assert after[own_b["facts"][0]["item"]["id"]] == before_common[0][own_b["facts"][0]["item"]["id"]]
            assert conn.execute("SELECT COUNT(*) FROM decisions").fetchone() == (3,)
            assert conn.execute("SELECT COUNT(*) FROM beliefs").fetchone() == (3,)
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2b_set_belief_partitioned_reinforce(tmp_path, seam02_composition):
    import json

    from storage.repositories import BeliefRepository

    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.transports import mcp_stdio

    desk_a = DirectCallerIdentity("direct:desk-a")
    desk_b = DirectCallerIdentity("direct:desk-b")

    async def call(proposition, source, identity=None, confidence=0.5):
        token = mcp_stdio._request_identity.set(identity) if identity is not None else None
        try:
            return json.loads(
                await mcp_stdio.set_belief_tool(
                    proposition=proposition, source=source, confidence=confidence
                )
            )
        finally:
            if token is not None:
                mcp_stdio._request_identity.reset(token)

    async with seam02_composition() as composition:
        common = await call("Caddy proxies HTTP", "common-src")
        own_a = await call(" caddy proxies http ", "a-src", desk_a)
        own_b = await call("Caddy proxies HTTP", "b-src", desk_b)
        ids = {common["belief"]["id"], own_a["belief"]["id"], own_b["belief"]["id"]}
        assert len(ids) == 3
        db = composition.layout.data_root / "data" / "memory.db"
        with sqlite3.connect(db) as conn:
            rows = {
                r[0]: r[1:]
                for r in conn.execute("SELECT id, owner, creator, creator_kind FROM beliefs")
            }
            assert rows[common["belief"]["id"]] == (None, "common-src", "unclassified")
            assert rows[own_a["belief"]["id"]] == (
                "direct:desk-a", "direct:desk-a", "known_identity"
            )
            assert rows[own_b["belief"]["id"]] == (
                "direct:desk-b", "direct:desk-b", "known_identity"
            )
            unique_flags = [
                (row[1], int(row[2]), str(row[3]))
                for row in conn.execute("PRAGMA index_list('beliefs')")
                if int(row[2]) == 1 and str(row[3]) == "c"
            ]
            assert unique_flags == [], unique_flags

        refreshed = await call("CADDY PROXIES HTTP", "a-src2", desk_a, confidence=0.8)
        assert refreshed["reinforced"] is True
        assert refreshed["belief"]["id"] == own_a["belief"]["id"]
        with sqlite3.connect(db) as conn:
            common_state = conn.execute(
                "SELECT confidence, version FROM beliefs WHERE id=?", (common["belief"]["id"],)
            ).fetchone()
            own_b_state = conn.execute(
                "SELECT confidence, version FROM beliefs WHERE id=?", (own_b["belief"]["id"],)
            ).fetchone()
            assert common_state == (0.5, 1)
            assert own_b_state == (0.5, 1)

        provider = composition.runtime.dependencies.sqlite
        async with provider._session_factory() as session:
            repo = BeliefRepository(session)
            assert (
                await repo.find_active_exact("Caddy proxies HTTP", owner=None)
            ).id == common["belief"]["id"]
            assert (
                await repo.find_active_exact("Caddy proxies HTTP", owner="direct:desk-a")
            ).id == own_a["belief"]["id"]
            assert await repo.find_active_exact("Caddy proxies HTTP", owner="direct:other") is None


@pytest.mark.asyncio
async def test_v2b_learn_extracted_beliefs_partitioned(tmp_path, monkeypatch):
    from memory_server.api.learn import learn as api_learn
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.extractors.belief_extractor import BeliefExtractor, ExtractedBelief

    async def extract(self, text):
        return [ExtractedBelief(proposition="Docker container plugin is effective", confidence=0.9)]

    monkeypatch.setattr(BeliefExtractor, "extract", extract)
    db = tmp_path / "memory.db"
    provider, _ = await _service(db)
    try:
        desk_a = DirectCallerIdentity("direct:desk-a")
        desk_b = DirectCallerIdentity("direct:desk-b")

        async def capture(identity):
            seen = []

            def trace(conn, cursor, statement, params, context, many):
                if "beliefs" in statement and "FROM beliefs" in statement:
                    seen.append((statement, params))

            event.listen(provider.engine.sync_engine, "before_cursor_execute", trace)
            try:
                result = await api_learn(
                    provider, "Docker is container. Some unrelated sentence here.",
                    source="src", extract_beliefs=True, min_belief_confidence=0.1,
                    caller_identity=identity,
                )
            finally:
                event.remove(provider.engine.sync_engine, "before_cursor_execute", trace)
            return result, seen

        common, common_sql = await capture(None)
        own_a, own_a_sql = await capture(desk_a)
        own_b, _ = await capture(desk_b)
        ids = {
            common["beliefs"][0]["belief"]["id"],
            own_a["beliefs"][0]["belief"]["id"],
            own_b["beliefs"][0]["belief"]["id"],
        }
        assert len(ids) == 3
        scoped = [s for s in own_a_sql if "beliefs.owner = ?" in s[0]]
        assert scoped, own_a_sql
        for statement, _ in scoped:
            where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
            assert "beliefs.owner = ?" in where
            if "LIMIT" in statement:
                assert statement.index("WHERE") < statement.index("LIMIT")
            assert "beliefs_fts" not in statement

        repeat, repeat_sql = await capture(desk_a)
        assert repeat["beliefs"][0]["belief"]["id"] == own_a["beliefs"][0]["belief"]["id"]
        assert repeat["beliefs"][0]["reinforced"] is True
        assert any("LIMIT" in s[0] and "beliefs.owner = ?" in s[0] for s in repeat_sql), repeat_sql
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM beliefs").fetchone() == (3,)
            rows = {
                r[0]: r[1:] for r in conn.execute("SELECT id, owner, creator, creator_kind FROM beliefs")
            }
            assert rows[common["beliefs"][0]["belief"]["id"]] == (None, "src", "unclassified")
            assert rows[own_a["beliefs"][0]["belief"]["id"]] == (
                "direct:desk-a", "direct:desk-a", "known_identity"
            )
            assert rows[own_b["beliefs"][0]["belief"]["id"]] == (
                "direct:desk-b", "direct:desk-b", "known_identity"
            )
    finally:
        await provider.close()


@pytest.mark.asyncio
async def test_v2b_direct_tool_identity_forwarding(tmp_path, seam02_composition):
    import inspect
    import json

    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.transports import mcp_stdio

    for name in ("learn_tool", "set_belief_tool"):
        params = inspect.signature(getattr(mcp_stdio, name)).parameters
        assert "caller_identity" not in params and "owner" not in params, name

    identity = DirectCallerIdentity("direct:desk-a")
    async with seam02_composition() as composition:
        token = mcp_stdio._request_identity.set(identity)
        try:
            learn_result = json.loads(
                await mcp_stdio.learn_tool(text=_COMBINED_TEXT, source="tool-src")
            )
            belief_result = json.loads(
                await mcp_stdio.set_belief_tool(
                    proposition="Tool belief proposition", source="tool-src"
                )
            )
        finally:
            mcp_stdio._request_identity.reset(token)
        assert learn_result["decisions"] and belief_result["belief"]["proposition"]
        db = composition.layout.data_root / "data" / "memory.db"
        with sqlite3.connect(db) as conn:
            fact_owner = conn.execute(
                "SELECT owner, creator, creator_kind FROM facts WHERE id=?",
                (learn_result["facts"][0]["item"]["id"],),
            ).fetchone()
            decision_owner = conn.execute(
                "SELECT owner, creator, creator_kind FROM decisions WHERE id=?",
                (learn_result["decisions"][0]["item"]["id"],),
            ).fetchone()
            belief_owner = conn.execute(
                "SELECT owner, creator, creator_kind FROM beliefs WHERE id=?",
                (belief_result["belief"]["id"],),
            ).fetchone()
        for row in (fact_owner, decision_owner, belief_owner):
            assert row == ("direct:desk-a", "direct:desk-a", "known_identity"), row
