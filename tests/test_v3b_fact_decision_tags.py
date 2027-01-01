"""V3B: canonical tags for facts and decisions (registry reuse, pre-limit filters, MCP display)."""
from __future__ import annotations

import importlib.util
import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from jsonschema import Draft202012Validator
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from storage.models import Base, DecisionTagORM, FactTagORM, TagORM
from storage.repositories.tag_repo import TagRepository

from memory_server.api.get_context import get_context
from memory_server.api.search import search
from memory_server.models import Decision, Fact
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.services.ingestion_service import MemoryIngestionService, _resolve_learn_tags
from tests.test_pr3_migration_graph import _ini, _run, _snapshot

PROD = Path(__file__).resolve().parents[1]
CORE_TABLES = ("facts", "decisions", "beliefs", "tags", "tag_aliases", "belief_tags", "pending_conflicts",)
TAG_TABLES = ("fact_tags", "decision_tags")
def _sub(tmp_path, name):
    d = tmp_path / name
    d.mkdir()
    db = d / "memory.db"
    return db, _ini(d, db)
def _version(db):
    with sqlite3.connect(db) as c:
        return [r[0] for r in c.execute("SELECT version_num FROM alembic_version ORDER BY 1")]
def _db_path(provider):
    return provider._url.split("///", 1)[1]
def _provider(db):
    return SQLiteProvider(f"sqlite+aiosqlite:///{db}")
def _load_migration():
    spec = importlib.util.spec_from_file_location(
        "v3b_migration_0013", PROD / "alembic/versions/0013_fact_decision_tags.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
async def _tagop(provider, method, *args):
    async with await provider._get_session() as session:
        result = await getattr(TagRepository(session), method)(*args)
        await session.commit()
        return result
@contextmanager
def _capture(provider):
    statements = []
    def trace(conn, cursor, statement, params, context, many):
        statements.append((statement, params))
    engine = provider.engine.sync_engine
    event.listen(engine, "before_cursor_execute", trace)
    try:
        yield statements
    finally:
        event.remove(engine, "before_cursor_execute", trace)
def _pick(statements, needle, *, exclude=None):
    hits = [
        (statement, params)
        for statement, params in statements
        if needle in statement and (exclude is None or exclude not in statement)
    ]
    assert len(hits) == 1, [statement for statement, _ in statements]
    return hits[0]
def _param_values(params):
    if isinstance(params, dict):
        return list(params.values())
    return list(params or ())
def _rows(db, table):
    with sqlite3.connect(db) as c:
        cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
        if not cols:
            return []
        order = ", ".join(f'"{col}"' for col in cols)
        return c.execute(f'SELECT * FROM "{table}" ORDER BY {order}').fetchall()
def _table_snapshot(db, tables):
    with sqlite3.connect(db) as c:
        out = {
            "__schema__": c.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
            ).fetchall()
        }
        for table in tables:
            cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
            order = ", ".join(f'"{col}"' for col in cols)
            out[table] = (c.execute(f'SELECT * FROM "{table}" ORDER BY {order}').fetchall() if cols else [])
        return out
def _db_snapshot(db):
    with sqlite3.connect(db) as c:
        tables = [
            r[0]
            for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts%' ORDER BY name"
            )
        ]
    return _table_snapshot(db, tables)
def _shape(db):
    out = {}
    with sqlite3.connect(db) as c:
        for table in TAG_TABLES:
            row = c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            sql = " ".join((row[0] if row else "").split())
            fks = sorted(tuple(r) for r in c.execute(f"PRAGMA foreign_key_list('{table}')").fetchall())
            columns = [tuple(r) for r in c.execute(f"PRAGMA table_xinfo('{table}')").fetchall()]
            indexes = []
            for r in c.execute(f"PRAGMA index_list('{table}')").fetchall():
                idx_sql = c.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (r[1],)).fetchone()
                indexes.append((r[1], int(r[2]), str(r[3]), " ".join((idx_sql[0] or "").split()) if idx_sql else "",))
            out[table] = (sql, sorted(indexes), columns, fks)
    return out
def _joins(db, table, record_col, record_id):
    with sqlite3.connect(db) as c:
        rows = c.execute(
            f"SELECT t.canonical_name FROM {table} j JOIN tags t ON t.id = j.tag_id "
            f"WHERE j.{record_col} = ? ORDER BY t.canonical_name, t.id",
            (record_id,),
        ).fetchall()
    return [row[0] for row in rows]
def _tag_count(db):
    with sqlite3.connect(db) as c:
        return c.execute("SELECT COUNT(*) FROM tags").fetchone()[0]
def _stamp(day):
    return datetime(2026, 1, day, tzinfo=timezone.utc)
async def _seed_fact(
    provider,
    ident,
    *,
    owner=None,
    kind="legacy_label",
    subject=None,
    predicate="relates",
    object_=None,
    confidence=0.8,
    day=10,
):
    dt = _stamp(day)
    fact = Fact(
        id=ident,
        subject=subject if subject is not None else f"v3bneedle {ident}",
        predicate=predicate,
        object=object_ if object_ is not None else ident,
        confidence=confidence,
        source="test",
        creator="test",
        created_at=dt,
        updated_at=dt,
        verification_status="verified",
        lifecycle_state="active",
    )
    fact._owner = owner
    fact._creator_kind = kind
    await provider.create_fact(fact)
async def _seed_decision(
    provider,
    ident,
    *,
    owner=None,
    kind="legacy_label",
    context=None,
    choice=None,
    reason=None,
    confidence=0.8,
    day=10,
):
    dt = _stamp(day)
    decision = Decision(
        id=ident,
        context=context if context is not None else f"v3bneedle {ident}",
        choice=choice if choice is not None else f"choice {ident}",
        rejected_alternatives=[],
        reason=reason if reason is not None else f"reason {ident}",
        confidence=confidence,
        source="test",
        creator="test",
        created_at=dt,
        updated_at=dt,
        verification_status="verified",
        lifecycle_state="active",
    )
    decision._owner = owner
    decision._creator_kind = kind
    await provider.create_decision(decision)
def _base_fact_keys():
    return set(Fact(id="base-f", subject="s", predicate="p", object="o").model_dump(mode="json"))
def _base_decision_keys():
    return set(Decision(id="base-d", context="c", choice="ch", reason="r").model_dump(mode="json"))
class _FakeRuntime:
    def __init__(self):
        self.admitted = 0
        self.released = 0
    def admit(self):
        self.admitted += 1
        return "token"
    def release_admitted(self, token):
        assert token == "token"
        self.released += 1
class _FakeComposition:
    def __init__(self, retrieval=None):
        self.runtime = _FakeRuntime()
        self.app = SimpleNamespace(retrieval=retrieval)
    async def prepare_embedding_import(self):
        # This application fixture deliberately has no embedder or outbox worker.
        pass
    async def get_graph_router(self):
        raise RuntimeError("E_PROJECTION_UNAVAILABLE: test graph")
def _install_fake_mcp(monkeypatch, provider, retrieval=None):
    from memory_server.transports import mcp_stdio
    composition = _FakeComposition(retrieval=retrieval)
    async def get_provider():
        return provider
    monkeypatch.setattr(mcp_stdio, "_runtime_or_raise", lambda: composition)
    monkeypatch.setattr(mcp_stdio, "_get_provider", get_provider)
    return mcp_stdio, composition
async def _add_ambiguous_uart(provider):
    async with await provider._get_session() as session:
        for name in ("uart", "UART"):
            session.add(
                TagORM(
                    id=f"ambiguous-{name}",
                    canonical_name=name,
                    normalized_name="uart",
                    created_at=datetime.now(timezone.utc),
                    updated_at=datetime.now(timezone.utc),
                )
            )
        await session.commit()
def _seed_core_rows(db):
    with sqlite3.connect(db) as c:
        c.execute(
            "INSERT INTO facts (id, subject, predicate, object, dedup_key, confidence, source, "
            "creator, created_at, updated_at, verification_status, lifecycle_state, version, "
            "owner, creator_kind) VALUES ('f1','s','p','o','s p o',0.8,'test','test',"
            "'2026-01-01 00:00:00','2026-01-01 00:00:00','candidate','active','1',NULL,'legacy_label')"
        )
        c.execute(
            "INSERT INTO decisions (id, context, choice, rejected_alternatives, reason, confidence, "
            "source, creator, created_at, updated_at, verification_status, lifecycle_state, version, "
            "dedup_key, owner, creator_kind) VALUES ('d1','ctx','choice','[]','reason',0.8,'test',"
            "'test','2026-01-01 00:00:00','2026-01-01 00:00:00','candidate','active','0.1.0',"
            "'choice',NULL,'legacy_label')"
        )
        c.execute(
            "INSERT INTO beliefs (id, proposition, confidence, source, creator, source_ids, tags, "
            "created_at, updated_at, last_reinforced_at, version, verification_status, "
            "lifecycle_state, owner, creator_kind) VALUES ('b1','prop',0.5,'test','test','[]','[]',"
            "'2026-01-01 00:00:00','2026-01-01 00:00:00','2026-01-01 00:00:00',1,'candidate',"
            "'active',NULL,'legacy_label')"
        )
        c.execute(
            "INSERT INTO tags (id, canonical_name, normalized_name, created_at, updated_at) "
            "VALUES ('t1','tag1','tag1','2026-01-01 00:00:00','2026-01-01 00:00:00')"
        )
        c.execute(
            "INSERT INTO tag_aliases (tag_id, alias, normalized_alias, created_at) "
            "VALUES ('t1','alias1','alias1','2026-01-01 00:00:00')"
        )
        c.execute("INSERT INTO belief_tags (belief_id, tag_id) VALUES ('b1','t1')")
        c.execute(
            "INSERT INTO pending_conflicts (id, kind, common_record_id, profile_record_id, "
            "profile_owner, rule, status, created_at) VALUES ('pc1','fact','f1','f1',"
            "'direct:desk-a','rule','open','2026-01-01 00:00:00')"
        )
@pytest.mark.asyncio
async def test_v3b_migration_0013_shape_idempotent_failclosed_and_downgrade(tmp_path):
    from memory_server import profile_migration
    migration = _load_migration()
    assert migration.revision == "0013" and migration.down_revision == "0012"
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0012").returncode == 0
    _seed_core_rows(db)
    rows_before = {table: _rows(db, table) for table in CORE_TABLES}
    ddl_before = {}
    with sqlite3.connect(db) as c:
        for table in CORE_TABLES:
            ddl_before[table] = c.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()[0]
    pr3_before = _snapshot(db)
    assert _run(ini, "upgrade", "0013").returncode == 0
    assert _version(db) == ["0013"]
    for table in CORE_TABLES:
        assert _rows(db, table) == rows_before[table]
        with sqlite3.connect(db) as c:
            assert (
                c.execute(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
                ).fetchone()[0]
                == ddl_before[table]
            )
    assert _snapshot(db) == pr3_before
    assert _rows(db, "fact_tags") == [] and _rows(db, "decision_tags") == []
    fresh_db = tmp_path / "fresh.db"
    engine = create_engine(f"sqlite:///{fresh_db}")
    Base.metadata.create_all(engine)
    engine.dispose()
    assert _shape(db) == _shape(fresh_db)
    shape_after = _shape(db)
    assert _run(ini, "upgrade", "0013").returncode == 0
    assert _version(db) == ["0013"] and _shape(db) == shape_after
    pre_db, pre_ini = _sub(tmp_path, "precreated")
    assert _run(pre_ini, "upgrade", "0012").returncode == 0
    pre_engine = create_engine(f"sqlite:///{pre_db}")
    FactTagORM.__table__.create(pre_engine)
    DecisionTagORM.__table__.create(pre_engine)
    pre_engine.dispose()
    assert _run(pre_ini, "upgrade", "0013").returncode == 0
    assert _version(pre_db) == ["0013"] and _shape(pre_db) == shape_after
    partial_db, partial_ini = _sub(tmp_path, "partial")
    assert _run(partial_ini, "upgrade", "0012").returncode == 0
    with sqlite3.connect(partial_db) as c:
        c.execute(migration._TABLE_DDL["fact_tags"])
    partial_before = _table_snapshot(partial_db, TAG_TABLES)
    result = _run(partial_ini, "upgrade", "0013")
    assert result.returncode != 0 and "0013 incompatible fact decision tag schema" in result.stderr
    assert _version(partial_db) == ["0012"]
    assert _table_snapshot(partial_db, TAG_TABLES) == partial_before
    wrong_db, wrong_ini = _sub(tmp_path, "wrongshape")
    assert _run(wrong_ini, "upgrade", "0012").returncode == 0
    with sqlite3.connect(wrong_db) as c:
        c.execute("CREATE TABLE fact_tags (fact_id TEXT, tag_id TEXT)")
        c.execute("CREATE TABLE decision_tags (decision_id TEXT, tag_id TEXT)")
    wrong_before = _table_snapshot(wrong_db, TAG_TABLES)
    result = _run(wrong_ini, "upgrade", "0013")
    assert result.returncode != 0 and "0013 incompatible fact decision tag schema" in result.stderr
    assert _version(wrong_db) == ["0012"]
    assert _table_snapshot(wrong_db, TAG_TABLES) == wrong_before
    fault_db, fault_ini = _sub(tmp_path, "fault")
    assert _run(fault_ini, "upgrade", "0012").returncode == 0
    _seed_core_rows(fault_db)
    fault_rows = {table: _rows(fault_db, table) for table in CORE_TABLES}
    fired = []
    def fail_index(conn, cursor, statement, params, context, many):
        if "CREATE INDEX ix_decision_tags_tag_id_decision_id" in statement and not fired:
            fired.append(statement)
            raise RuntimeError("injected 0013 DDL fault")
    event.listen(Engine, "after_cursor_execute", fail_index)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(fault_ini)), "0013")
    finally:
        event.remove(Engine, "after_cursor_execute", fail_index)
    assert fired and _version(fault_db) == ["0012"]
    with sqlite3.connect(fault_db) as c:
        names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert not (set(TAG_TABLES) & names)
    for table in CORE_TABLES:
        assert _rows(fault_db, table) == fault_rows[table]
    for missing in ("facts", "decisions", "tags"):
        mdir = tmp_path / f"missing-{missing}"
        mdir.mkdir()
        mdb = mdir / "memory.db"
        mini = _ini(mdir, mdb)
        with sqlite3.connect(mdb) as c:
            c.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)")
            c.execute("INSERT INTO alembic_version VALUES ('0012')")
            for table in ("facts", "decisions", "tags"):
                if table != missing:
                    c.execute(f"CREATE TABLE {table} (id TEXT)")
        result = _run(mini, "upgrade", "0013")
        assert result.returncode != 0 and f"0013 requires {missing} table" in result.stderr
        assert _version(mdb) == ["0012"]
    down_db, down_ini = _sub(tmp_path, "down")
    assert _run(down_ini, "upgrade", "0012").returncode == 0
    _seed_core_rows(down_db)
    assert _run(down_ini, "upgrade", "0013").returncode == 0
    with sqlite3.connect(down_db) as c:
        c.execute("INSERT INTO fact_tags (fact_id, tag_id) VALUES ('f1','t1')")
        c.execute("INSERT INTO decision_tags (decision_id, tag_id) VALUES ('d1','t1')")
    down_rows = {table: _rows(down_db, table) for table in CORE_TABLES}
    assert _run(down_ini, "downgrade", "0012").returncode == 0
    assert _version(down_db) == ["0012"]
    with sqlite3.connect(down_db) as c:
        names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not (set(TAG_TABLES) & names)
        assert c.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    for table in CORE_TABLES:
        assert _rows(down_db, table) == down_rows[table]
    assert _run(down_ini, "upgrade", "0013").returncode == 0
    assert _version(down_db) == ["0013"] and _shape(down_db) == shape_after
    wrong_down_db, wrong_down_ini = _sub(tmp_path, "wrongdown")
    assert _run(wrong_down_ini, "upgrade", "0012").returncode == 0
    assert _run(wrong_down_ini, "upgrade", "0013").returncode == 0
    with sqlite3.connect(wrong_down_db) as c:
        c.execute("ALTER TABLE fact_tags ADD COLUMN extra TEXT")
    result = _run(wrong_down_ini, "downgrade", "0012")
    assert result.returncode != 0 and "0013 incompatible fact decision tag schema" in result.stderr
    assert _version(wrong_down_db) == ["0013"]
    with sqlite3.connect(wrong_down_db) as c:
        names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert set(TAG_TABLES) <= names
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0014"})
    graph = ScriptDirectory.from_config(Config(str(PROD / "alembic.ini")))
    assert graph.get_heads() == ["0014"]
    assert "0014_admin_audit.py" in {path.name for path in (PROD / "alembic/versions").glob("*.py")}
@pytest.mark.asyncio
async def test_v3b_registry_reuse_and_fact_decision_memberships(tmp_path):
    provider = _provider(tmp_path / "n2.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        canbus, _ = await _tagop(provider, "create", "canbus")
        canbox, _ = await _tagop(provider, "create", "canbox")
        uart, _ = await _tagop(provider, "create", "uart")
        uart_dash, _ = await _tagop(provider, "create", "u-a-r-t")
        cx7, _ = await _tagop(provider, "create", "cx-7")
        await _tagop(provider, "add_alias", cx7.id, "cx7")
        assert canbus.id != canbox.id and uart.id != uart_dash.id
        for probe in ("CX-7", "cx7", " cx7 "):
            res = await _tagop(provider, "resolve", probe)
            assert res.status == "match" and res.tag.id == cx7.id
        res = await _tagop(provider, "resolve", " CANBUS ")
        assert res.status == "match" and res.tag.id == canbus.id
        assert await _tagop(provider, "resolve_many_strict", ["cx7", "canbus"]) == (
            [cx7.id, canbus.id],
            ["cx-7", "canbus"],
        )
        count_before = _tag_count(db)
        with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
            await _tagop(provider, "resolve_many_strict", ["nope"])
        assert _tag_count(db) == count_before
        async with await provider._get_session() as session:
            session.add(
                TagORM(
                    id="ambiguous-UART",
                    canonical_name="UART",
                    normalized_name="uart",
                    created_at=datetime.now(timezone.utc),
                    updated_at=datetime.now(timezone.utc),
                )
            )
            await session.commit()
        amb = await _tagop(provider, "resolve", "Uart")
        assert amb.status == "ambiguous" and amb.tag is None
        assert [c.canonical_name for c in amb.candidates] == ["UART", "uart"]
        for method, arg in (("resolve_many_strict", "Uart"), ("resolve_filter_terms", "Uart")):
            with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS") as excinfo:
                await _tagop(provider, method, [arg])
            assert "candidates=" in str(excinfo.value)
        assert await _tagop(provider, "resolve_filter_terms", ["missing", "canbus"]) == [
            (None, "missing"),
            (canbus.id, "canbus"),
        ]
        for method in ("resolve_many_strict", "resolve_filter_terms"):
            with pytest.raises(ValueError, match="E_TAG_INVALID"):
                await _tagop(provider, method, [""])
        assert _tag_count(db) == count_before + 1
        fact = Fact(id="f-v3b-reg", subject="reg fact", predicate="rel", object="obj")
        decision = Decision(id="d-v3b-reg", context="reg ctx", choice="choice", reason="reason")
        await provider.create_fact(fact)
        await provider.create_decision(decision)
        t1, t2, t3 = canbus, canbox, cx7
        await _tagop(provider, "set_fact_membership", fact.id, [t1.id, t2.id, t1.id])
        assert _joins(db, "fact_tags", "fact_id", fact.id) == ["canbox", "canbus"]
        await _tagop(provider, "set_fact_membership", fact.id, [t2.id, t3.id])
        assert _joins(db, "fact_tags", "fact_id", fact.id) == ["canbox", "canbus", "cx-7"]
        await _tagop(provider, "set_decision_membership", decision.id, [t1.id, t2.id, t1.id])
        await _tagop(provider, "set_decision_membership", decision.id, [t2.id, t3.id])
        assert _joins(db, "decision_tags", "decision_id", decision.id) == ["canbox", "canbus", "cx-7",]
        assert await _tagop(provider, "load_fact_tag_names", [fact.id, "other"]) == {
            fact.id: ["canbox", "canbus", "cx-7"]
        }
        assert await _tagop(provider, "load_decision_tag_names", [decision.id, "other"]) == {
            decision.id: ["canbox", "canbus", "cx-7"]
        }
        fact_rows = _rows(db, "facts")
        decision_rows = _rows(db, "decisions")
        fact_memberships = _rows(db, "fact_tags")
        decision_memberships = _rows(db, "decision_tags")
        renamed = await _tagop(provider, "rename", t1.id, "renamed")
        assert renamed.id == t1.id and renamed.canonical_name == "renamed"
        assert _rows(db, "facts") == fact_rows and _rows(db, "decisions") == decision_rows
        assert _rows(db, "fact_tags") == fact_memberships
        assert _rows(db, "decision_tags") == decision_memberships
        expected = ["canbox", "cx-7", "renamed"]
        assert _joins(db, "fact_tags", "fact_id", fact.id) == expected
        assert _joins(db, "decision_tags", "decision_id", decision.id) == expected
        assert await _tagop(provider, "load_fact_tag_names", [fact.id]) == {fact.id: expected}
        assert await _tagop(provider, "load_decision_tag_names", [decision.id]) == {decision.id: expected}
        assert (await _tagop(provider, "resolve", "canbus")).status == "none"
        await _tagop(provider, "add_alias", t1.id, "canbus")
        legacy = await _tagop(provider, "resolve", "canbus")
        assert legacy.status == "match" and legacy.tag.id == t1.id
    finally:
        await provider.close()
@pytest.mark.asyncio
async def test_v3b_remember_learn_resolve_tags_and_reject_or_drop(tmp_path, monkeypatch, caplog):
    from memory_server.extractors.decision_extractor import DecisionExtractor
    from memory_server.extractors.fact_extractor import FactExtractor
    from memory_server.extractors.skill_extractor import SkillExtractor
    provider = _provider(tmp_path / "n3.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        prod, _ = await _tagop(provider, "create", "prod")
        cmms, _ = await _tagop(provider, "create", "cmms")
        ops, _ = await _tagop(provider, "create", "ops")
        await _tagop(provider, "add_alias", prod.id, "production")
        mcp_stdio, _ = _install_fake_mcp(monkeypatch, provider)
        payload = json.loads(
            await mcp_stdio.remember_tool(
                subject="V3B remember", predicate="p", object="o", tags='["prod","cmms"]'
            )
        )
        assert set(payload) == {"receipt", "fact"}
        assert "tags" not in payload["fact"]
        assert set(payload["fact"]) == _base_fact_keys()
        fid = payload["fact"]["id"]
        first_version = payload["fact"]["version"]
        assert _joins(db, "fact_tags", "fact_id", fid) == ["cmms", "prod"]
        again = json.loads(
            await mcp_stdio.remember_tool(
                subject="V3B remember", predicate="p", object="o", tags='["production","ops"]'
            )
        )
        assert again["fact"]["id"] == fid and again["fact"]["version"] > first_version
        assert _joins(db, "fact_tags", "fact_id", fid) == ["cmms", "ops", "prod"]
        untagged1 = json.loads(await mcp_stdio.remember_tool(subject="V3B untagged one", predicate="p", object="o"))
        untagged2 = json.loads(
            await mcp_stdio.remember_tool(
                subject="V3B untagged two", predicate="p", object="o", tags="[]"
            )
        )
        for item in (untagged1, untagged2):
            assert set(item) == {"receipt", "fact"}
            assert set(item["fact"]) == _base_fact_keys()
            assert item["fact"]["id"] != fid
            assert _joins(db, "fact_tags", "fact_id", item["fact"]["id"]) == []
        assert untagged1["fact"]["id"] != untagged2["fact"]["id"]
        await _add_ambiguous_uart(provider)
        before_errors = _db_snapshot(db)
        with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
            await mcp_stdio.remember_tool(subject="V3B error unknown", predicate="p", object="o", tags='["nope"]')
        assert _db_snapshot(db) == before_errors
        with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS") as excinfo:
            await mcp_stdio.remember_tool(subject="V3B error ambiguous", predicate="p", object="o", tags='["Uart"]')
        assert "candidates=" in str(excinfo.value)
        assert _db_snapshot(db) == before_errors
        for raw in ("not-json", '{"x":1}', '["ok",5]', '"str"'):
            with pytest.raises(ValueError, match="E_TAG_INVALID"):
                await mcp_stdio.remember_tool(subject="V3B error invalid", predicate="p", object="o", tags=raw)
            assert _db_snapshot(db) == before_errors
        def fixed_fact(self, text, include_regex=True):
            return [{"subject": "V3B learn fact", "predicate": "rel", "object": "obj", "confidence": 0.8}]
        def fixed_decision(self, text, include_regex=True):
            return [{"context": "V3B learn ctx", "choice": "choice one", "reason": "reason", "confidence": 0.8,}]
        monkeypatch.setattr(FactExtractor, "extract", fixed_fact)
        monkeypatch.setattr(DecisionExtractor, "extract", fixed_decision)
        monkeypatch.setattr(SkillExtractor, "extract", lambda self, text: [])
        tags_before_learn = _tag_count(db)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            learned = json.loads(
                await mcp_stdio.learn_tool(
                    text="v3b learn", source="test", tags='["prod","cmms","missing"]'
                )
            )
        assert "Dropped unresolved learn tag" in caplog.text
        assert "status=none" in caplog.text
        assert _tag_count(db) == tags_before_learn
        assert len(learned["facts"]) == 1 and len(learned["decisions"]) == 1
        learned_fid = learned["facts"][0]["item"]["id"]
        learned_did = learned["decisions"][0]["item"]["id"]
        assert "tags" not in learned["facts"][0]["item"]
        assert "tags" not in learned["decisions"][0]["item"]
        assert _joins(db, "fact_tags", "fact_id", learned_fid) == ["cmms", "prod"]
        assert _joins(db, "decision_tags", "decision_id", learned_did) == ["cmms", "prod"]
        assert learned["skills"] == [] and learned["beliefs"] == []
        assert _rows(db, "beliefs") == []
        second = json.loads(await mcp_stdio.learn_tool(text="v3b learn", source="test", tags='["ops"]'))
        assert second["facts"][0]["item"]["id"] == learned_fid
        assert _joins(db, "fact_tags", "fact_id", learned_fid) == ["cmms", "ops", "prod"]
        assert second["decisions"] == []
        assert _joins(db, "decision_tags", "decision_id", learned_did) == ["cmms", "prod"]
        monkeypatch.setattr(
            FactExtractor,
            "extract",
            lambda self, text, include_regex=True: [
                {"subject": "V3B ambiguous fact", "predicate": "rel", "object": "amb", "confidence": 0.8}
            ],
        )
        monkeypatch.setattr(
            DecisionExtractor,
            "extract",
            lambda self, text, include_regex=True: [
                {
                    "context": "V3B ambiguous ctx",
                    "choice": "amb choice",
                    "reason": "r",
                    "confidence": 0.8,
                }
            ],
        )
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            ambiguous = json.loads(
                await mcp_stdio.learn_tool(
                    text="v3b ambiguous", source="test", tags='["Uart","nope"]'
                )
            )
        assert "Dropped unresolved learn tag" in caplog.text
        assert "status=ambiguous" in caplog.text and "status=none" in caplog.text
        amb_fid = ambiguous["facts"][0]["item"]["id"]
        amb_did = ambiguous["decisions"][0]["item"]["id"]
        assert _joins(db, "fact_tags", "fact_id", amb_fid) == []
        assert _joins(db, "decision_tags", "decision_id", amb_did) == []
        assert "tags" not in ambiguous["facts"][0]["item"]
        before_malformed = _db_snapshot(db)
        with pytest.raises(ValueError, match="E_TAG_INVALID"):
            await mcp_stdio.learn_tool(text="v3b malformed", source="test", tags='{"x":1}')
        assert _db_snapshot(db) == before_malformed
        caplog.clear()
        async with await provider._get_session() as session:
            with caplog.at_level(logging.WARNING):
                ids, names = await _resolve_learn_tags(TagRepository(session), ["prod", "missing"])
        assert ids == [prod.id] and names == ["prod"]
        assert "Dropped unresolved extracted belief tag" in caplog.text
        assert "status=none" in caplog.text
    finally:
        await provider.close()
@pytest.mark.asyncio
async def test_v3b_fact_decision_and_search_prelimit_fts_like_and_owner_scope(tmp_path, monkeypatch):
    provider = _provider(tmp_path / "n4.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        prod, _ = await _tagop(provider, "create", "prod")
        ops, _ = await _tagop(provider, "create", "ops")
        await _tagop(provider, "add_alias", prod.id, "production")
        tag_ids = {"prod": prod.id, "ops": ops.id}
        facts = [
            ("f-own-both", "direct:desk-a", "known_identity", 20,
             "v3bneedle v3bneedle v3bneedle own both", ["prod", "ops"]),
            ("f-own-prod", "direct:desk-a", "known_identity", 15, "v3bneedle own prod", ["prod"]),
            ("f-own-ops", "direct:desk-a", "known_identity", 14, "v3bneedle own ops", ["ops"]),
            ("f-common-both", None, "legacy_label", 5, "v3bneedle common both", ["prod", "ops"]),
            ("f-common-prod", None, "legacy_label", 6, "v3bneedle common prod", ["prod"]),
            ("f-peer-both", "direct:desk-b", "known_identity", 20, "v3bneedle peer both", ["prod", "ops"]),
            ("f-unclass-both", None, "unclassified", 20, "v3bneedle unclass both", ["prod", "ops"]),
            ("f-untagged", "direct:desk-a", "known_identity", 20, "v3bneedle untagged", []),
            ("f-distractor", "direct:desk-a", "known_identity", 27,
             "v3bneedle v3bneedle v3bneedle v3bneedle distractor", ["prod"]),
        ]
        for ident, owner, kind, day, subject, tags in facts:
            await _seed_fact(provider, ident, owner=owner, kind=kind, day=day, subject=subject)
            if tags:
                await _tagop(provider, "set_fact_membership", ident, [tag_ids[n] for n in tags])
        decisions = [
            ("d-own-both", "direct:desk-a", "known_identity", 20,
             "v3bneedle v3bneedle v3bneedle own both", ["prod", "ops"]),
            ("d-own-prod", "direct:desk-a", "known_identity", 15, "v3bneedle own prod", ["prod"]),
            ("d-own-ops", "direct:desk-a", "known_identity", 14, "v3bneedle own ops", ["ops"]),
            ("d-common-both", None, "legacy_label", 5, "v3bneedle common both", ["prod", "ops"]),
            ("d-common-prod", None, "legacy_label", 6, "v3bneedle common prod", ["prod"]),
            ("d-peer-both", "direct:desk-b", "known_identity", 20, "v3bneedle peer both", ["prod", "ops"]),
            ("d-unclass-both", None, "unclassified", 20, "v3bneedle unclass both", ["prod", "ops"]),
            ("d-untagged", "direct:desk-a", "known_identity", 20, "v3bneedle untagged", []),
            ("d-distractor", "direct:desk-a", "known_identity", 27,
             "v3bneedle v3bneedle v3bneedle v3bneedle distractor", ["prod"]),
        ]
        for ident, owner, kind, day, context, tags in decisions:
            await _seed_decision(
                provider, ident, owner=owner, kind=kind, day=day, context=context,
                choice=f"{ident} choice", reason=f"{ident} reason",
            )
            if tags:
                await _tagop(provider, "set_decision_membership", ident, [tag_ids[n] for n in tags])
        prod_ids = {
            f.id
            for f in await provider.search_facts(
                text="v3bneedle", owner_scope="direct:desk-a", tags=["prod"], limit=50
            )
        }
        assert prod_ids == {"f-own-both", "f-own-prod", "f-common-both", "f-common-prod", "f-distractor"}
        both = await provider.search_facts(text="v3bneedle", owner_scope="direct:desk-a", tags=["prod", "ops"], limit=1)
        assert [f.id for f in both] == ["f-own-both"]
        alias_ids = {
            f.id
            for f in await provider.search_facts(
                text="v3bneedle", owner_scope="direct:desk-a", tags=["production"], limit=50
            )
        }
        assert alias_ids == prod_ids
        none_rows = await provider.search_facts(text="v3bneedle", limit=50)
        empty_rows = await provider.search_facts(text="v3bneedle", limit=50, tags=[])
        assert {f.id for f in none_rows} == {f.id for f in empty_rows}
        assert {"f-untagged", "f-peer-both", "f-unclass-both"} <= {f.id for f in none_rows}
        assert "f-untagged" not in prod_ids
        tag_count = _tag_count(db)
        assert await provider.search_facts(text="v3bneedle", tags=["nope"]) == []
        assert _tag_count(db) == tag_count
        await _add_ambiguous_uart(provider)
        with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS"):
            await provider.search_facts(text="v3bneedle", tags=["Uart"])
        with pytest.raises(ValueError, match="E_TAG_INVALID"):
            await provider.search_facts(text="v3bneedle", tags=[""])
        with _capture(provider) as tagged_cap:
            await provider.search_facts(text="v3bneedle", owner_scope="direct:desk-a", tags=["prod"], limit=50)
        fts_sql, fts_params = _pick(tagged_cap, "FROM facts_fts")
        assert "fact_tags" in fts_sql and "INDEXED BY ix_fact_tags_tag_id_fact_id" in fts_sql
        tag_pos = fts_sql.find("EXISTS (SELECT 1 FROM fact_tags")
        owner_pos = fts_sql.find("facts.owner = ")
        order_pos = fts_sql.find("ORDER BY rank")
        limit_pos = fts_sql.find("LIMIT")
        assert 0 <= tag_pos < order_pos < limit_pos
        assert 0 <= owner_pos < order_pos
        fts_values = _param_values(fts_params)
        assert prod.id in fts_values and "direct:desk-a" in fts_values
        with _capture(provider) as cap_none:
            await provider.search_facts(text="v3bneedle", tags=None, limit=50)
        with _capture(provider) as cap_empty:
            await provider.search_facts(text="v3bneedle", tags=[], limit=50)
        none_stmt = _pick(cap_none, "FROM facts_fts")
        empty_stmt = _pick(cap_empty, "FROM facts_fts")
        assert none_stmt[0] == empty_stmt[0] and none_stmt[1] == empty_stmt[1]
        assert "fact_tags" not in none_stmt[0] and "INDEXED BY" not in none_stmt[0]
        with sqlite3.connect(db) as c:
            c.execute("DROP " + "TABLE facts_fts")
        after_prod_ids = {
            f.id
            for f in await provider.search_facts(
                text="v3bneedle", owner_scope="direct:desk-a", tags=["prod"], limit=50
            )
        }
        assert after_prod_ids == prod_ids
        after_both = await provider.search_facts(
            text="v3bneedle", owner_scope="direct:desk-a", tags=["prod", "ops"], limit=1
        )
        assert [f.id for f in after_both] == ["f-own-both"]
        with _capture(provider) as like_cap:
            await provider.search_facts(text="v3bneedle", owner_scope="direct:desk-a", tags=["prod"], limit=50)
        like_sql, like_params = _pick(like_cap, "FROM facts", exclude="facts_fts")
        assert "EXISTS (SELECT 1 FROM fact_tags" in like_sql
        assert "INDEXED BY ix_fact_tags_tag_id_fact_id" in like_sql
        tag_pos = like_sql.find("EXISTS (SELECT 1 FROM fact_tags")
        order_pos = like_sql.find("ORDER BY facts.created_at DESC")
        limit_pos = like_sql.find("LIMIT")
        assert 0 <= tag_pos < order_pos < limit_pos
        assert prod.id in _param_values(like_params)
        with _capture(provider) as like_none_cap:
            await provider.search_facts(text="v3bneedle", tags=None, limit=50)
        with _capture(provider) as like_empty_cap:
            await provider.search_facts(text="v3bneedle", tags=[], limit=50)
        like_none = _pick(like_none_cap, "FROM facts", exclude="facts_fts")
        like_empty = _pick(like_empty_cap, "FROM facts", exclude="facts_fts")
        assert like_none[0] == like_empty[0] and like_none[1] == like_empty[1]
        assert "fact_tags" not in like_none[0] and "INDEXED BY" not in like_none[0]
        dec_both = await provider.search_decisions(
            text="v3bneedle", owner_scope="direct:desk-a", active_only=True,
            tags=["prod", "ops"], limit=1,
        )
        assert [d.id for d in dec_both] == ["d-own-both"]
        with _capture(provider) as dec_cap:
            await provider.search_decisions(
                text="v3bneedle", owner_scope="direct:desk-a", active_only=True,
                tags=["prod", "ops"], limit=1,
            )
        dec_sql, dec_params = _pick(dec_cap, "FROM decisions")
        assert "decision_tags" in dec_sql
        assert "INDEXED BY ix_decision_tags_tag_id_decision_id" in dec_sql
        tag_pos = dec_sql.find("EXISTS (SELECT 1 FROM decision_tags")
        order_pos = dec_sql.find("ORDER BY decisions.created_at DESC")
        limit_pos = dec_sql.find("LIMIT")
        assert 0 <= tag_pos < order_pos < limit_pos
        dec_values = _param_values(dec_params)
        assert prod.id in dec_values and ops.id in dec_values
        with _capture(provider) as dec_none_cap:
            await provider.search_decisions(text="v3bneedle", tags=None, limit=50)
        with _capture(provider) as dec_empty_cap:
            await provider.search_decisions(text="v3bneedle", tags=[], limit=50)
        dec_none = _pick(dec_none_cap, "FROM decisions")
        dec_empty = _pick(dec_empty_cap, "FROM decisions")
        assert dec_none[0] == dec_empty[0] and dec_none[1] == dec_empty[1]
        assert "decision_tags" not in dec_none[0] and "INDEXED BY" not in dec_none[0]
        with sqlite3.connect(db) as c:
            plan_f = c.execute(
                "EXPLAIN QUERY PLAN SELECT facts.id FROM facts WHERE EXISTS "
                "(SELECT 1 FROM fact_tags ft0 INDEXED BY ix_fact_tags_tag_id_fact_id "
                "WHERE ft0.fact_id = facts.id AND ft0.tag_id = ?)",
                (prod.id,),
            ).fetchall()
            plan_d = c.execute(
                "EXPLAIN QUERY PLAN SELECT decisions.id FROM decisions WHERE EXISTS "
                "(SELECT 1 FROM decision_tags dt0 INDEXED BY ix_decision_tags_tag_id_decision_id "
                "WHERE dt0.decision_id = decisions.id AND dt0.tag_id = ?)",
                (prod.id,),
            ).fetchall()
        assert any("ix_fact_tags_tag_id_fact_id" in str(r) for r in plan_f)
        assert any("ix_decision_tags_tag_id_decision_id" in str(r) for r in plan_d)
        assert "INDEXED BY ix_fact_tags_tag_id_fact_id" in fts_sql
        assert "INDEXED BY ix_decision_tags_tag_id_decision_id" in dec_sql
        mcp_stdio, _ = _install_fake_mcp(monkeypatch, provider)
        filtered = json.loads(await mcp_stdio.search_tool(query="v3bneedle", tags='["prod","ops"]', limit=50))
        assert {row["id"] for row in filtered["results"]} == {
            "f-own-both", "f-common-both", "f-peer-both", "f-unclass-both"
        }
        for row in filtered["results"]:
            assert row["tags"] == ["ops", "prod"]
            assert set(row) == _base_fact_keys() | {"tags"}
        unfiltered = json.loads(await mcp_stdio.search_tool(query="v3bneedle", limit=50))
        by_id = {row["id"]: row for row in unfiltered["results"]}
        assert "tags" not in by_id["f-untagged"]
        assert set(by_id["f-untagged"]) == _base_fact_keys()
        assert by_id["f-own-both"]["tags"] == ["ops", "prod"]
        before_ft = _rows(db, "fact_tags")
        before_dt = _rows(db, "decision_tags")
        before_facts = _rows(db, "facts")
        await _tagop(provider, "rename", prod.id, "prod-renamed")
        assert _rows(db, "fact_tags") == before_ft
        assert _rows(db, "decision_tags") == before_dt
        assert _rows(db, "facts") == before_facts
        renamed = json.loads(await mcp_stdio.search_tool(query="v3bneedle", tags='["prod-renamed","ops"]', limit=50))
        assert {row["id"] for row in renamed["results"]} == {
            "f-own-both", "f-common-both", "f-peer-both", "f-unclass-both"
        }
        for row in renamed["results"]:
            assert row["tags"] == ["ops", "prod-renamed"]
        old = json.loads(await mcp_stdio.search_tool(query="v3bneedle", tags='["prod"]', limit=50))
        assert old["results"] == [] and old["total"] == 0
        no_filter = json.loads(await mcp_stdio.search_tool(query="v3bneedle", limit=50))
        by_id2 = {row["id"]: row for row in no_filter["results"]}
        assert by_id2["f-own-both"]["tags"] == ["ops", "prod-renamed"]
        assert "tags" not in by_id2["f-untagged"]
        assert set(by_id2["f-untagged"]) == _base_fact_keys()
    finally:
        await provider.close()
@pytest.mark.asyncio
async def test_v3b_get_context_tag_filter_sql_only_and_decisions(tmp_path, monkeypatch):
    from memory_server.application.contracts import (
        ContextCommand,
        DirectCallerIdentity,
        RetrievalPolicy,
    )
    from memory_server.application.retrieval_service import RetrievalService
    provider = _provider(tmp_path / "n5.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        prod, _ = await _tagop(provider, "create", "prod")
        ops, _ = await _tagop(provider, "create", "ops")
        tag_ids = {"prod": prod.id, "ops": ops.id}
        facts = [
            ("f-ctx-own-both", "direct:desk-a", "known_identity", 10, 0.8,
             "v3bctx own both", ["prod", "ops"]),
            ("f-ctx-common-both", None, "legacy_label", 5, 0.8,
             "v3bctx common both", ["prod", "ops"]),
            ("f-ctx-own-ops", "direct:desk-a", "known_identity", 12, 0.8,
             "v3bctx own ops", ["ops"]),
            ("f-ctx-peer-both", "direct:desk-b", "known_identity", 12, 0.8,
             "v3bctx peer both", ["prod", "ops"]),
            ("f-ctx-unclass-both", None, "unclassified", 12, 0.8,
             "v3bctx unclass both", ["prod", "ops"]),
            ("f-ctx-untagged", "direct:desk-a", "known_identity", 12, 0.8,
             "v3bctx untagged", []),
            ("f-ctx-wrongtag", "direct:desk-a", "known_identity", 27, 1.0,
             "v3bctx v3bctx v3bctx v3bctx wrong tag", ["ops"]),
            ("f-ctx-wrongowner", "direct:desk-b", "known_identity", 27, 1.0,
             "v3bctx v3bctx v3bctx v3bctx wrong owner", ["prod", "ops"]),
        ]
        for ident, owner, kind, day, conf, subject, tags in facts:
            await _seed_fact(provider, ident, owner=owner, kind=kind, day=day, confidence=conf, subject=subject,)
            if tags:
                await _tagop(provider, "set_fact_membership", ident, [tag_ids[n] for n in tags])
        decisions = [
            ("d-ctx-own-both", "direct:desk-a", "known_identity", 10, 0.8,
             "v3bctx v3bctx own both", ["prod", "ops"]),
            ("d-ctx-common-both", None, "legacy_label", 5, 0.8,
             "v3bctx v3bctx common both", ["prod", "ops"]),
            ("d-ctx-own-ops", "direct:desk-a", "known_identity", 12, 0.8,
             "v3bctx v3bctx own ops", ["ops"]),
            ("d-ctx-peer-both", "direct:desk-b", "known_identity", 12, 0.8,
             "v3bctx v3bctx peer both", ["prod", "ops"]),
            ("d-ctx-unclass-both", None, "unclassified", 12, 0.8,
             "v3bctx v3bctx unclass both", ["prod", "ops"]),
            ("d-ctx-untagged", "direct:desk-a", "known_identity", 12, 0.8,
             "v3bctx untagged decision", []),
            ("d-ctx-wrongtag", "direct:desk-a", "known_identity", 27, 1.0,
             "v3bctx v3bctx v3bctx v3bctx wrong tag", ["ops"]),
            ("d-ctx-wrongowner", "direct:desk-b", "known_identity", 27, 1.0,
             "v3bctx v3bctx v3bctx v3bctx wrong owner", ["prod", "ops"]),
        ]
        for ident, owner, kind, day, conf, context, tags in decisions:
            await _seed_decision(
                provider, ident, owner=owner, kind=kind, day=day, confidence=conf,
                context=context, choice=f"{ident} choice", reason=f"{ident} reason",
            )
            if tags:
                await _tagop(provider, "set_decision_membership", ident, [tag_ids[n] for n in tags])
        def fixed_extractor(_text):
            return {
                "facts": [
                    {
                        "subject": "v3bctx v3bctx v3bctx learned",
                        "predicate": "rel",
                        "object": "v3bctx learned",
                        "confidence": 0.9,
                    }
                ],
                "decisions": [
                    {
                        "context": "v3bctx",
                        "choice": "v3bctx learned choice",
                        "reason": "v3bctx v3bctx v3bctx learned decision",
                        "alternatives": [],
                        "confidence": 0.9,
                    }
                ],
            }
        service = MemoryIngestionService(provider._session_factory)
        learned = await service.learn(
            text="v3bctx learn source",
            source="test",
            tags=["prod", "ops"],
            llm_extractor=fixed_extractor,
            caller_identity=DirectCallerIdentity("direct:desk-a"),
        )
        learned_fid = learned["facts"][0]["item"]["id"]
        learned_did = learned["decisions"][0]["item"]["id"]
        assert _joins(db, "fact_tags", "fact_id", learned_fid) == ["ops", "prod"]
        assert _joins(db, "decision_tags", "decision_id", learned_did) == ["ops", "prod"]
        calls = []
        async def spy(task, limit):
            calls.append((task, limit))
            return (None, None)
        result = await get_context(
            provider,
            task="v3bctx",
            max_results=2,
            overfetch_factor=1,
            tags=["prod", "ops"],
            owner_scope="direct:desk-a",
            context_sources=spy,
        )
        assert calls == []
        assert tuple(result) == ("facts", "decisions", "total")
        fact_ids = {row["id"] for row in result["facts"]}
        decision_ids = {row["id"] for row in result["decisions"]}
        allowed_facts = {learned_fid, "f-ctx-own-both", "f-ctx-common-both"}
        allowed_decisions = {learned_did, "d-ctx-own-both", "d-ctx-common-both"}
        assert fact_ids <= allowed_facts and learned_fid in fact_ids
        assert decision_ids <= allowed_decisions and learned_did in decision_ids
        assert len(result["facts"]) <= 2 and len(result["decisions"]) <= 2
        for row in result["facts"] + result["decisions"]:
            assert "tags" not in row
            assert "owner" in row and "creator_kind" in row
        all_result = await get_context(provider, task="v3bctx", max_results=10, tags=None)
        all_fact_ids = {row["id"] for row in all_result["facts"]}
        all_decision_ids = {row["id"] for row in all_result["decisions"]}
        assert {"f-ctx-untagged", "f-ctx-own-both", "f-ctx-common-both"} <= all_fact_ids
        assert {"d-ctx-untagged", "d-ctx-own-both", "d-ctx-common-both"} <= all_decision_ids
        assert all("tags" not in row for row in all_result["facts"] + all_result["decisions"])
        nope_calls = []
        async def spy_nope(task, limit):
            nope_calls.append((task, limit))
            return (None, None)
        nope_result = await get_context(
            provider,
            task="v3bctx",
            max_results=2,
            overfetch_factor=1,
            tags=["nope"],
            context_sources=spy_nope,
        )
        assert nope_result == {"facts": [], "decisions": [], "total": 0}
        assert nope_calls == []
        await _add_ambiguous_uart(provider)
        with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS"):
            await get_context(provider, task="v3bctx", max_results=2, tags=["Uart"])
        with pytest.raises(ValueError, match="E_TAG_INVALID"):
            await get_context(provider, task="v3bctx", max_results=2, tags=[""])
        policy = RetrievalPolicy(
            search_default_limit=50,
            context_default_limit=10,
            context_dedup_overfetch_factor=1,
            semantic_top_k=10,
            semantic_score_threshold=0.0,
        )
        retrieval = RetrievalService(provider, policy=policy, context_native=object())
        secondary_calls = []
        async def spy_sources(*args, **kwargs):
            secondary_calls.append((args, kwargs))
            return (None, None)
        retrieval.context_sources = spy_sources
        svc_result = await retrieval.get_context(
            ContextCommand(
                task="v3bctx",
                max_results=2,
                tags=["prod", "ops"],
                caller_identity=DirectCallerIdentity("direct:desk-a"),
            )
        )
        assert secondary_calls == []
        assert tuple(svc_result) == ("facts", "decisions", "total")
        assert {row["id"] for row in svc_result["facts"]} == fact_ids
        assert {row["id"] for row in svc_result["decisions"]} == decision_ids
        assert svc_result["total"] == result["total"]
        class LegacyProvider:
            def __init__(self):
                self.fact_calls = []
                self.decision_calls = []
            async def search_facts(self, **kwargs):
                self.fact_calls.append(kwargs)
                return [Fact(id="legacy-f1", subject="s", predicate="p", object="o", confidence=0.8)]
            async def search_decisions(self, **kwargs):
                self.decision_calls.append(kwargs)
                return [Decision(id="legacy-d1", context="c", choice="ch", reason="r", confidence=0.8)]
        legacy = LegacyProvider()
        legacy_result = await get_context(legacy, task="v3bctx", max_results=2, tags=["prod", "ops"])
        assert len(legacy.fact_calls) == 2
        for call in legacy.fact_calls:
            assert call["tags"] == ["prod", "ops"]
            assert "owner_scope" not in call
        assert legacy.decision_calls[0]["tags"] == ["prod", "ops"]
        assert set(legacy_result) == {"facts", "decisions", "total"}
        assert legacy_result["total"] == 2
        legacy_no_tags = LegacyProvider()
        await get_context(legacy_no_tags, task="v3bctx", max_results=2)
        for call in legacy_no_tags.fact_calls + legacy_no_tags.decision_calls:
            assert "tags" not in call
        mcp_stdio, _ = _install_fake_mcp(monkeypatch, provider, retrieval=RetrievalService(provider, policy=policy))
        mcp_payload = json.loads(await mcp_stdio.get_context_tool(task="v3bctx", max_results=5, tags='["prod","ops"]'))
        assert mcp_payload["facts"] and mcp_payload["decisions"]
        for row in mcp_payload["facts"] + mcp_payload["decisions"]:
            assert row["tags"] == ["ops", "prod"]
        mcp_all = json.loads(await mcp_stdio.get_context_tool(task="v3bctx", max_results=10))
        fact_by_id = {row["id"]: row for row in mcp_all["facts"]}
        decision_by_id = {row["id"]: row for row in mcp_all["decisions"]}
        assert "tags" not in fact_by_id["f-ctx-untagged"]
        assert set(fact_by_id["f-ctx-untagged"]) == _base_fact_keys()
        assert fact_by_id["f-ctx-own-both"]["tags"] == ["ops", "prod"]
        assert "tags" not in decision_by_id["d-ctx-untagged"]
        assert set(decision_by_id["d-ctx-untagged"]) == _base_decision_keys()
        assert decision_by_id["d-ctx-own-both"]["tags"] == ["ops", "prod"]
        before_ft = _rows(db, "fact_tags")
        before_dt = _rows(db, "decision_tags")
        before_facts = _rows(db, "facts")
        before_decisions = _rows(db, "decisions")
        await _tagop(provider, "rename", prod.id, "prod-renamed")
        assert _rows(db, "fact_tags") == before_ft
        assert _rows(db, "decision_tags") == before_dt
        assert _rows(db, "facts") == before_facts
        assert _rows(db, "decisions") == before_decisions
        mcp_after = json.loads(await mcp_stdio.get_context_tool(task="v3bctx", max_results=10))
        fact_after = {row["id"]: row for row in mcp_after["facts"]}
        decision_after = {row["id"]: row for row in mcp_after["decisions"]}
        assert fact_after["f-ctx-own-both"]["tags"] == ["ops", "prod-renamed"]
        assert decision_after["d-ctx-own-both"]["tags"] == ["ops", "prod-renamed"]
        assert "tags" not in fact_after["f-ctx-untagged"]
        assert "tags" not in decision_after["d-ctx-untagged"]
        api_after = await get_context(provider, task="v3bctx", max_results=10)
        assert all("tags" not in row for row in api_after["facts"] + api_after["decisions"])
    finally:
        await provider.close()
@pytest.mark.asyncio
async def test_v3b_contracts_public_surface_and_compat(tmp_path, monkeypatch):
    from memory_server.application.contracts import RetrievalPolicy
    from memory_server.application.gateway_retrieval import mask_context_package
    from memory_server.application.retrieval_service import RetrievalService
    from memory_server.gateway_contracts.dto import LegacyDecision, LegacyFact, RememberRequest
    from memory_server.transports import mcp_stdio
    from tests.test_runtime_baseline import (
        CONFLICTS_TOOL_SCHEMA,
        EXPECTED_MCP_TOOLS,
        TAG_TOOL_SCHEMA,
    )
    contract_files = sorted(p.name for p in (PROD / "contracts").glob("*.schema.json"))
    expected_files = [
        "audit.schema.json", "common.schema.json", "conflicts.schema.json", "get_belief.schema.json",
        "get_context.schema.json", "graph_search.schema.json", "invalidate.schema.json",
        "learn.schema.json", "ping.schema.json", "reflect.schema.json", "remember.schema.json",
        "resolve_conflict.schema.json", "route.schema.json", "search.schema.json",
        "semantic_search.schema.json", "set_belief.schema.json", "tag.schema.json",
    ]
    assert contract_files == expected_files
    contracts = {
        name: json.loads((PROD / f"contracts/{name}.schema.json").read_text())
        for name in ("remember", "learn", "search", "get_context", "common")
    }
    expected = {
        "remember": (
            "[]",
            "Optional JSON array of canonical tag names; must resolve strictly (no auto-create)",
        ),
        "learn": (
            "[]",
            "Optional JSON array of tag names; unresolvable names are dropped with a warning "
            "(no auto-create)",
        ),
        "search": (
            "",
            "Optional JSON array of tag names; all tags must match (AND), resolved strictly; "
            "no auto-create",
        ),
        "get_context": (
            "",
            "Optional JSON array of tag names for AND filtering facts and decisions; resolved strictly; no auto-create",
        ),
    }
    forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
    for name, (default, description) in expected.items():
        inp = contracts[name]["input"]
        assert inp["additionalProperties"] is False
        props = inp["properties"]
        assert props["tags"] == {"type": "string", "description": description, "default": default,}
        assert forbidden.isdisjoint(props)
        if name == "remember":
            assert inp["required"] == ["subject", "predicate", "object"]
        elif name == "learn":
            assert inp["required"] == ["text"]
            assert "all_owners" not in props
        elif name == "search":
            assert "required" not in inp
        else:
            assert inp["required"] == ["task"]
    for name in ("remember", "learn"):
        assert "all_owners" not in contracts[name]["input"]["properties"]
    common = contracts["common"]
    fact_props = common["definitions"]["fact_response"]["properties"]
    assert fact_props["tags"] == {
        "type": "array",
        "items": {"type": "string"},
        "description": "Canonical tag names; present only on tagged rows in direct MCP search/get_context responses",
    }
    assert "tags" not in common["definitions"]["fact_response"]["required"]
    decision_item = contracts["get_context"]["output"]["properties"]["decisions"]["items"]
    assert decision_item["type"] == "object"
    assert decision_item["description"] == (
        "Stored decision; direct MCP reads include canonical tags on tagged rows only"
    )
    assert decision_item["properties"]["tags"] == {"type": "array", "items": {"type": "string"},}
    fact_schema = {
        "$schema": common["$schema"],
        "definitions": common["definitions"],
        **common["definitions"]["fact_response"],
    }
    fact_validator = Draft202012Validator(fact_schema)
    base_fact = {
        "id": "11111111-1111-4111-8111-111111111111",
        "subject": "s",
        "predicate": "p",
        "object": "o",
        "confidence": 0.8,
        "source": "test",
        "created_at": "2026-01-01T00:00:00Z",
    }
    fact_validator.validate(base_fact)
    fact_validator.validate({**base_fact, "tags": ["prod", "ops"]})
    with pytest.raises(Exception):
        fact_validator.validate({**base_fact, "tags": [1]})
    decision_schema = {"$schema": common["$schema"], "definitions": common["definitions"], **decision_item,}
    decision_validator = Draft202012Validator(decision_schema)
    decision_validator.validate({})
    decision_validator.validate({"tags": ["prod"]})
    with pytest.raises(Exception):
        decision_validator.validate({"tags": [1]})
    tag_schema = json.loads((PROD / "contracts/tag.schema.json").read_text())
    assert sorted(tag_schema["input"]["properties"]) == ["action", "alias", "name", "tag_id"]
    assert tag_schema["input"]["required"] == ["action"]
    assert tag_schema["input"]["additionalProperties"] is False
    assert tag_schema["output"]["properties"]["status"]["enum"] == [
        "match",
        "ambiguous",
        "none",
        "created",
        "existing",
        "renamed",
        "aliased",
    ]
    assert "owner" not in tag_schema["input"]["properties"]
    assert "all_owners" not in tag_schema["input"]["properties"]
    tools = await mcp_stdio.mcp.list_tools()
    assert tuple(tool.name for tool in tools) == tuple(EXPECTED_MCP_TOOLS)
    assert len(tools) == 18 and [t.name for t in tools][-4:] == ["resolve_conflict", "reflect", "tag", "conflicts",]
    live = {tool.name: tool for tool in tools}
    for name, default in (("remember", "[]"), ("learn", "[]"), ("search", ""), ("get_context", ""),):
        assert live[name].inputSchema["properties"]["tags"] == {"default": default, "title": "Tags", "type": "string",}
        assert forbidden.isdisjoint(live[name].inputSchema["properties"])
    assert live["tag"].inputSchema == TAG_TOOL_SCHEMA["input_schema"]
    assert live["conflicts"].inputSchema == CONFLICTS_TOOL_SCHEMA["input_schema"]
    assert "client_id" not in live["learn"].inputSchema["properties"]
    assert "owner" not in live["learn"].inputSchema["properties"]
    assert "all_owners" not in live["learn"].inputSchema["properties"]
    assert "all_owners" not in live["remember"].inputSchema["properties"]
    fact = Fact(id="compat-f", subject="v3b", predicate="rel", object="ctx-tag")
    decision = Decision(id="compat-d", context="v3b", choice="ch", reason="r")
    assert "tags" not in fact.model_dump(mode="json")
    assert "tags" not in decision.model_dump(mode="json")
    assert tuple(LegacyFact.model_fields) == (
        "id", "subject", "predicate", "object", "dedup_key", "confidence", "source",
        "creator", "created_at", "updated_at", "verification_status", "lifecycle_state",
        "version",
    )
    assert tuple(LegacyDecision.model_fields) == (
        "id", "context", "choice", "rejected_alternatives", "reason", "source", "creator",
        "created_at", "updated_at", "confidence", "verification_status", "lifecycle_state",
        "version",
    )
    assert "tags" in RememberRequest.model_fields
    assert RememberRequest.model_fields["tags"].default_factory is list
    req = RememberRequest(type="fact", subject="s", predicate="p", object="o", evidence=None, expected_version=None)
    assert req.tags == []
    provider = _provider(tmp_path / "n6.db")
    await provider.initialize()
    try:
        prod, _ = await _tagop(provider, "create", "prod")
        await _seed_fact(
            provider, "compat-tagged", owner="direct:desk-a", kind="known_identity",
            subject="v3bcompat tagged", object_="tagged",
        )
        await _tagop(provider, "set_fact_membership", "compat-tagged", [prod.id])
        await _seed_fact(
            provider, "compat-untagged", owner="direct:desk-a", kind="known_identity",
            subject="v3bcompat untagged", object_="untagged", day=11,
        )
        await _seed_decision(
            provider, "compat-d-tagged", owner="direct:desk-a", kind="known_identity",
            context="v3bcompat tagged", choice="tagged choice", reason="tagged reason",
        )
        await _tagop(provider, "set_decision_membership", "compat-d-tagged", [prod.id])
        await _seed_decision(
            provider, "compat-d-untagged", owner="direct:desk-a", kind="known_identity",
            context="v3bcompat untagged", choice="untagged choice", reason="untagged reason",
            day=11,
        )
        api_search = await search(provider, query="v3bcompat", tags=["prod"], limit=50)
        assert [row["id"] for row in api_search["results"]] == ["compat-tagged"]
        assert all("tags" not in row for row in api_search["results"])
        api_ctx = await get_context(provider, task="v3bcompat", max_results=5, tags=["prod"])
        assert {row["id"] for row in api_ctx["facts"]} == {"compat-tagged"}
        assert {row["id"] for row in api_ctx["decisions"]} == {"compat-d-tagged"}
        assert all("tags" not in row for row in api_ctx["facts"] + api_ctx["decisions"])
        masked = mask_context_package(api_ctx)
        assert set(masked) == {"facts", "decisions", "total"}
        assert masked["total"] == api_ctx["total"]
        policy = RetrievalPolicy(
            search_default_limit=50,
            context_default_limit=10,
            context_dedup_overfetch_factor=4,
            semantic_top_k=10,
            semantic_score_threshold=0.0,
        )
        mcp_stdio, _ = _install_fake_mcp(monkeypatch, provider, retrieval=RetrievalService(provider, policy=policy))
        searched = json.loads(await mcp_stdio.search_tool(query="v3bcompat", limit=50))
        search_rows = {row["id"]: row for row in searched["results"]}
        assert "tags" not in search_rows["compat-untagged"]
        assert search_rows["compat-untagged"].keys() == _base_fact_keys()
        assert search_rows["compat-tagged"]["tags"] == ["prod"]
        ctx_payload = json.loads(await mcp_stdio.get_context_tool(task="v3bcompat", max_results=5))
        ctx_facts = {row["id"]: row for row in ctx_payload["facts"]}
        ctx_decisions = {row["id"]: row for row in ctx_payload["decisions"]}
        assert "tags" not in ctx_facts["compat-untagged"]
        assert ctx_facts["compat-tagged"]["tags"] == ["prod"]
        assert "tags" not in ctx_decisions["compat-d-untagged"]
        assert ctx_decisions["compat-d-tagged"]["tags"] == ["prod"]
    finally:
        await provider.close()
