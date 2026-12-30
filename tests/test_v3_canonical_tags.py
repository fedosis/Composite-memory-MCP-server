"""V3A: canonical tag registry, resolve-only tags, pre-limit AND search, reflect."""
from __future__ import annotations

import importlib.util
import json
import logging
import os
import sqlite3
import statistics
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from jsonschema import Draft202012Validator
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from storage.models import Base, TagORM
from storage.repositories.tag_repo import TagRepository, normalize_tag_name

from memory_server.extractors.belief_extractor import BeliefExtractor, ExtractedBelief
from memory_server.models import Belief
from memory_server.providers.sqlite_provider import DiagnosticsReadWork, SQLiteProvider
from memory_server.services.ingestion_service import MemoryIngestionService, _extract_and_store_beliefs_in_session
from tests.test_pr3_migration_graph import _ini, _run

PROD = Path(__file__).resolve().parents[1]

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

def _tag_rows(db):
    with sqlite3.connect(db) as c:
        return {
            "tags": c.execute("SELECT * FROM tags ORDER BY id").fetchall(),
            "tag_aliases": c.execute("SELECT * FROM tag_aliases ORDER BY tag_id, alias").fetchall(),
            "belief_tags": c.execute("SELECT * FROM belief_tags ORDER BY belief_id, tag_id").fetchall(),
        }

def _rows(db, table):
    with sqlite3.connect(db) as c:
        cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
        order = ", ".join(f'"{col}"' for col in cols)
        return c.execute(f'SELECT * FROM "{table}" ORDER BY {order}').fetchall()

def _table_snapshot(db, tables):
    with sqlite3.connect(db) as c:
        out = {"__schema__": c.execute("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name").fetchall()}  # noqa: E501
        for table in tables:
            cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
            order = ", ".join(f'"{col}"' for col in cols)
            out[table] = c.execute(f'SELECT * FROM "{table}" ORDER BY {order}').fetchall() if cols else []
        return out

def _seed_belief_raw(db, belief_id, raw_tags, *, owner=None, kind="legacy_label", proposition=None,
                     lifecycle_state="active", confidence=0.8, created_at="2026-01-01 00:00:00.000000"):
    with sqlite3.connect(db) as c:
        c.execute(
            "INSERT INTO beliefs (id, proposition, confidence, source, creator, source_ids, tags, created_at, "
            "updated_at, last_reinforced_at, version, verification_status, lifecycle_state, owner, creator_kind) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (belief_id, proposition or f"belief {belief_id}", confidence, "test", "test", "[]", raw_tags,
             created_at, created_at, created_at, 1, "verified", lifecycle_state, owner, kind),
        )

def _seed_belief_row(db, belief_id, tags, **kw):
    _seed_belief_raw(db, belief_id, json.dumps(tags), **kw)

def _tags_of(db, belief_id):
    with sqlite3.connect(db) as c:
        return json.loads(c.execute("SELECT tags FROM beliefs WHERE id=?", (belief_id,)).fetchone()[0])

def _load_migration():
    spec = importlib.util.spec_from_file_location("v3_migration_0011", PROD / "alembic/versions/0011_canonical_tags.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def _tag_shape(db):
    out = {}
    with sqlite3.connect(db) as c:
        for table in ("tags", "tag_aliases", "belief_tags"):
            sql = c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()[0]
            indexes, columns, fks = [], [tuple(r) for r in c.execute(f"PRAGMA table_xinfo('{table}')").fetchall()], []
            fks = sorted(tuple(r) for r in c.execute(f"PRAGMA foreign_key_list('{table}')").fetchall())
            for row in c.execute(f"PRAGMA index_list('{table}')").fetchall():
                idx_sql = c.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (row[1],)).fetchone()
                indexes.append((row[1], int(row[2]), str(row[3]), " ".join((idx_sql[0] or "").split()) if idx_sql else ""))  # noqa: E501
            out[table] = (" ".join(sql.split()), sorted(indexes), columns, fks)
    return out

async def _tagop(provider, method, *args):
    async with await provider._get_session() as session:
        result = await getattr(TagRepository(session), method)(*args)
        await session.commit()
        return result

@pytest.mark.asyncio
async def test_v3_migration_0011_registry_backfill_idempotency_and_downgrade(tmp_path):
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0010").returncode == 0
    b1_tags = ["uart", "UART", "cx-7", "cx7", "canbus", "canbox", " docker ", "docker"]
    b3_tags = ["Prod", "prod", " uart "]
    _seed_belief_row(db, "b1", b1_tags)
    _seed_belief_row(db, "b2", [])
    _seed_belief_row(db, "b3", b3_tags)
    beliefs_before = _rows(db, "beliefs")
    with sqlite3.connect(db) as c:
        beliefs_sql = c.execute("SELECT sql FROM sqlite_master WHERE name='beliefs'").fetchone()[0]
    assert _run(ini, "upgrade", "0011").returncode == 0
    assert _version(db) == ["0011"]
    with sqlite3.connect(db) as c:
        tags = c.execute("SELECT id, canonical_name, normalized_name FROM tags ORDER BY canonical_name").fetchall()
        assert len(tags) == 11 and {r[1] for r in tags} == set(b1_tags) | set(b3_tags)
        for tag_id, canonical, normalized in tags:
            assert tag_id == str(uuid.uuid5(uuid.NAMESPACE_URL, "cmms-tag:" + canonical))
            assert normalized == normalize_tag_name(canonical)
        assert c.execute("SELECT COUNT(*) FROM tag_aliases").fetchone()[0] == 0
        memberships = {}
        for belief_id, canonical in c.execute("SELECT bt.belief_id, t.canonical_name FROM belief_tags bt JOIN tags t ON t.id = bt.tag_id"):  # noqa: E501
            memberships.setdefault(belief_id, []).append(canonical)
        assert {k: sorted(v) for k, v in memberships.items()} == {
            "b1": sorted(dict.fromkeys(b1_tags)), "b3": sorted(dict.fromkeys(b3_tags))
        }
        assert _rows(db, "beliefs") == beliefs_before
        assert c.execute("SELECT sql FROM sqlite_master WHERE name='beliefs'").fetchone()[0] == beliefs_sql
    first_tag_rows = _tag_rows(db)
    provider = _provider(db)
    await provider.initialize()
    try:
        assert {b.id for b in await provider.search_beliefs(tags=["Prod"])} == {"b3"}
        assert {b.id for b in await provider.search_beliefs(tags=[" uart "])} == {"b3"}
    finally:
        await provider.close()
    assert _run(ini, "upgrade", "0011").returncode == 0
    assert _tag_rows(db) == first_tag_rows and _version(db) == ["0011"]
    fresh_db, fresh_ini = _sub(tmp_path, "fresh")
    seeded_db, seeded_ini = _sub(tmp_path, "seeded")
    for path in (fresh_db, seeded_db):
        engine = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(engine)
        engine.dispose()
    assert _run(fresh_ini, "upgrade", "0011").returncode == 0
    assert _version(fresh_db) == ["0011"] and all(not rows for rows in _tag_rows(fresh_db).values())
    _seed_belief_raw(seeded_db, "s1", '["seed"]', kind="unclassified")
    seed_mirror = _tags_of(seeded_db, "s1")
    assert _run(seeded_ini, "upgrade", "0011").returncode == 0
    tid = str(uuid.uuid5(uuid.NAMESPACE_URL, "cmms-tag:seed"))
    with sqlite3.connect(seeded_db) as c:
        assert c.execute("SELECT id, canonical_name, normalized_name FROM tags").fetchall() == [(tid, "seed", "seed")]
        assert c.execute("SELECT belief_id, tag_id FROM belief_tags").fetchall() == [("s1", tid)]
    assert _tags_of(seeded_db, "s1") == seed_mirror
    for index, raw in enumerate(("not-json", '{"a":1}', '["ok",5]', "null")):
        bad_db, bad_ini = _sub(tmp_path, f"malformed-{index}")
        assert _run(bad_ini, "upgrade", "0010").returncode == 0
        _seed_belief_raw(bad_db, "m1", raw)
        result = _run(bad_ini, "upgrade", "0011")
        assert result.returncode != 0 and "0011 malformed beliefs.tags" in result.stderr
        assert _version(bad_db) == ["0010"]
        with sqlite3.connect(bad_db) as c:
            names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not ({"tags", "tag_aliases", "belief_tags"} & names)
    migration = _load_migration()
    partial_db, partial_ini = _sub(tmp_path, "partial")
    assert _run(partial_ini, "upgrade", "0010").returncode == 0
    with sqlite3.connect(partial_db) as c:
        c.execute(migration._TABLE_DDL["tags"])
    partial_before = _table_snapshot(partial_db, ("tags", "tag_aliases", "belief_tags"))
    result = _run(partial_ini, "upgrade", "0011")
    assert result.returncode != 0 and "0011 incompatible tag schema" in result.stderr
    assert _version(partial_db) == ["0010"]
    assert _table_snapshot(partial_db, ("tags", "tag_aliases", "belief_tags")) == partial_before
    wrong_db, wrong_ini = _sub(tmp_path, "wrongshape")
    assert _run(wrong_ini, "upgrade", "0010").returncode == 0
    with sqlite3.connect(wrong_db) as c:
        for name in migration._TAG_TABLES:
            c.execute(migration._TABLE_DDL[name])
        c.execute("CREATE INDEX ix_tags_normalized_name ON tags (canonical_name)")
        for name in ("uq_tag_aliases_alias", "ix_tag_aliases_normalized_alias", "ix_belief_tags_tag_id_belief_id"):
            c.execute(migration._INDEX_DDL[name])
    wrong_before = _table_snapshot(wrong_db, migration._TAG_TABLES)
    result = _run(wrong_ini, "upgrade", "0011")
    assert result.returncode != 0 and "0011 incompatible tag schema" in result.stderr
    assert _version(wrong_db) == ["0010"]
    assert _table_snapshot(wrong_db, migration._TAG_TABLES) == wrong_before
    fault_db, fault_ini = _sub(tmp_path, "fault")
    assert _run(fault_ini, "upgrade", "0010").returncode == 0
    fault_before = _table_snapshot(fault_db, ("beliefs", "tags", "tag_aliases", "belief_tags"))
    fired = []
    def fail_belief_tags(conn, cursor, statement, params, context, many):
        if "CREATE TABLE belief_tags" in statement and not fired:
            fired.append(statement)
            raise RuntimeError("injected 0011 DDL fault")
    event.listen(Engine, "after_cursor_execute", fail_belief_tags)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(fault_ini)), "0011")
    finally:
        event.remove(Engine, "after_cursor_execute", fail_belief_tags)
    assert fired and _version(fault_db) == ["0010"]
    assert _table_snapshot(fault_db, ("beliefs", "tags", "tag_aliases", "belief_tags")) == fault_before
    down_db, down_ini = _sub(tmp_path, "down")
    assert _run(down_ini, "upgrade", "0010").returncode == 0
    _seed_belief_row(down_db, "d1", ["a", "b"])
    assert _run(down_ini, "upgrade", "0011").returncode == 0
    original_tags, original_memberships = _tag_rows(down_db)["tags"], _tag_rows(down_db)["belief_tags"]
    beliefs_snapshot = _rows(down_db, "beliefs")
    assert _run(down_ini, "downgrade", "0010").returncode == 0
    assert _version(down_db) == ["0010"]
    with sqlite3.connect(down_db) as c:
        names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not ({"tags", "tag_aliases", "belief_tags"} & names)
        assert c.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    assert _rows(down_db, "beliefs") == beliefs_snapshot
    assert _run(down_ini, "upgrade", "0011").returncode == 0
    assert _version(down_db) == ["0011"]
    assert [row[:3] for row in _tag_rows(down_db)["tags"]] == [row[:3] for row in original_tags]
    assert _tag_rows(down_db)["belief_tags"] == original_memberships
    down_fault_db, down_fault_ini = _sub(tmp_path, "downfault")
    assert _run(down_fault_ini, "upgrade", "0010").returncode == 0
    _seed_belief_row(down_fault_db, "d1", ["a"])
    assert _run(down_fault_ini, "upgrade", "0011").returncode == 0
    down_before = _table_snapshot(down_fault_db, ("tags", "tag_aliases", "belief_tags"))
    fired = []
    def fail_drop_alias(conn, cursor, statement, params, context, many):
        if "DROP TABLE tag_aliases" in statement and not fired:
            fired.append(statement)
            raise RuntimeError("injected 0011 downgrade fault")
    event.listen(Engine, "after_cursor_execute", fail_drop_alias)
    try:
        with pytest.raises(Exception):
            command.downgrade(Config(str(down_fault_ini)), "0010")
    finally:
        event.remove(Engine, "after_cursor_execute", fail_drop_alias)
    assert fired and _version(down_fault_db) == ["0011"]
    assert _table_snapshot(down_fault_db, ("tags", "tag_aliases", "belief_tags")) == down_before
    assert _tag_shape(db) == _tag_shape(fresh_db)

@pytest.mark.asyncio
async def test_v3_tag_registry_resolve_alias_rename_and_ambiguity(tmp_path):
    pa = _provider(tmp_path / "a.db")
    await pa.initialize()
    try:
        async with await pa._get_session() as session:
            repo = TagRepository(session)
            cx7, created = await repo.create("cx-7")
            assert created
            await session.commit()
            for probe in ("cx-7", "CX-7", " cx-7 "):
                res = await repo.resolve(probe)
                assert res.status == "match" and res.tag.id == cx7.id
            ab, _ = await repo.create("a.b")
            ab2, _ = await repo.create("ab")
            assert ab.id != ab2.id and (await repo.resolve("a.b")).tag.id == ab.id
            spaced, _ = await repo.create("  spaced  ")
            assert spaced.canonical_name == "  spaced  " and (await repo.resolve("spaced")).tag.id == spaced.id
            for bad in ("", "   ", "x" * 129, 123):
                with pytest.raises(ValueError, match="E_TAG_INVALID"):
                    await repo.create(bad)
            with pytest.raises(ValueError, match="E_TAG_INVALID"):
                await repo.resolve("")
            docker, _ = await repo.create("docker")
            again, created2 = await repo.create("DOCKER")
            assert created2 is False and again.id == docker.id
            cx_no_dash, _ = await repo.create("cx7")
            canbus, _ = await repo.create("canbus")
            canbox, _ = await repo.create("canbox")
            assert cx_no_dash.id != cx7.id and canbus.id != canbox.id
            with pytest.raises(ValueError, match="E_TAG_ALIAS_CONFLICT"):
                await repo.add_alias(canbus.id, "canbox")
            foo, _ = await repo.create("foo")
            baz, _ = await repo.create("baz")
            await repo.add_alias(foo.id, "qux")
            assert (await repo.resolve("qux")).tag.id == foo.id
            assert (await repo.add_alias(foo.id, "qux")).aliases == ("qux",)
            for target, alias in ((foo.id, "baz"), (baz.id, "QUX")):
                with pytest.raises(ValueError, match="E_TAG_ALIAS_CONFLICT"):
                    await repo.add_alias(target, alias)
            with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
                await repo.add_alias("missing-id", "alias-x")
            for alias in ("", "x" * 129):
                with pytest.raises(ValueError, match="E_TAG_INVALID"):
                    await repo.add_alias(foo.id, alias)
            await session.commit()
    finally:
        await pa.close()
    pb = _provider(tmp_path / "b.db")
    await pb.initialize()
    try:
        cx7, _ = await _tagop(pb, "create", "cx-7")
        await _tagop(pb, "add_alias", cx7.id, "cx7")
        for probe in ("cx7", "CX7"):
            res = await _tagop(pb, "resolve", probe)
            assert res.status == "match" and res.tag.id == cx7.id
        alpha, _ = await _tagop(pb, "create", "alpha")
        belief = await pb.create_belief(Belief(proposition="rename anchor", confidence=0.5))
        await _tagop(pb, "set_membership", belief.id, [cx7.id, alpha.id])
        before_links, before_beliefs = _tag_rows(_db_path(pb))["belief_tags"], _rows(_db_path(pb), "beliefs")
        renamed = await _tagop(pb, "rename", cx7.id, "cx-7-new")
        assert renamed.id == cx7.id and renamed.canonical_name == "cx-7-new"
        assert _tag_rows(_db_path(pb))["belief_tags"] == before_links
        assert _rows(_db_path(pb), "beliefs") == before_beliefs
        assert (await _tagop(pb, "resolve", "cx-7")).status == "none"
        assert (await _tagop(pb, "resolve", "CX-7-NEW")).tag.id == cx7.id
        with pytest.raises(ValueError, match="E_TAG_ALIAS_CONFLICT"):
            await _tagop(pb, "rename", cx7.id, "alpha")
        with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
            await _tagop(pb, "rename", "missing-id", "x")
        with pytest.raises(ValueError, match="E_TAG_INVALID"):
            await _tagop(pb, "rename", cx7.id, "")
        async with await pb._get_session() as session:
            repo = TagRepository(session)
            for name in ("uart", "UART"):
                session.add(TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name="uart",
                                   created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
            await session.commit()
            res = await repo.resolve("Uart")
            assert res.status == "ambiguous" and res.tag is None
            assert sorted(c.canonical_name for c in res.candidates) == ["UART", "uart"]
            assert all(c.aliases == () for c in res.candidates)
            tag_count = (await session.execute(__import__("sqlalchemy").text("SELECT COUNT(*) FROM tags"))).scalar_one()
            with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS"):
                await repo.create("Uart")
            assert (await session.execute(__import__("sqlalchemy").text("SELECT COUNT(*) FROM tags"))).scalar_one() == tag_count  # noqa: E501
            assert (await repo.resolve("uart")).tag.canonical_name == "uart"
            assert (await repo.resolve(cx7.id)).tag.id == cx7.id
            with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS"):
                await repo.rename(cx7.id, "Uart")
            assert await repo.load_tag_names([belief.id]) == {belief.id: ["alpha", "cx-7-new"]}
    finally:
        await pb.close()

@pytest.mark.asyncio
async def test_v3_set_belief_and_learn_resolve_canonical_ids_only(tmp_path, monkeypatch, caplog, seam02_composition):
    from memory_server.transports import mcp_stdio as server_module
    async def fake_extract(items):
        async def extract(self, text):
            return items
        monkeypatch.setattr(BeliefExtractor, "extract", extract)
    def joins(db, belief_id):
        with sqlite3.connect(db) as c:
            return [r[0] for r in c.execute(
                "SELECT t.canonical_name FROM belief_tags bt JOIN tags t ON t.id=bt.tag_id WHERE bt.belief_id=? ORDER BY t.canonical_name",  # noqa: E501
                (belief_id,),
            )]
    def outbox_tags(db, belief_id):
        with sqlite3.connect(db) as c:
            row = c.execute(
                "SELECT payload_json FROM outbox_entries WHERE record_id=? AND operation='index_belief' ORDER BY rowid DESC LIMIT 1",  # noqa: E501
                (belief_id,),
            ).fetchone()
            return json.loads(row[0])["tags"]
    async with seam02_composition() as composition:
        provider = composition.runtime.dependencies.sqlite
        db = _db_path(provider)
        for name in ("cx-7", "docker", "infra", "canbus", "canbox"):
            await _tagop(provider, "create", name)
        cx7 = (await _tagop(provider, "resolve", "cx-7")).tag
        await _tagop(provider, "add_alias", cx7.id, "cx7")
        for proposition, raw in (("V3 canonical create", "cx-7"), ("V3 alias create", "cx7")):
            payload = json.loads(await server_module.set_belief_tool(
                proposition=proposition, confidence=0.7, tags=json.dumps([raw]), source="test"))
            bid = payload["belief"]["id"]
            assert payload["belief"]["tags"] == ["cx-7"]
            with sqlite3.connect(db) as c:
                assert json.loads(c.execute("SELECT tags FROM beliefs WHERE id=?", (bid,)).fetchone()[0]) == ["cx-7"]
                assert c.execute("SELECT COUNT(*) FROM tags").fetchone()[0] == 5
            assert joins(db, bid) == ["cx-7"] and outbox_tags(db, bid) == ["cx-7"]
        payload = json.loads(await server_module.set_belief_tool(
            proposition="V3 reinforce canonical", confidence=0.4, tags='["docker"]', source="test"))
        rb = payload["belief"]["id"]
        payload = json.loads(await server_module.set_belief_tool(
            proposition="V3 reinforce canonical", confidence=0.8, tags='["infra", "docker"]', source="test"))
        assert payload["reinforced"] is True
        assert payload["receipt"]["history"][-1]["parsed_tags"] == ["infra", "docker"]
        assert joins(db, rb) == ["docker", "infra"] and set(outbox_tags(db, rb)) == {"docker", "infra"}
        assert set(_tags_of(db, rb)) == {"docker", "infra"}
        legacy = await provider.create_belief(
            Belief(proposition="V3 legacy reinforce", confidence=0.5, tags=["legacy-raw"], source="test"))
        payload = json.loads(await server_module.set_belief_tool(
            proposition="V3 legacy reinforce", confidence=0.7, tags='["docker"]', source="test"))
        assert payload["reinforced"] is True
        assert set(_tags_of(db, legacy.id)) == {"legacy-raw", "docker"}
        assert joins(db, legacy.id) == ["docker"]
        got = json.loads(await server_module.get_belief_tool(proposition="V3 legacy reinforce"))
        assert got["beliefs"][0]["tags"] == ["docker"]
        raw_only = await provider.create_belief(
            Belief(proposition="V3 raw only", confidence=0.6, tags=["raw-only"], source="test"))
        with sqlite3.connect(db) as c:
            assert c.execute("SELECT COUNT(*) FROM belief_tags WHERE belief_id=?", (raw_only.id,)).fetchone()[0] == 0
        assert raw_only.id in {b.id for b in await provider.search_beliefs(tags=["raw-only"])}
        service = MemoryIngestionService(provider._session_factory, max_active_beliefs=100)
        await fake_extract([ExtractedBelief(proposition="V3 learn canon", confidence=0.8, tags=["cx7", "unknown-tag"])])
        with caplog.at_level(logging.WARNING):
            await service.learn(text="v3 learn text", source="test", extract_beliefs=True, min_belief_confidence=0.6)
        assert "Dropped unresolved extracted belief tag" in caplog.text
        with sqlite3.connect(db) as c:
            row = c.execute("SELECT id, tags FROM beliefs WHERE proposition='V3 learn canon'").fetchone()
            assert row is not None and json.loads(row[1]) == ["cx-7"]
            assert c.execute("SELECT COUNT(*) FROM tags WHERE canonical_name='unknown-tag'").fetchone()[0] == 0
        assert joins(db, row[0]) == ["cx-7"] and outbox_tags(db, row[0]) == ["cx-7"]
        async with await provider._get_session() as session:
            for name in ("uart", "UART"):
                session.add(TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name="uart",
                                   created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
            await session.commit()
        await fake_extract([ExtractedBelief(proposition="V3 learn ambig", confidence=0.8, tags=["Uart"])])
        with caplog.at_level(logging.WARNING):
            await service.learn(text="v3 learn ambiguous", source="test", extract_beliefs=True, min_belief_confidence=0.6)  # noqa: E501
        assert "status=ambiguous" in caplog.text
        with sqlite3.connect(db) as c:
            row = c.execute("SELECT id, tags FROM beliefs WHERE proposition='V3 learn ambig'").fetchone()
            assert row is not None and json.loads(row[1]) == []
        assert joins(db, row[0]) == []
        await fake_extract([ExtractedBelief(proposition="V3 in-session learn", confidence=0.8, tags=["cx7", "unknown-tag"])])  # noqa: E501
        async with provider._session_factory() as session:
            async with session.begin():
                results = await _extract_and_store_beliefs_in_session(
                    session, text="v3 in session", source="test", min_belief_confidence=0.6, created_facts=[])
        assert len(results) == 1 and results[0][0].tags == ["cx-7"]
        ins_id = results[0][0].id
        assert joins(db, ins_id) == ["cx-7"] and outbox_tags(db, ins_id) == ["cx-7"]
        lr = json.loads(await server_module.set_belief_tool(
            proposition="V3 learn reinforce", confidence=0.5, tags='["docker"]', source="test"))
        lrb = lr["belief"]["id"]
        await fake_extract([ExtractedBelief(proposition="V3 learn reinforce", confidence=0.9, tags=["infra"])])
        result = await service.learn(text="v3 reinforce text", source="test", extract_beliefs=True, min_belief_confidence=0.6)  # noqa: E501
        assert any(entry.get("reinforced") for entry in result["beliefs"])
        assert joins(db, lrb) == ["docker"] and _tags_of(db, lrb) == ["docker"]
    async with seam02_composition() as composition:
        provider = composition.runtime.dependencies.sqlite
        db = _db_path(provider)
        for name in ("cx-7", "docker", "infra"):
            await _tagop(provider, "create", name)
        tables = ("beliefs", "evidence", "receipts", "outbox_entries", "tags", "tag_aliases", "belief_tags")
        before = _table_snapshot(db, tables)
        with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
            await server_module.set_belief_tool(proposition="V3 unknown tag", tags='["nope"]', source="test")
        assert _table_snapshot(db, tables) == before
        async with await provider._get_session() as session:
            for name in ("uart", "UART"):
                session.add(TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name="uart",
                                   created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
            await session.commit()
        before = _table_snapshot(db, tables)
        with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS") as exc:
            await server_module.set_belief_tool(proposition="V3 ambiguous", tags='["Uart"]', source="test")
        assert "uart" in str(exc.value) and "UART" in str(exc.value)
        assert _table_snapshot(db, tables) == before
        for bad in ('{"x":1}', '["ok",5]', '"str"'):
            with pytest.raises(ValueError, match="E_TAG_INVALID"):
                await server_module.set_belief_tool(proposition="V3 invalid", tags=bad, source="test")
            assert _table_snapshot(db, tables) == before

@pytest.mark.asyncio
async def test_v3_multi_tag_and_pre_limit_fts_and_like_with_owner_scope(tmp_path):
    provider = _provider(tmp_path / "n4.db")
    await provider.initialize()
    db, owner = _db_path(provider), "direct:desk-a"
    async def ids(**kwargs):
        return {b.id for b in await provider.search_beliefs(**kwargs)}
    try:
        prod, _ = await _tagop(provider, "create", "prod")
        ops, _ = await _tagop(provider, "create", "ops")
        await _tagop(provider, "add_alias", prod.id, "production")
        def seed(bid, mirror, proposition, *, state="active", owner_value=owner, kind="known_identity", joins=()):
            _seed_belief_row(db, bid, mirror, owner=owner_value, kind=kind, proposition=proposition, lifecycle_state=state)  # noqa: E501
            if joins:
                with sqlite3.connect(db) as c:
                    c.executemany("INSERT INTO belief_tags (belief_id, tag_id) VALUES (?,?)", [(bid, j) for j in joins])
        seed("b1", ["prod"], "v3needle b1", joins=[prod.id])
        seed("b2", ["prod", "ops"], "v3needle b2", joins=[prod.id, ops.id])
        seed("b3", ["ops"], "v3needle b3", joins=[ops.id])
        seed("b4", ["prod"], "v3needle b4", state="archived", joins=[prod.id])
        seed("b5", ["prod"], "v3needle b5", joins=[ops.id])
        seed("b6", [], "v3needle b6")
        seed("b7", ["prod"], "v3needle b7")
        seed("b8", ["legacy-raw"], "v3needle b8")
        for i in range(5):
            seed(f"x{i}", ["prod", "ops"], "v3needle " * 5 + f"own {i}", owner_value="direct:desk-b",
                 joins=[prod.id] if i % 2 == 0 else [prod.id, ops.id])
        seed("b9", ["prod"], "v3needle common", owner_value=None, kind="legacy_label")
        assert await ids(tags=["prod"], owner_scope=owner) == {"b1", "b2", "b7", "b9"}
        assert await ids(tags=["prod", "ops"], owner_scope=owner) == {"b2"}
        assert await ids(tags=["production"], owner_scope=owner) == {"b1", "b2", "b7", "b9"}
        assert await ids(tags=["legacy-raw"], owner_scope=owner) == {"b8"}
        no_tag = {"b1", "b2", "b3", "b5", "b6", "b7", "b8", "b9"}
        assert await ids(owner_scope=owner) == no_tag and await ids(tags=[], owner_scope=owner) == no_tag
        unscoped = await ids(tags=["prod"])
        assert {"x0", "x1", "x2", "x3", "x4"} <= unscoped and "b5" not in unscoped
        statements = []
        def capture(conn, cursor, statement, params, context, many):
            statements.append((statement, params))
        engine = provider.engine.sync_engine
        event.listen(engine, "before_cursor_execute", capture)
        try:
            assert await ids(proposition="v3needle", tags=["prod", "ops"], owner_scope=owner, limit=1) == {"b2"}
            fts_sql = [s for s, _ in statements if "beliefs_fts" in s and "MATCH" in s][-1]
            for needle in ("beliefs.owner = ?", "beliefs.owner IS NULL", "beliefs.creator_kind", "belief_tags",
                           "json_valid(beliefs.tags)", "ORDER BY rank", "LIMIT ?"):
                assert needle in fts_sql
            assert fts_sql.find("belief_tags AS bt0") < fts_sql.find("ORDER BY rank") < fts_sql.find("LIMIT ?")
            assert fts_sql.find("belief_tags AS bt1") < fts_sql.find("ORDER BY rank")
            statements.clear()
            assert await ids(tags=["legacy-raw"], owner_scope=owner) == {"b8"}
            like_sql, like_params = [(s, p) for s, p in statements if "FROM beliefs" in s and "json_each(beliefs.tags)" in s][-1]  # noqa: E501
            assert like_sql.find("json_each(beliefs.tags)") < like_sql.find("ORDER BY beliefs.created_at DESC")
            assert "legacy-raw" in tuple(like_params)
            statements.clear()
            await ids(tags=None, owner_scope=owner)
            await ids(proposition="v3needle", tags=[], owner_scope=owner)
            for statement, _ in statements:
                if "FROM beliefs" in statement:
                    assert "belief_tags" not in statement and "json_each" not in statement
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        async with await provider._get_session() as session:
            for name in ("uart", "UART"):
                session.add(TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name="uart",
                                   created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
            await session.commit()
            with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS") as exc:
                await provider.search_beliefs(tags=["Uart"], owner_scope=owner)
            assert "uart" in str(exc.value) and "UART" in str(exc.value)
        queries = [
            dict(proposition="v3needle", tags=["prod"], owner_scope=owner),
            dict(proposition="v3needle", tags=["prod", "ops"], owner_scope=owner, limit=1),
            dict(proposition="v3needle", tags=["production"], owner_scope=owner),
            dict(tags=["prod"], owner_scope=owner),
            dict(tags=["legacy-raw"], owner_scope=owner),
            dict(tags=None, owner_scope=owner),
        ]
        fts_sets = [await ids(**query) for query in queries]
        with sqlite3.connect(db) as c:
            c.execute("DROP TABLE beliefs_fts")
        statements.clear()
        event.listen(engine, "before_cursor_execute", capture)
        try:
            assert await ids(proposition="v3needle", tags=["prod", "ops"], owner_scope=owner, limit=1) == {"b2"}
            like_pre = [s for s, _ in statements if "LIMIT ?" in s and "belief_tags AS bt0" in s][-1]
            for needle in ("beliefs.owner = ?", "beliefs.owner IS NULL", "beliefs.creator_kind", "belief_tags",
                           "json_valid(beliefs.tags)", "ORDER BY beliefs.created_at DESC"):
                assert needle in like_pre
            assert like_pre.find("belief_tags AS bt0") < like_pre.find("ORDER BY beliefs.created_at DESC") < like_pre.find("LIMIT ?")  # noqa: E501
            assert like_pre.find("belief_tags AS bt1") < like_pre.find("ORDER BY beliefs.created_at DESC")
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert [await ids(**query) for query in queries] == fts_sets
        await _tagop(provider, "rename", prod.id, "prod-renamed")
        b1, b2 = await provider.get_belief("b1"), await provider.get_belief("b2")
        assert b1 is not None and b1.tags == ["prod-renamed"]
        assert b2 is not None and b2.tags == ["ops", "prod-renamed"]
        assert await ids(tags=["prod"], owner_scope=owner) == {"b7", "b9"}
        assert "b6" in await ids(owner_scope=owner)
    finally:
        await provider.close()

@pytest.mark.asyncio
async def test_v3_tag_tool_contract_and_public_surface(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from memory_server.transports import mcp_stdio
    data = json.loads((PROD / "contracts/tag.schema.json").read_text(encoding="utf-8"))
    props = data["input"]["properties"]
    assert data["tool"]["name"] == "tag" and set(props) == {"action", "alias", "name", "tag_id"}
    assert data["input"]["required"] == ["action"] and data["input"]["additionalProperties"] is False
    assert props["action"]["enum"] == ["resolve", "create", "rename", "add_alias"]
    forbidden = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner", "all_owners"}
    assert not (set(props) & forbidden)
    assert data["output"]["required"] == ["status", "tag", "candidates"]
    assert set(data["output"]["properties"]["status"]["enum"]) == {
        "match", "ambiguous", "none", "created", "existing", "renamed", "aliased"}
    schema = {"$schema": data["$schema"], "definitions": data["definitions"], **data["output"]}
    validator = Draft202012Validator(schema)
    tag_doc = {"id": "t1", "canonical_name": "prod", "aliases": ["production"]}
    samples = [
        {"status": "none", "tag": None, "candidates": []},
        {"status": "match", "tag": tag_doc, "candidates": []},
        {"status": "ambiguous", "tag": None, "candidates": [
            {"id": "a", "canonical_name": "uart", "aliases": []},
            {"id": "b", "canonical_name": "UART", "aliases": []}]},
    ] + [{"status": s, "tag": tag_doc, "candidates": []} for s in ("created", "existing", "renamed", "aliased")]
    for sample in samples:
        validator.validate(sample)
    tools = await mcp_stdio.mcp.list_tools()
    names = [tool.name for tool in tools]
    assert len(names) == 18 and names[-4:] == ["resolve_conflict", "reflect", "tag", "conflicts"]
    tool = next(t for t in tools if t.name == "tag")
    schema_props = tool.inputSchema["properties"]
    assert sorted(schema_props) == sorted(props)
    assert schema_props["action"] == {"enum": ["resolve", "create", "rename", "add_alias"], "title": "Action", "type": "string"}  # noqa: E501
    assert all(schema_props[key]["default"] == "" for key in ("name", "tag_id", "alias"))
    assert not (set(schema_props) & forbidden) and "all_owners" not in schema_props
    assert sorted(p.name for p in (PROD / "contracts").glob("*.schema.json")) == [
        "audit.schema.json", "common.schema.json", "conflicts.schema.json", "get_belief.schema.json",
        "get_context.schema.json", "graph_search.schema.json", "invalidate.schema.json", "learn.schema.json",
        "ping.schema.json", "reflect.schema.json", "remember.schema.json", "resolve_conflict.schema.json",
        "route.schema.json", "search.schema.json", "semantic_search.schema.json", "set_belief.schema.json",
        "tag.schema.json"]
    provider = _provider(tmp_path / "n5.db")
    await provider.initialize()
    try:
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
        tool_fn = mcp_stdio.tag_tool
        async def call(**kwargs):
            payload = json.loads(await tool_fn(**kwargs))
            assert set(payload) == {"status", "tag", "candidates"}
            validator.validate(payload)
            return payload
        assert await call(action="resolve", name="v3-missing-tool-tag") == {"status": "none", "tag": None, "candidates": []}  # noqa: E501
        created = await call(action="create", name="v3tool")
        assert created["status"] == "created" and created["tag"]["canonical_name"] == "v3tool"
        existing = await call(action="create", name="V3TOOL")
        assert existing["status"] == "existing" and existing["tag"]["id"] == created["tag"]["id"]
        matched = await call(action="resolve", name="V3TOOL")
        assert matched["status"] == "match" and matched["tag"]["id"] == created["tag"]["id"]
        aliased = await call(action="add_alias", tag_id=created["tag"]["id"], alias="vt-alias")
        assert aliased["status"] == "aliased" and aliased["tag"]["aliases"] == ["vt-alias"]
        renamed = await call(action="rename", tag_id=created["tag"]["id"], name="v3tool-renamed")
        assert renamed["status"] == "renamed" and renamed["tag"]["canonical_name"] == "v3tool-renamed"
        async with await provider._get_session() as session:
            for name in ("ambig", "AMBIG"):
                session.add(TagORM(id=str(uuid.uuid4()), canonical_name=name, normalized_name="ambig",
                                   created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
            await session.commit()
        ambiguous = await call(action="resolve", name="Ambig")
        assert ambiguous["status"] == "ambiguous" and ambiguous["tag"] is None
        assert {c["canonical_name"] for c in ambiguous["candidates"]} == {"ambig", "AMBIG"}
        with pytest.raises(ValueError, match="E_TAG_NOT_FOUND"):
            await tool_fn(action="rename", tag_id="missing", name="x")
        with pytest.raises(ValueError, match="E_TAG_INVALID"):
            await tool_fn(action="create", name="")
        with pytest.raises(ValueError, match="E_TAG_AMBIGUOUS"):
            await tool_fn(action="rename", tag_id=created["tag"]["id"], name="Ambig")
        assert len(composition.runtime.admitted) == len(composition.runtime.released) == 10
    finally:
        await provider.close()

@pytest.mark.asyncio
async def test_v3_legacy_read_compat_display_and_reflect(tmp_path):
    provider = _provider(tmp_path / "n6.db")
    await provider.initialize()
    db = _db_path(provider)
    try:
        docker, _ = await _tagop(provider, "create", "docker")
        canon = await provider.create_belief(Belief(proposition="V3 canonical docker", confidence=0.8, tags=["docker"], source="test"))  # noqa: E501
        raw = await provider.create_belief(Belief(proposition="V3 raw docker legacy", confidence=0.7, tags=["docker", "legacy"], source="test"))  # noqa: E501
        await provider.create_belief(Belief(proposition="V3 untagged", confidence=0.6, tags=[], source="test"))
        await _tagop(provider, "set_membership", canon.id, [docker.id])
        assert (await provider.get_belief(canon.id)).tags == ["docker"]
        assert (await provider.get_belief(raw.id)).tags == ["docker", "legacy"]
        links_before, mirror_before = _tag_rows(db)["belief_tags"], _tags_of(db, canon.id)
        await _tagop(provider, "rename", docker.id, "docker-renamed")
        assert _tag_rows(db)["belief_tags"] == links_before and _tags_of(db, canon.id) == mirror_before == ["docker"]
        assert (await provider.get_belief(canon.id)).tags == ["docker-renamed"]
        found = await provider.search_beliefs(tags=["docker-renamed"])
        assert [(b.id, b.tags) for b in found] == [(canon.id, ["docker-renamed"])]
        assert {b.id for b in await provider.search_beliefs(tags=["docker"])} == {raw.id}
        from memory_server.api.reflect import ReflectEngine
        engine = ReflectEngine(provider)
        overview = await engine.overview()
        assert (overview["by_topics"]["docker-renamed"], overview["by_topics"]["legacy"], overview["by_topics"]["untagged"]) == (1, 1, 1)  # noqa: E501
        topics = await engine.topics()
        assert {"docker-renamed", "legacy"} <= {t["tag"] for t in topics["topics"]} and topics["untagged_count"] == 1
        await _tagop(provider, "add_alias", docker.id, "dk")
        filtered = await engine.overview(topic="dk")
        assert filtered["total_beliefs"] == 1 and filtered["by_topics"]["docker-renamed"] == 1
        mdb, mini = _sub(tmp_path, "mig")
        assert _run(mini, "upgrade", "0010").returncode == 0
        _seed_belief_row(mdb, "m1", ["uart", "UART"])
        with sqlite3.connect(mdb) as c:
            mirror_bytes = c.execute("SELECT tags FROM beliefs WHERE id='m1'").fetchone()[0]
        assert _run(mini, "upgrade", "0011").returncode == 0
        mp = _provider(mdb)
        await mp.initialize()
        try:
            m1 = await mp.get_belief("m1")
            assert m1 is not None and m1.tags == ["UART", "uart"]
            hits = await mp.search_beliefs(tags=["uart"])
            assert [b.id for b in hits] == ["m1"] and hits[0].tags == ["UART", "uart"]
            raw2 = await mp.create_belief(Belief(proposition="V3 raw legacy", confidence=0.7, tags=["legacy-raw", "unknown-legacy"], source="test"))  # noqa: E501
            uart = await _tagop(mp, "resolve_required", "uart")
            await _tagop(mp, "add_alias", uart.id, "uart-alias")
            async def diag(topic):
                work = DiagnosticsReadWork()
                async with await mp._get_session() as session:
                    session.info["s10_diagnostics_work"] = work
                    return await mp.diagnostics_reflect_beliefs(session, topic=topic, min_confidence=0.0, limit=10, work=work)  # noqa: E501
            first = await diag("uart")
            assert [b.id for b in first.rows] == ["m1"] and first.rows[0].tags == ["UART", "uart"]
            assert [b.id for b in (await diag("legacy-raw")).rows] == [raw2.id]
            assert [b.id for b in (await diag("unknown-legacy")).rows] == [raw2.id]
            assert [b.id for b in (await diag("uart-alias")).rows] == ["m1"]
            with sqlite3.connect(mdb) as c:
                assert c.execute("SELECT tags FROM beliefs WHERE id='m1'").fetchone()[0] == mirror_bytes
        finally:
            await mp.close()
    finally:
        await provider.close()

@pytest.mark.skipif(not os.environ.get("V3_RUN_BENCHMARK"),
                    reason="V3A benchmark is CI-excluded; run explicitly with V3_RUN_BENCHMARK=1")
def test_v3_benchmark_tags_vs_scope_column(tmp_path):
    cand_db, base_db = tmp_path / "cand.db", tmp_path / "base.db"
    for path in (cand_db, base_db):
        engine = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(engine)
        engine.dispose()
    with sqlite3.connect(base_db) as c:
        c.execute("ALTER TABLE beliefs ADD COLUMN scope TEXT")
        c.execute("ALTER TABLE facts ADD COLUMN scope TEXT")
        c.execute("CREATE INDEX ix_beliefs_scope_created ON beliefs (scope, created_at)")
        c.execute("CREATE INDEX ix_facts_scope_created ON facts (scope, created_at)")
    tag_ids = {f"tag-{i}": str(uuid.uuid5(uuid.NAMESPACE_URL, f"cmms-tag:tag-{i}")) for i in range(8)}
    stamp, base_dt = "2026-01-01 00:00:00.000000", datetime(2026, 1, 1, tzinfo=timezone.utc)
    partitions = [("p0", None, "legacy_label", "common")] + [
        (f"p{i}", f"direct:desk-{chr(96 + i)}", "known_identity", f"direct:desk-{chr(96 + i)}") for i in (1, 2, 3)]
    bc, fc, bbase, fbase, members = [], [], [], [], []
    for pi, (p_name, owner, kind, scope) in enumerate(partitions):
        for j in range(5000):
            bid, fid = f"b-{p_name}-{j:05d}", f"f-{p_name}-{j:05d}"
            names = list(dict.fromkeys([f"tag-{j % 8}", f"tag-{(j // 8 + 4) % 8}"]))
            created = (base_dt + timedelta(seconds=pi * 5000 + j)).strftime("%Y-%m-%d %H:%M:%S.%f")
            bc.append((bid, f"bench belief {bid}", 0.8, "bench", "bench", "[]", json.dumps(names),
                       created, created, created, 1, "verified", "active", owner, kind, scope))
            fc.append((fid, "bench", "p", f"o-{fid}", f"bench-{p_name}-{j}", 1.0, "bench", "bench",
                       created, created, "verified", "active", "1", owner, kind, scope))
            members.extend((bid, tag_ids[name]) for name in names)
    bbase, fbase = bc, fc
    cand_beliefs = [row[:15] for row in bc]
    cand_facts = [row[:15] for row in fc]
    def seed(db, beliefs, facts, with_scope):
        with sqlite3.connect(db) as c:
            c.executemany("INSERT INTO tags (id, canonical_name, normalized_name, created_at, updated_at) VALUES (?,?,?,?,?)",  # noqa: E501
                          [(tag_ids[f"tag-{i}"], f"tag-{i}", f"tag-{i}", stamp, stamp) for i in range(8)])
            bcols = ("id, proposition, confidence, source, creator, source_ids, tags, created_at, updated_at, "
                     "last_reinforced_at, version, verification_status, lifecycle_state, owner, creator_kind" +
                     (", scope" if with_scope else ""))
            fcols = ("id, subject, predicate, object, dedup_key, confidence, source, creator, created_at, updated_at, "
                     "verification_status, lifecycle_state, version, owner, creator_kind" + (", scope" if with_scope else ""))  # noqa: E501
            c.executemany(f"INSERT INTO beliefs ({bcols}) VALUES ({','.join('?' * len(beliefs[0]))})", beliefs)
            c.executemany(f"INSERT INTO facts ({fcols}) VALUES ({','.join('?' * len(facts[0]))})", facts)
            c.executemany("INSERT INTO belief_tags (belief_id, tag_id) VALUES (?,?)", members)
    seed(cand_db, cand_beliefs, cand_facts, False)
    seed(base_db, bbase, fbase, True)
    owner = "direct:desk-a"
    q1c = ("SELECT id FROM {t} WHERE lifecycle_state='active' AND ((creator_kind='legacy_label' AND owner IS NULL) "
           "OR (creator_kind='known_identity' AND owner=:owner)) ORDER BY created_at DESC, id ASC LIMIT 20")
    q1b = "SELECT id FROM {t} WHERE lifecycle_state='active' AND scope IN ('common', :owner) ORDER BY created_at DESC, id ASC LIMIT 20"  # noqa: E501
    q2 = "SELECT id FROM {t} WHERE lifecycle_state='active' ORDER BY created_at DESC, id ASC LIMIT 20"
    q3_c = ("SELECT beliefs.id FROM beliefs WHERE beliefs.lifecycle_state='active' AND ((beliefs.creator_kind='legacy_label' "  # noqa: E501
            "AND beliefs.owner IS NULL) OR (beliefs.creator_kind='known_identity' AND beliefs.owner=:owner)) AND EXISTS "  # noqa: E501
            "(SELECT 1 FROM belief_tags bt WHERE bt.belief_id=beliefs.id AND bt.tag_id=:tag) "
            "ORDER BY beliefs.created_at DESC, beliefs.id ASC LIMIT 20")
    q3_b = ("SELECT beliefs.id FROM beliefs JOIN belief_tags bt ON bt.belief_id=beliefs.id AND bt.tag_id=:tag "
            "WHERE beliefs.lifecycle_state='active' AND beliefs.scope IN ('common', :owner) "
            "ORDER BY beliefs.created_at DESC, beliefs.id ASC LIMIT 20")
    q4_c = q3_c.replace(" ORDER BY", " AND EXISTS (SELECT 1 FROM belief_tags bt1 WHERE bt1.belief_id=beliefs.id AND bt1.tag_id=:tag2) ORDER BY")  # noqa: E501
    q4_b = ("SELECT beliefs.id FROM beliefs JOIN belief_tags bt ON bt.belief_id=beliefs.id AND bt.tag_id=:tag "
            "JOIN belief_tags bt1 ON bt1.belief_id=beliefs.id AND bt1.tag_id=:tag2 "
            "WHERE beliefs.lifecycle_state='active' AND beliefs.scope IN ('common', :owner) "
            "ORDER BY beliefs.created_at DESC, beliefs.id ASC LIMIT 20")
    params = {"owner": owner, "tag": tag_ids["tag-0"], "tag2": tag_ids["tag-4"]}
    pairs = {"q1_facts": (q1c.format(t="facts"), q1b.format(t="facts")),
             "q1_beliefs": (q1c.format(t="beliefs"), q1b.format(t="beliefs")),
             "q2_facts": (q2.format(t="facts"), q2.format(t="facts")),
             "q2_beliefs": (q2.format(t="beliefs"), q2.format(t="beliefs")),
             "q3_one_tag": (q3_c, q3_b), "q4_two_tags": (q4_c, q4_b)}
    conns = {"cand": sqlite3.connect(cand_db), "base": sqlite3.connect(base_db)}
    def run(dbname, sql):
        start = time.perf_counter_ns()
        rows = conns[dbname].execute(sql, params).fetchall()
        return (time.perf_counter_ns() - start) / 1e6, [r[0] for r in rows]
    try:
        for name, (candsql, basesql) in pairs.items():
            _, cand_ids = run("cand", candsql)
            _, base_ids = run("base", basesql)
            if not cand_ids or set(cand_ids) != set(base_ids):
                raise RuntimeError("V3A benchmark inconclusive")
        medians = {}
        for name, (candsql, basesql) in pairs.items():
            for _ in range(3):
                run("cand", candsql)
                run("base", basesql)
            cand_times, base_times = [], []
            for index in range(21):
                order = (("cand", candsql), ("base", basesql)) if index % 2 == 0 else (("base", basesql), ("cand", candsql))  # noqa: E501
                for dbname, sql in order:
                    (cand_times if dbname == "cand" else base_times).append(run(dbname, sql)[0])
            cand_med, base_med = statistics.median(cand_times), statistics.median(base_times)
            if base_med <= 0.05:
                raise RuntimeError("V3A benchmark inconclusive")
            medians[name] = {"cand_ms": round(cand_med, 4), "base_ms": round(base_med, 4)}
            if cand_med > base_med + max(0.25 * base_med, 5.0):
                raise AssertionError(f"V3A benchmark threshold violation {name}")
            if name in ("q3_one_tag", "q4_two_tags") and cand_med > 50.0:
                raise AssertionError(f"V3A benchmark Q3/Q4 cap violation {name}")
        print(json.dumps({"scale": {"beliefs": 20000, "facts": 20000, "partitions": 4, "tags": 8},
                          "medians_ms": medians, "threshold": "cand <= base + max(0.25*base, 5.0); q3/q4 cand <= 50ms",
                          "result": "pass"}, sort_keys=True))
    finally:
        for conn in conns.values():
            conn.close()
