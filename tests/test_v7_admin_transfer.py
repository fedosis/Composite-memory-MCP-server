"""V7: local admin owner transfer, append-only audit, admin conflict review (S3)."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from storage.dedup import fact_dedup_key, normalize_choice
from storage.models import AdminAuditORM, Base
from typer.testing import CliRunner

from tests.test_pr3_migration_graph import _ini, _run

PROD = Path(__file__).resolve().parents[1]
CORE_TABLES = ("facts", "decisions", "beliefs", "pending_conflicts", "tags", "fact_tags", "decision_tags")
V5_KEYS = [
    "id", "kind", "rule", "status", "common_record_id", "profile_record_id",
    "profile_owner", "subject", "predicate", "common_object", "profile_object",
    "created_at", "resolved_at", "reason",
]
TS = "2026-01-01 00:00:00.000000"
STAMP_RE = r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{6}$"


@contextmanager
def _db(db):
    conn = sqlite3.connect(db)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _load_migration():
    spec = importlib.util.spec_from_file_location(
        "v7_migration_0014", PROD / "alembic/versions/0014_admin_audit.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sub(tmp_path, name):
    d = tmp_path / name
    d.mkdir()
    db = d / "memory.db"
    return db, _ini(d, db)


def _version(db):
    with _db(db) as c:
        return [r[0] for r in c.execute("SELECT version_num FROM alembic_version ORDER BY 1")]


def _rows(db, table):
    with _db(db) as c:
        c.row_factory = sqlite3.Row
        cols = [r[1] for r in c.execute(f"PRAGMA table_info('{table}')")]
        if not cols:
            return []
        order = ", ".join(f'"{col}"' for col in cols)
        return [dict(r) for r in c.execute(f'SELECT * FROM "{table}" ORDER BY {order}')]


def _row(db, table, rid):
    with _db(db) as c:
        c.row_factory = sqlite3.Row
        row = c.execute(f"SELECT * FROM {table} WHERE id = ?", (rid,)).fetchone()
        return None if row is None else dict(row)


def _ddl(db, table):
    with _db(db) as c:
        row = c.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        return row[0] if row else None


def _insert(db, table, values):
    with _db(db) as c:
        cols = {r[1] for r in c.execute(f"PRAGMA table_info('{table}')")}
        vals = {k: v for k, v in values.items() if k in cols}
        c.execute(
            f"INSERT INTO {table} ({','.join(vals)}) VALUES ({','.join('?' for _ in vals)})",
            list(vals.values()),
        )


def _seed_fact(db, ident, *, owner, kind="known_identity", version="1", subject=None,
               predicate="rel", object_=None, lifecycle="active", dedup_key=None):
    subject = subject if subject is not None else f"subj {ident}"
    object_ = object_ if object_ is not None else f"obj {ident}"
    dedup_key = dedup_key if dedup_key is not None else fact_dedup_key(subject, predicate, object_)
    _insert(db, "facts", dict(
        id=ident, subject=subject, predicate=predicate, object=object_, dedup_key=dedup_key,
        confidence=0.9, source="test", creator="test", created_at=TS, updated_at=TS,
        verification_status="verified", lifecycle_state=lifecycle, version=version,
        owner=owner, creator_kind=kind,
    ))


def _seed_decision(db, ident, *, owner, kind="known_identity", version="1", context=None,
                   dedup_key=None, lifecycle="active"):
    context = context if context is not None else f"ctx {ident}"
    choice = f"choice {ident}"
    dedup_key = dedup_key if dedup_key is not None else normalize_choice(choice)
    _insert(db, "decisions", dict(
        id=ident, context=context, choice=choice, dedup_key=dedup_key,
        rejected_alternatives="[]", reason="r", confidence=0.9, source="test", creator="test",
        created_at=TS, updated_at=TS, verification_status="verified", lifecycle_state=lifecycle,
        version=version, owner=owner, creator_kind=kind,
    ))


def _seed_belief(db, ident, *, owner, kind="known_identity", version=1, proposition=None,
                 lifecycle="active"):
    proposition = proposition if proposition is not None else f"belief {ident}"
    _insert(db, "beliefs", dict(
        id=ident, proposition=proposition, confidence=0.5, source="test", creator="test",
        source_ids="[]", tags="[]", created_at=TS, updated_at=TS, last_reinforced_at=TS,
        version=int(version), verification_status="candidate", lifecycle_state=lifecycle,
        owner=owner, creator_kind=kind,
    ))


def _seed_skill(db, ident):
    _insert(db, "skills", dict(
        id=ident, name=ident, version="1.0.0", purpose="p", steps="[]", constraints="[]",
        validation="[]", success_rate=0.0, source="test", creator="test", created_at=TS,
        updated_at=TS, confidence=0.5, verification_status="candidate", lifecycle_state="active",
    ))


def _seed_conflict(db, ident, *, common_record_id, profile_record_id, profile_owner,
                   status="open", created_at=TS, resolved_at=None, reason=None):
    _insert(db, "pending_conflicts", dict(
        id=ident, kind="fact", common_record_id=common_record_id,
        profile_record_id=profile_record_id, profile_owner=profile_owner,
        rule="fact-bool-v1", status=status, created_at=created_at,
        resolved_at=resolved_at, reason=reason,
    ))


def _audit_shape(db):
    with _db(db) as c:
        row = c.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='admin_audit'"
        ).fetchone()
        table = " ".join((row[0] if row else "").split())
        indexes = []
        for r in c.execute("PRAGMA index_list('admin_audit')").fetchall():
            isql = c.execute(
                "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (r[1],)
            ).fetchone()
            indexes.append(
                (r[1], int(r[2]), str(r[3]), " ".join((isql[0] or "").split()) if isql else "")
            )
        columns = [
            (str(r[1]), str(r[2]), int(r[3]), int(r[5]))
            for r in c.execute("PRAGMA table_xinfo('admin_audit')").fetchall()
        ]
        fks = sorted(tuple(r) for r in c.execute("PRAGMA foreign_key_list('admin_audit')").fetchall())
        triggers = {
            r[0]: " ".join((r[1] or "").split())
            for r in c.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name='admin_audit'"
            ).fetchall()
        }
        return (table, sorted(indexes), columns, fks, triggers)


def _audit_rows(db):
    with _db(db) as c:
        c.row_factory = sqlite3.Row
        return [dict(r) for r in c.execute("SELECT * FROM admin_audit ORDER BY created_at, id")]


def _dir_snapshot(root):
    return sorted(
        (str(p.relative_to(root)), hashlib.sha256(p.read_bytes()).hexdigest())
        for p in Path(root).rglob("*")
        if p.is_file()
    )


def _run_cli(args):
    from memory_server.cli import app
    return CliRunner().invoke(app, args)


def _json(result):
    return json.loads(result.output.strip().splitlines()[-1])


def _assert_err(result, code):
    assert result.exit_code == 1, result.output
    payload = _json(result)
    assert payload["ok"] is False
    assert payload["error"]["code"] == code, payload
    assert isinstance(payload["error"]["details"], dict)
    return payload


def _transfer_cli(tmp_path, db, req, *, mode="dry-run", actor="alice", reason="cleanup",
                  ack=False, name="req.json", raw=None):
    path = tmp_path / name
    if raw is not None:
        path.write_bytes(raw)
    else:
        path.write_text(json.dumps(req), encoding="utf-8")
    args = [
        "admin", "owner-transfer", "--db", str(db), "--data-root", str(db.parent),
        "--request", str(path), "--actor", actor, "--reason", reason,
    ]
    if mode == "dry-run":
        args.append("--dry-run")
    elif mode == "confirm":
        args.append("--confirm")
    elif mode == "both":
        args += ["--dry-run", "--confirm"]
    if ack:
        args.append("--acknowledge-projection-rebuild")
    return _run_cli(args)


def _resolve_cli(db, conflict_id, *, mode="dry-run", actor="bob", reason="fixed"):
    args = [
        "admin", "conflicts-resolve", "--db", str(db), "--data-root", str(db.parent),
        "--conflict-id", conflict_id, "--actor", actor, "--reason", reason,
    ]
    if mode == "dry-run":
        args.append("--dry-run")
    elif mode == "confirm":
        args.append("--confirm")
    return _run_cli(args)


def _list_cli(db, status="open"):
    return _run_cli([
        "admin", "conflicts-list", "--db", str(db), "--data-root", str(db.parent),
        "--status", status,
    ])


def _item(rt, rid, expected_owner, to_owner, version="1"):
    return {
        "record_type": rt, "record_id": rid, "expected_owner": expected_owner,
        "to_owner": to_owner, "expected_version": version,
    }


def _seed_core_rows(db):
    _seed_fact(db, "f1", owner=None, kind="legacy_label", subject="S", predicate="p", object_="o")
    _seed_decision(db, "d1", owner=None, kind="legacy_label")
    _seed_belief(db, "b1", owner=None, kind="legacy_label")
    _seed_conflict(db, "pc1", common_record_id="f1", profile_record_id="f1", profile_owner="direct:desk-a")
    _insert(db, "tags", dict(id="t1", canonical_name="tag1", normalized_name="tag1",
                             created_at=TS, updated_at=TS))
    _insert(db, "fact_tags", dict(fact_id="f1", tag_id="t1"))
    _insert(db, "decision_tags", dict(decision_id="d1", tag_id="t1"))


def test_v7_migration_0014_shape_idempotent_failclosed_and_downgrade(tmp_path):
    from storage.repositories import admin_repo

    from memory_server import profile_migration
    m = _load_migration()
    assert m.revision == "0014" and m.down_revision == "0013"
    assert admin_repo._AUDIT_TABLE_SQL == m._TABLE_DDL["admin_audit"]
    assert admin_repo._AUDIT_COLUMNS == m._COLUMNS["admin_audit"]
    assert admin_repo._AUDIT_TRIGGERS == m._TRIGGER_DDL
    assert admin_repo._AUDIT_INDEX_SQL == m._INDEX_DDL
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0013").returncode == 0
    _seed_core_rows(db)
    rows_before = {t: _rows(db, t) for t in CORE_TABLES}
    ddl_before = {t: _ddl(db, t) for t in CORE_TABLES}
    result = _run(ini, "upgrade", "0014")
    assert result.returncode == 0, result.stderr
    assert _version(db) == ["0014"]
    for table in CORE_TABLES:
        assert _rows(db, table) == rows_before[table]
        assert _ddl(db, table) == ddl_before[table]
    assert _audit_rows(db) == []
    assert _audit_shape(db)[3] == []
    assert _audit_shape(db)[4] == {
        k: " ".join(v.split()) for k, v in m._TRIGGER_DDL.items()
    }
    fresh = tmp_path / "fresh.db"
    engine = create_engine(f"sqlite:///{fresh}")
    Base.metadata.create_all(engine)
    engine.dispose()
    assert _audit_shape(db) == _audit_shape(fresh)
    shape_after = _audit_shape(db)
    assert _run(ini, "upgrade", "0014").returncode == 0
    assert _version(db) == ["0014"] and _audit_shape(db) == shape_after
    pre_db, pre_ini = _sub(tmp_path, "precreated")
    assert _run(pre_ini, "upgrade", "0013").returncode == 0
    engine = create_engine(f"sqlite:///{pre_db}")
    AdminAuditORM.__table__.create(engine)
    engine.dispose()
    assert _run(pre_ini, "upgrade", "0014").returncode == 0
    assert _version(pre_db) == ["0014"] and _audit_shape(pre_db) == shape_after
    partial_db, partial_ini = _sub(tmp_path, "partial")
    assert _run(partial_ini, "upgrade", "0013").returncode == 0
    with _db(partial_db) as c:
        c.execute(m._TABLE_DDL["admin_audit"])
    partial_before = _audit_shape(partial_db)
    result = _run(partial_ini, "upgrade", "0014")
    assert result.returncode != 0 and "0014 incompatible admin audit schema" in result.stderr
    assert _version(partial_db) == ["0013"] and _audit_shape(partial_db) == partial_before
    mal_db, mal_ini = _sub(tmp_path, "malformed")
    assert _run(mal_ini, "upgrade", "0013").returncode == 0
    with _db(mal_db) as c:
        c.execute(m._TABLE_DDL["admin_audit"])
        for name in m._INDEX_ORDER:
            c.execute(m._INDEX_DDL[name])
        for name in m._TRIGGER_ORDER:
            c.execute(m._TRIGGER_DDL[name])
        c.execute("DROP TRIGGER admin_audit_no_update")
        c.execute(
            "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit "
            "BEGIN SELECT 1; END"
        )
    mal_before = _audit_shape(mal_db)
    result = _run(mal_ini, "upgrade", "0014")
    assert result.returncode != 0 and "0014 incompatible admin audit schema" in result.stderr
    assert _version(mal_db) == ["0013"] and _audit_shape(mal_db) == mal_before
    fault_db, fault_ini = _sub(tmp_path, "fault")
    assert _run(fault_ini, "upgrade", "0013").returncode == 0
    _seed_fact(fault_db, "f_fault", owner=None, kind="legacy_label")
    fault_before = _rows(fault_db, "facts")
    fired = []
    def fail_trigger(conn, cursor, statement, params, context, many):
        if "CREATE TRIGGER admin_audit_no_delete" in statement and not fired:
            fired.append(statement)
            raise RuntimeError("injected 0014 DDL fault")
    event.listen(Engine, "after_cursor_execute", fail_trigger)
    try:
        with pytest.raises(Exception):
            command.upgrade(Config(str(fault_ini)), "0014")
    finally:
        event.remove(Engine, "after_cursor_execute", fail_trigger)
    assert fired and _version(fault_db) == ["0013"]
    with _db(fault_db) as c:
        count = c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'admin_audit%' OR tbl_name='admin_audit'"
        ).fetchone()[0]
    assert count == 0
    assert _rows(fault_db, "facts") == fault_before
    for missing in ("facts", "decisions", "beliefs", "pending_conflicts"):
        d = tmp_path / f"missing-{missing}"
        d.mkdir()
        mdb = d / "memory.db"
        mini = _ini(d, mdb)
        with _db(mdb) as c:
            c.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)")
            c.execute("INSERT INTO alembic_version VALUES ('0013')")
            for table in ("facts", "decisions", "beliefs", "pending_conflicts"):
                if table != missing:
                    c.execute(f"CREATE TABLE {table} (id TEXT)")
        result = _run(mini, "upgrade", "0014")
        assert result.returncode != 0 and f"0014 requires {missing} table" in result.stderr
        assert _version(mdb) == ["0013"]
    down_db, down_ini = _sub(tmp_path, "down")
    assert _run(down_ini, "upgrade", "0013").returncode == 0
    _seed_core_rows(down_db)
    down_rows = {t: _rows(down_db, t) for t in CORE_TABLES}
    assert _run(down_ini, "upgrade", "0014").returncode == 0
    assert _run(down_ini, "downgrade", "0013").returncode == 0
    assert _version(down_db) == ["0013"]
    with _db(down_db) as c:
        count = c.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'admin_audit%' OR tbl_name='admin_audit'"
        ).fetchone()[0]
        assert count == 0
        assert c.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    assert {t: _rows(down_db, t) for t in CORE_TABLES} == down_rows
    assert _run(down_ini, "upgrade", "0014").returncode == 0
    assert _version(down_db) == ["0014"] and _audit_shape(down_db) == shape_after
    non_db, non_ini = _sub(tmp_path, "nonempty")
    assert _run(non_ini, "upgrade", "0014").returncode == 0
    with _db(non_db) as c:
        c.execute(
            "INSERT INTO admin_audit (id,batch_id,created_at,action,actor,reason,record_type,"
            "record_id,old_owner,new_owner,old_version,conflict_id) VALUES "
            "('a1','b1','2026-01-01 00:00:00.000000','owner_transfer','alice','cleanup',"
            "'fact','f1','direct:desk-a','direct:desk-b','1',NULL)"
        )
    non_shape = _audit_shape(non_db)
    non_rows = _audit_rows(non_db)
    result = _run(non_ini, "downgrade", "0013")
    assert result.returncode != 0 and "0014 cannot downgrade with existing admin audit rows" in result.stderr
    assert _version(non_db) == ["0014"]
    assert _audit_shape(non_db) == non_shape and _audit_rows(non_db) == non_rows
    for stmt in ("UPDATE admin_audit SET actor = 'x'", "DELETE FROM admin_audit"):
        with closing(sqlite3.connect(non_db)) as c:
            with pytest.raises(sqlite3.Error) as caught:
                c.execute(stmt)
            assert "admin_audit is append-only" in str(caught.value)
        assert _audit_rows(non_db) == non_rows
    for sql in (
        "INSERT INTO admin_audit (id,batch_id,created_at,action,actor,reason,record_type,"
        "record_id,old_owner,new_owner,old_version,conflict_id) VALUES "
        "('a2','b2','2026-01-01 00:00:00.000000','owner_transfer','a','r','fact','f1',NULL,'direct:desk-b','1',NULL)",
        "INSERT INTO admin_audit (id,batch_id,created_at,action,actor,reason,record_type,"
        "record_id,old_owner,new_owner,old_version,conflict_id) VALUES "
        "('a3','b3','2026-01-01 00:00:00.000000','conflict_resolve','a','r',NULL,'f1',NULL,NULL,NULL,'c1')",
    ):
        with closing(sqlite3.connect(non_db)) as c:
            with pytest.raises(sqlite3.Error):
                c.execute(sql)
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0014"})
    graph = ScriptDirectory.from_config(Config(str(PROD / "alembic.ini")))
    assert graph.get_heads() == ["0014"]
    assert (PROD / "alembic/versions/0014_admin_audit.py").exists()
    assert not any((PROD / "alembic/versions").glob("0015*.py"))
    assert not any((PROD / "migrations/versions").glob("0015*.py"))
    assert len(list((PROD / "migrations/versions").glob("*.py"))) == 5


def _snap_by_id(db, tables=("facts", "decisions", "beliefs", "skills")):
    return {t: {r["id"]: r for r in _rows(db, t)} for t in tables}


def test_v7_transfer_only_owner_changes_and_audit_rows(tmp_path):
    from memory_server import storage_lock
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0014").returncode == 0
    root = db.parent
    _seed_fact(db, "f_own", owner="direct:desk-a")
    _seed_decision(db, "d_own", owner="direct:desk-a")
    _seed_belief(db, "b_own", owner="direct:desk-a", version=1)
    _seed_skill(db, "sk1")
    _seed_fact(db, "f_common", owner=None, kind="legacy_label")
    _seed_fact(db, "f_unclass", owner="direct:desk-a", kind="unclassified")
    _seed_fact(db, "f_null", owner=None, kind="known_identity")
    _seed_fact(db, "f_legacy", owner="direct:desk-a", kind="legacy_label")
    _seed_decision(db, "d_legacy", owner=None, kind="legacy_label")
    _seed_belief(db, "b_unclass", owner="direct:desk-a", kind="unclassified")
    before = _snap_by_id(db)
    dir_before = _dir_snapshot(root)
    req = {"transfers": [
        _item("fact", "f_own", "direct:desk-a", "direct:desk-b"),
        _item("decision", "d_own", "direct:desk-a", "direct:desk-b"),
        _item("belief", "b_own", "direct:desk-a", "direct:desk-b"),
    ]}
    result = _transfer_cli(tmp_path, db, req, mode="dry-run", actor="  alice  ", reason="  cleanup  ")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["ok"] is True and payload["command"] == "owner-transfer"
    assert payload["mode"] == "dry-run" and payload["dry_run"] is True
    assert payload["schema_revision"] == "0014"
    assert payload["batch_id"] is None and payload["projection_rebuild_required"] is True
    assert payload["changed"] == 3 and payload["unchanged"] == 0
    assert [i["action"] for i in payload["items"]] == ["transfer"] * 3
    assert _audit_rows(db) == []
    assert _snap_by_id(db) == before
    assert _dir_snapshot(root) == dir_before
    result = _transfer_cli(tmp_path, db, req, mode="confirm", actor="  alice  ", reason="  cleanup  ")
    _assert_err(result, "E_ADMIN_CONFIRM_REQUIRED")
    assert _snap_by_id(db) == before and _audit_rows(db) == []
    _assert_err(_transfer_cli(tmp_path, db, req, mode="both", name="both.json"),
                "E_ADMIN_CONFIRM_REQUIRED")
    _assert_err(_transfer_cli(tmp_path, db, req, mode="none", name="none.json"),
                "E_ADMIN_CONFIRM_REQUIRED")
    usage = _run_cli(["admin", "owner-transfer", "--db", str(db)])
    assert usage.exit_code == 2
    result = _transfer_cli(tmp_path, db, req, mode="dry-run", actor="  alice  ", reason="  cleanup  ", ack=True)
    assert result.exit_code == 0 and _dir_snapshot(root) == dir_before
    assert "alice" not in result.output and "cleanup" not in result.output
    result = _transfer_cli(tmp_path, db, req, mode="confirm", actor="  alice  ", reason="  cleanup  ", ack=True)
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["changed"] == 3 and payload["unchanged"] == 0
    assert "alice" not in result.output and "cleanup" not in result.output
    assert payload["mode"] == "confirm" and payload["dry_run"] is False
    assert payload["projection_rebuild_required"] is True
    batch_id = payload["batch_id"]
    assert UUID(batch_id)
    after = _snap_by_id(db)
    targets = {("facts", "f_own"), ("decisions", "d_own"), ("beliefs", "b_own")}
    for table in ("facts", "decisions", "beliefs", "skills"):
        assert set(after[table]) == set(before[table])
        for rid, old in before[table].items():
            expected = dict(old)
            if (table, rid) in targets:
                expected["owner"] = "direct:desk-b"
            assert after[table][rid] == expected, (table, rid)
    rows = _audit_rows(db)
    assert len(rows) == 3
    assert {r["batch_id"] for r in rows} == {batch_id}
    stamps = {r["created_at"] for r in rows}
    assert len(stamps) == 1 and re.match(STAMP_RE, next(iter(stamps)))
    by_type = {(r["record_type"], r["record_id"]): r for r in rows}
    for key, old_version in ((("fact", "f_own"), "1"), (("decision", "d_own"), "1"), (("belief", "b_own"), "1")):
        row = by_type[key]
        assert row["action"] == "owner_transfer"
        assert row["actor"] == "alice" and row["reason"] == "cleanup"
        assert row["old_owner"] == "direct:desk-a" and row["new_owner"] == "direct:desk-b"
        assert row["old_version"] == old_version and row["conflict_id"] is None
    skill_req = {"transfers": [_item("skill", "sk1", "direct:desk-a", "direct:desk-b")]}
    _assert_err(_transfer_cli(tmp_path, db, skill_req, mode="dry-run", name="skill.json"),
                "E_ADMIN_RECORD_NOT_ELIGIBLE")
    for rid in ("f_legacy", "f_unclass", "f_null", "d_legacy", "b_unclass"):
        req = {"transfers": [_item("fact" if rid.startswith("f") else "decision" if rid.startswith("d") else "belief",
                                   rid, "direct:desk-a", "direct:desk-b")]}
        _assert_err(_transfer_cli(tmp_path, db, req, mode="dry-run", name=f"bad-{rid}.json"),
                    "E_ADMIN_RECORD_NOT_ELIGIBLE")
    for bad in (None, "common", "all", "~unclassified", "ownerless"):
        req = {"transfers": [_item("fact", "f_own", "direct:desk-a", bad)]}
        _assert_err(_transfer_cli(tmp_path, db, req, mode="dry-run", name="bad-target.json"),
                    "E_ADMIN_COMMON_UNSUPPORTED")
        req = {"transfers": [_item("fact", "f_own", bad, "direct:desk-b")]}
        _assert_err(_transfer_cli(tmp_path, db, req, mode="dry-run", name="bad-source.json"),
                    "E_ADMIN_COMMON_UNSUPPORTED")
    old_db, old_ini = _sub(tmp_path, "old")
    assert _run(old_ini, "upgrade", "0013").returncode == 0
    old_dir_before = _dir_snapshot(old_db.parent)
    old_rows = _rows(old_db, "facts")
    old_req = {"transfers": [_item("fact", "f_own", "direct:desk-a", "direct:desk-b")]}
    result = _transfer_cli(tmp_path, old_db, old_req, mode="confirm", ack=True, name="old-req.json")
    _assert_err(result, "E_ADMIN_SCHEMA")
    assert _dir_snapshot(old_db.parent) == old_dir_before
    assert _rows(old_db, "facts") == old_rows
    locked_db, locked_ini = _sub(tmp_path, "locked")
    assert _run(locked_ini, "upgrade", "0014").returncode == 0
    _seed_fact(locked_db, "f_lock", owner="direct:desk-a")
    rows_before = _rows(locked_db, "facts")
    lock = storage_lock.RuntimeStorageLock.acquire_exclusive(locked_db.parent, timeout=0.0)
    try:
        result = _transfer_cli(
            tmp_path, locked_db,
            {"transfers": [_item("fact", "f_lock", "direct:desk-a", "direct:desk-b")]},
            mode="confirm", ack=True, name="locked-req.json",
        )
        _assert_err(result, "E_ADMIN_LOCKED")
    finally:
        lock.release()
    assert _rows(locked_db, "facts") == rows_before
    assert _audit_rows(locked_db) == []


def test_v7_cas_collision_batch_atomicity(tmp_path):
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_cas", owner="direct:desk-a")
    _seed_belief(db, "b_cas2", owner="direct:desk-a", version=2)
    _seed_fact(db, "f_inel", owner=None, kind="legacy_label")
    _seed_fact(db, "fc_src", owner="direct:desk-a", subject="FactColl", predicate="p", object_="o")
    _seed_fact(db, "fc_exist", owner="direct:desk-b", subject="FactColl", predicate="p", object_="o")
    _seed_fact(db, "fcommon_src", owner="direct:desk-a", subject="CommonKey", predicate="p", object_="o")
    _seed_fact(db, "fcommon_common", owner=None, kind="legacy_label", subject="CommonKey", predicate="p", object_="o")
    _seed_fact(db, "finact_src", owner="direct:desk-a", subject="InactKey", predicate="p", object_="o")
    _seed_fact(db, "finact_target", owner="direct:desk-b", subject="InactKey", predicate="p", object_="o",
               lifecycle="archived")
    _seed_decision(db, "dec_src", owner="direct:desk-a", context="Ctx1", dedup_key="dk1")
    _seed_decision(db, "dec_exist", owner="direct:desk-b", context="Ctx1", dedup_key="dk1")
    _seed_belief(db, "bel_src", owner="direct:desk-a", proposition=" Alpha ")
    _seed_belief(db, "bel_exist", owner="direct:desk-b", proposition="alpha")
    _seed_belief(db, "bel_inact_src", owner="direct:desk-a", proposition=" Beta ")
    _seed_belief(db, "bel_inact_v", owner="direct:desk-b", proposition="beta", lifecycle="validated")
    _seed_belief(db, "bel_inact_c_src", owner="direct:desk-a", proposition=" Gamma ")
    _seed_belief(db, "bel_inact_c", owner="direct:desk-b", proposition="gamma", lifecycle="candidate")
    _seed_fact(db, "ib1", owner="direct:desk-a", subject="IntraKey", predicate="p", object_="o")
    _seed_fact(db, "ib2", owner="direct:desk-c", subject="IntraKey", predicate="p", object_="o")
    _seed_fact(db, "ba_valid", owner="direct:desk-a", subject="BAValid", predicate="p", object_="o")
    _seed_fact(db, "ba_src", owner="direct:desk-a", subject="BAKey", predicate="p", object_="o")
    _seed_fact(db, "ba_exist", owner="direct:desk-b", subject="BAKey", predicate="p", object_="o")
    def req_one(rid, exp_owner, to_owner, rt="fact", version="1"):
        return {"transfers": [_item(rt, rid, exp_owner, to_owner, version)]}
    _assert_err(_transfer_cli(tmp_path, db, req_one("f_cas", "direct:desk-x", "direct:desk-b")),
                "E_ADMIN_OWNER_MISMATCH")
    _assert_err(_transfer_cli(tmp_path, db, req_one("f_cas", "direct:desk-a", "direct:desk-b", version="9")),
                "E_ADMIN_VERSION_MISMATCH")
    _assert_err(_transfer_cli(tmp_path, db, req_one("f_cas", "direct:desk-a", "direct:desk-b", version=1)),
                "E_ADMIN_INVALID")
    result = _transfer_cli(tmp_path, db, req_one("b_cas2", "direct:desk-a", "direct:desk-b", "belief", "2"),
                           name="b2.json")
    assert result.exit_code == 0 and _json(result)["changed"] == 1
    _assert_err(_transfer_cli(tmp_path, db, req_one("b_cas2", "direct:desk-a", "direct:desk-b", "belief", "1"),
                              name="b1.json"), "E_ADMIN_VERSION_MISMATCH")
    _assert_err(_transfer_cli(tmp_path, db, req_one("missing-id", "direct:desk-a", "direct:desk-b")),
                "E_ADMIN_NOT_FOUND")
    _assert_err(_transfer_cli(tmp_path, db, req_one("f_inel", "direct:desk-a", "direct:desk-b")),
                "E_ADMIN_RECORD_NOT_ELIGIBLE")
    dup = {"transfers": [
        _item("fact", "f_cas", "direct:desk-a", "direct:desk-b"),
        _item("fact", "f_cas", "direct:desk-a", "direct:desk-b"),
    ]}
    _assert_err(_transfer_cli(tmp_path, db, dup, name="dup.json"), "E_ADMIN_INVALID")
    many = {"transfers": [_item("fact", f"dummy-{i}", "direct:desk-a", "direct:desk-b") for i in range(101)]}
    _assert_err(_transfer_cli(tmp_path, db, many, name="many.json"), "E_ADMIN_INVALID")
    valid = req_one("f_cas", "direct:desk-a", "direct:desk-b")
    for name, raw in (
        ("bad-json.json", b"{not-json"),
        ("bad-utf8.json", b"\xff\xfe"),
        ("extra.json", json.dumps({"transfers": [{**_item("fact", "f_cas", "direct:desk-a", "direct:desk-b"), "x": 1}]}).encode()),  # noqa: E501
        ("missing.json", json.dumps({"transfers": [{"record_type": "fact", "record_id": "f_cas"}]}).encode()),
        ("type.json", json.dumps({"transfers": [{**_item("fact", "f_cas", "direct:desk-a", "direct:desk-b"), "record_id": 123}]}).encode()),  # noqa: E501
    ):
        _assert_err(_transfer_cli(tmp_path, db, None, raw=raw, name=name), "E_ADMIN_INVALID")
    for actor, reason in (
        ("", "r"), ("a" * 129, "r"), ("a\nb", "r"), ("a", ""), ("a", "r" * 1025), ("a", "r\x01"),
    ):
        _assert_err(_transfer_cli(tmp_path, db, valid, actor=actor, reason=reason, name="actor.json"),
                    "E_ADMIN_INVALID")
    for rt, rid, to, colliding in (
        ("fact", "fc_src", "direct:desk-b", "fc_exist"),
        ("decision", "dec_src", "direct:desk-b", "dec_exist"),
        ("belief", "bel_src", "direct:desk-b", "bel_exist"),
    ):
        payload = _assert_err(_transfer_cli(tmp_path, db, req_one(rid, "direct:desk-a", to, rt),
                                            name=f"coll-{rid}.json"), "E_ADMIN_COLLISION")
        collisions = payload["error"]["details"]["collisions"]
        entry = next(c for c in collisions if c["record_id"] == rid)
        assert entry["target_owner"] == to
        assert colliding in entry["existing_record_ids"]
    result = _transfer_cli(tmp_path, db, req_one("fcommon_src", "direct:desk-a", "direct:desk-b"),
                           name="common-ok.json")
    assert result.exit_code == 0 and _json(result)["items"][0]["action"] == "transfer"
    result = _transfer_cli(tmp_path, db, req_one("finact_src", "direct:desk-a", "direct:desk-b"),
                           name="inactive-ok.json")
    assert result.exit_code == 0 and _json(result)["items"][0]["action"] == "transfer"
    for rid in ("bel_inact_src", "bel_inact_c_src"):
        result = _transfer_cli(tmp_path, db, req_one(rid, "direct:desk-a", "direct:desk-b", "belief"),
                               name=f"{rid}.json")
        assert result.exit_code == 0 and _json(result)["items"][0]["action"] == "transfer"
    intra = {"transfers": [
        _item("fact", "ib1", "direct:desk-a", "direct:desk-b"),
        _item("fact", "ib2", "direct:desk-c", "direct:desk-b"),
    ]}
    payload = _assert_err(_transfer_cli(tmp_path, db, intra, name="intra.json"), "E_ADMIN_COLLISION")
    batch_ids = set()
    for entry in payload["error"]["details"]["collisions"]:
        batch_ids.update(entry["batch_record_ids"])
    assert {"ib1", "ib2"} <= batch_ids
    before = _snap_by_id(db, ("facts", "decisions", "beliefs"))
    audit_before = len(_audit_rows(db))
    atomic = {"transfers": [
        _item("fact", "ba_valid", "direct:desk-a", "direct:desk-b"),
        _item("fact", "ba_src", "direct:desk-a", "direct:desk-b"),
    ]}
    _assert_err(_transfer_cli(tmp_path, db, atomic, mode="confirm", ack=True, name="atomic.json"),
                "E_ADMIN_COLLISION")
    assert _snap_by_id(db, ("facts", "decisions", "beliefs")) == before
    assert len(_audit_rows(db)) == audit_before
    assert _row(db, "facts", "ba_exist")["owner"] == "direct:desk-b"


def test_v7_idempotence_repeat_version_and_batch_caps(tmp_path):
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_idemp", owner="direct:desk-a")
    req = {"transfers": [_item("fact", "f_idemp", "direct:desk-a", "direct:desk-b")]}
    result = _transfer_cli(tmp_path, db, req, mode="confirm", ack=True, name="idemp.json")
    assert result.exit_code == 0, result.output
    assert _json(result)["batch_id"]
    snap = {t: _rows(db, t) for t in ("facts", "decisions", "beliefs", "admin_audit")}
    result = _transfer_cli(tmp_path, db, req, mode="confirm", ack=True, name="idemp-repeat.json")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["changed"] == 0 and payload["unchanged"] == 1 and payload["batch_id"] is None
    assert {t: _rows(db, t) for t in snap} == snap
    with _db(db) as c:
        c.execute("UPDATE facts SET version = '2' WHERE id = 'f_idemp'")
    _assert_err(_transfer_cli(tmp_path, db, req, name="idemp-ver.json"), "E_ADMIN_VERSION_MISMATCH")
    _seed_fact(db, "f_cur", owner="direct:desk-b")
    req = {"transfers": [_item("fact", "f_cur", "direct:desk-x", "direct:desk-b")]}
    result = _transfer_cli(tmp_path, db, req, mode="confirm", ack=True, name="current.json")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["changed"] == 0 and payload["unchanged"] == 1 and payload["batch_id"] is None
    audit_before = len(_audit_rows(db))
    bulk = []
    for i in range(100):
        rid = f"bulk-{i:03d}"
        _seed_fact(db, rid, owner="direct:desk-a", subject=f"Bulk {i}", predicate="p", object_=f"o{i}")
        bulk.append(_item("fact", rid, "direct:desk-a", "direct:desk-b"))
    result = _transfer_cli(tmp_path, db, {"transfers": bulk}, mode="confirm", ack=True, name="bulk100.json")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["changed"] == 100 and payload["unchanged"] == 0
    assert len(_audit_rows(db)) == audit_before + 100
    assert len({r["batch_id"] for r in _audit_rows(db)[audit_before:]}) == 1
    over = bulk + [_item("fact", "bulk-100", "direct:desk-a", "direct:desk-b")]
    _assert_err(_transfer_cli(tmp_path, db, {"transfers": over}, name="bulk101.json"), "E_ADMIN_INVALID")
    _assert_err(_transfer_cli(tmp_path, db, {"transfers": []}, name="empty.json"), "E_ADMIN_INVALID")
    _seed_fact(db, "f_dry_changed", owner="direct:desk-a")
    _seed_fact(db, "f_dry_unchanged", owner="direct:desk-b")
    before = {t: _rows(db, t) for t in ("facts", "admin_audit")}
    dry = {"transfers": [
        _item("fact", "f_dry_changed", "direct:desk-a", "direct:desk-b"),
        _item("fact", "f_dry_unchanged", "direct:desk-x", "direct:desk-b"),
    ]}
    result = _transfer_cli(tmp_path, db, dry, mode="dry-run", name="dry-plan.json")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert [i["action"] for i in payload["items"]] == ["transfer", "unchanged"]
    assert payload["changed"] == 1 and payload["unchanged"] == 1 and payload["batch_id"] is None
    assert {t: _rows(db, t) for t in before} == before


def test_v7_admin_pending_conflicts_visibility_resolve_and_transfer_block(tmp_path):
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0014").returncode == 0
    root = db.parent
    _seed_fact(db, "cf1", owner=None, kind="legacy_label", subject="S", predicate="flag", object_="false")
    _seed_fact(db, "pf_a", owner="direct:desk-a", subject="S", predicate="flag", object_="true")
    _seed_fact(db, "pf_b", owner="direct:desk-b", subject="S", predicate="flag", object_="true")
    _seed_fact(db, "pf_common_owned", owner="direct:desk-a", subject="OwnedCommon", predicate="flag", object_="true")
    _seed_fact(db, "cf2", owner=None, kind="legacy_label", subject="S2", predicate="flag", object_="false")
    _seed_conflict(db, "c_open_a", common_record_id="cf1", profile_record_id="pf_a",
                   profile_owner="direct:desk-a", created_at="2026-01-01 00:00:00.000000")
    _seed_conflict(db, "c_res_b", common_record_id="cf1", profile_record_id="pf_b",
                   profile_owner="direct:desk-b", status="resolved",
                   created_at="2026-01-02 00:00:00.000000",
                   resolved_at="2026-01-03 00:00:00.000000", reason="handled")
    _seed_conflict(db, "c_open_b", common_record_id="cf2", profile_record_id="pf_b",
                   profile_owner="direct:desk-b", created_at="2026-01-04 00:00:00.000000")
    _seed_conflict(db, "c_open_common", common_record_id="pf_common_owned", profile_record_id="pf_b",
                   profile_owner="direct:desk-b", created_at="2026-01-05 00:00:00.000000")
    result = _list_cli(db, "open")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["ok"] is True and payload["command"] == "conflicts-list"
    assert payload["schema_revision"] == "0014" and payload["status"] == "open"
    assert [c["id"] for c in payload["conflicts"]] == ["c_open_a", "c_open_b", "c_open_common"]
    assert {c["profile_owner"] for c in payload["conflicts"]} == {"direct:desk-a", "direct:desk-b"}
    for conflict in payload["conflicts"]:
        assert set(conflict) == set(V5_KEYS) and len(conflict) == 14
    assert payload["conflicts"][0]["created_at"] == "2026-01-01T00:00:00+00:00"
    assert payload["conflicts"][0]["subject"] == "S" and payload["conflicts"][0]["predicate"] == "flag"
    assert payload["conflicts"][0]["common_object"] == "false"
    assert payload["conflicts"][0]["profile_object"] == "true"
    result = _list_cli(db, "all")
    assert result.exit_code == 0
    assert [c["id"] for c in _json(result)["conflicts"]] == ["c_open_a", "c_res_b", "c_open_b", "c_open_common"]
    result = _list_cli(db, "resolved")
    assert result.exit_code == 0
    resolved_list = _json(result)["conflicts"]
    assert [c["id"] for c in resolved_list] == ["c_res_b"]
    assert resolved_list[0]["resolved_at"] == "2026-01-03T00:00:00+00:00"
    assert resolved_list[0]["reason"] == "handled"
    _assert_err(_list_cli(db, "bogus"), "E_ADMIN_INVALID")
    pending_before = _rows(db, "pending_conflicts")
    memory_before = {t: _rows(db, t) for t in ("facts", "decisions", "beliefs", "receipts", "outbox_entries")}
    dir_before = _dir_snapshot(root)
    result = _resolve_cli(db, "c_open_a", mode="dry-run", actor="  bob  ", reason="  fixed  ")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["ok"] is True and payload["command"] == "conflicts-resolve"
    assert payload["mode"] == "dry-run" and payload["dry_run"] is True
    assert payload["schema_revision"] == "0014" and payload["conflict_id"] == "c_open_a"
    assert payload["action"] == "resolve" and payload["changed"] is True and payload["batch_id"] is None
    assert payload["conflict"]["status"] == "open" and payload["conflict"]["reason"] is None
    assert _rows(db, "pending_conflicts") == pending_before
    assert {t: _rows(db, t) for t in memory_before} == memory_before
    assert _audit_rows(db) == [] and _dir_snapshot(root) == dir_before
    block_req = {"transfers": [_item("fact", "pf_a", "direct:desk-a", "direct:desk-c")]}
    payload = _assert_err(
        _transfer_cli(tmp_path, db, block_req, mode="confirm", ack=True, name="block-a.json"),
        "E_ADMIN_PENDING_CONFLICT",
    )
    entry = next(e for e in payload["error"]["details"]["pending_conflicts"] if e["record_id"] == "pf_a")
    assert "c_open_a" in entry["conflict_ids"]
    common_req = {"transfers": [_item("fact", "pf_common_owned", "direct:desk-a", "direct:desk-c")]}
    payload = _assert_err(
        _transfer_cli(tmp_path, db, common_req, mode="confirm", ack=True, name="block-common.json"),
        "E_ADMIN_PENDING_CONFLICT",
    )
    entry = next(e for e in payload["error"]["details"]["pending_conflicts"]
                 if e["record_id"] == "pf_common_owned")
    assert "c_open_common" in entry["conflict_ids"]
    assert {t: _rows(db, t) for t in memory_before} == memory_before
    assert _rows(db, "pending_conflicts") == pending_before
    assert _audit_rows(db) == []
    result = _resolve_cli(db, "c_open_a", mode="confirm", actor="  bob  ", reason="  fixed  ")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["action"] == "resolve" and payload["changed"] is True
    batch_id = payload["batch_id"]
    assert UUID(batch_id)
    assert payload["conflict"]["status"] == "resolved"
    assert payload["conflict"]["reason"] == "fixed"
    assert {t: _rows(db, t) for t in memory_before} == memory_before
    after_pending = {r["id"]: r for r in _rows(db, "pending_conflicts")}
    before_pending = {r["id"]: r for r in pending_before}
    changed_row = after_pending["c_open_a"]
    old_row = before_pending["c_open_a"]
    for col in old_row:
        if col not in ("status", "resolved_at", "reason"):
            assert changed_row[col] == old_row[col]
    for rid in before_pending:
        if rid != "c_open_a":
            assert after_pending[rid] == before_pending[rid]
    rows = _audit_rows(db)
    assert len(rows) == 1
    audit = rows[0]
    assert audit["action"] == "conflict_resolve" and audit["batch_id"] == batch_id
    assert audit["actor"] == "bob" and audit["reason"] == "fixed"
    for col in ("record_type", "record_id", "old_owner", "new_owner", "old_version"):
        assert audit[col] is None
    assert audit["conflict_id"] == "c_open_a"
    assert audit["created_at"] == changed_row["resolved_at"]
    resolved_snapshot = _row(db, "pending_conflicts", "c_open_a")
    result = _resolve_cli(db, "c_open_a", mode="confirm", actor="carol", reason="again")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["action"] == "unchanged" and payload["changed"] is False
    assert payload["batch_id"] is None and payload["conflict"]["reason"] == "fixed"
    assert len(_audit_rows(db)) == 1
    assert _row(db, "pending_conflicts", "c_open_a") == resolved_snapshot
    _assert_err(_resolve_cli(db, "missing-conflict", mode="dry-run"), "E_ADMIN_CONFLICT_NOT_FOUND")
    result = _transfer_cli(tmp_path, db, block_req, mode="confirm", ack=True, name="after-resolve.json")
    assert result.exit_code == 0, result.output
    payload = _json(result)
    assert payload["changed"] == 1 and payload["batch_id"] and payload["batch_id"] != batch_id
    assert _row(db, "facts", "pf_a")["owner"] == "direct:desk-c"
    assert _row(db, "pending_conflicts", "c_open_a") == resolved_snapshot
    assert len(_audit_rows(db)) == 2
    assert {r["action"] for r in _audit_rows(db)} == {"conflict_resolve", "owner_transfer"}


def test_v7_audit_immutability_and_no_ordinary_surface(tmp_path):
    db, ini = _sub(tmp_path, "main")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_t", owner="direct:desk-a")
    _seed_fact(db, "cf", owner=None, kind="legacy_label")
    _seed_fact(db, "pf", owner="direct:desk-a")
    _seed_conflict(db, "c1", common_record_id="cf", profile_record_id="pf", profile_owner="direct:desk-a")
    result = _transfer_cli(
        tmp_path, db,
        {"transfers": [_item("fact", "f_t", "direct:desk-a", "direct:desk-b")]},
        mode="confirm", ack=True, name="node6-transfer.json",
    )
    assert result.exit_code == 0, result.output
    result = _resolve_cli(db, "c1", mode="confirm", actor="bob", reason="fixed")
    assert result.exit_code == 0, result.output
    rows_before = _audit_rows(db)
    assert len(rows_before) == 2
    for stmt in ("UPDATE admin_audit SET actor = 'x'", "DELETE FROM admin_audit"):
        with closing(sqlite3.connect(db)) as c:
            with pytest.raises(sqlite3.Error) as caught:
                c.execute(stmt)
            assert "admin_audit is append-only" in str(caught.value)
        assert _audit_rows(db) == rows_before
    clean_db, clean_ini = _sub(tmp_path, "clean")
    assert _run(clean_ini, "upgrade", "0014").returncode == 0
    _seed_fact(clean_db, "f_c", owner="direct:desk-a")
    _seed_conflict(clean_db, "c_res", common_record_id="f_c", profile_record_id="f_c",
                   profile_owner="direct:desk-a", status="resolved",
                   resolved_at="2026-01-03 00:00:00.000000", reason="done")
    assert _transfer_cli(
        tmp_path, clean_db,
        {"transfers": [_item("fact", "f_c", "direct:desk-a", "direct:desk-b")]},
        mode="dry-run", name="clean-dry.json",
    ).exit_code == 0
    _assert_err(_transfer_cli(
        tmp_path, clean_db,
        {"transfers": [_item("fact", "f_c", "direct:desk-x", "direct:desk-b")]},
        mode="dry-run", name="clean-bad.json",
    ), "E_ADMIN_OWNER_MISMATCH")
    dry_resolve = _resolve_cli(clean_db, "c_res", mode="dry-run", actor="bob", reason="again")
    assert dry_resolve.exit_code == 0 and _json(dry_resolve)["action"] == "unchanged"
    assert _resolve_cli(clean_db, "c_res", mode="confirm", actor="bob", reason="again").exit_code == 0
    assert _audit_rows(clean_db) == []
    raw = json.loads((PROD / "tests/fixtures/runtime_contracts.json").read_text(encoding="utf-8"))
    from tests.test_runtime_baseline import EXPECTED_MCP_TOOLS, expected_current_mcp_tools
    tools = expected_current_mcp_tools(raw["mcp"]["tools"])
    names = [tool["name"] for tool in tools]
    assert names == list(EXPECTED_MCP_TOOLS) and len(names) == 18
    assert not any("admin" in name for name in names)
    from memory_server.native import schema_v1
    schemas = schema_v1.tool_schemas()
    for schema in schemas:
        assert "admin" not in schema["name"]
        props = schema["parameters"]["properties"]
        assert "owner" not in props and "all_owners" not in props
    expected_hashes = {
        "storage/outbox.py": "a182ad9e4573f624d9e11a86dea71e16c677dcaff7dfa9ab07776bd37f01947b",
        "storage/repositories/fact_repo.py": "f68921356f8c4f5fe0ea657bfe18025899b2662fd4d6f11f243594959742c029",
        "storage/repositories/decision_repo.py": "0a5f182ae5ebe63bb23714df6b65b6919354fb72d48867bea386ffd0ff9ecb42",
        "storage/repositories/belief_repo.py": "ca8b7e8f37ef2106545eaa9621b5797d65e8d6a2ad77e194a7b44ed156945df3",
        "storage/dedup.py": "e5660edf003401301571fa617806bcddafb1c9789f07c29935b4d15d24e91a47",
        "src/memory_server/providers/sqlite_provider.py": "575af16c84faa93109cd1c988b3216396ff4b7cd97cff0ad79545306fbd41602",  # noqa: E501
        "src/memory_server/application/remote_beliefs.py": "6d6bf8bd49a422a343bf3eb0d2ffaed305f8c09fcf9f16b41491796ae4047e9f",  # noqa: E501
        "tests/test_v2c_owner_retrieval.py": "d46fa578b017b4148d99fdd3e5df5cf387a70cc99f1721bb0ac6685ea9665858",
        "tests/fixtures/runtime_contracts.json": "2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b",
        "contracts/route.schema.json": "7e62706eb2030dd3a5cf20d4c89b905c41af50e91abc2c9e08caa4a2b3587508",
        "contracts/semantic_search.schema.json": "c4df8d441a48acc0549e5818b6fe4fa54a69a31d0ef3ac8dbe8913d7adf2f5fc",
        "contracts/graph_search.schema.json": "afded7a8b6513e9f916d9074d181aa863153985f6e1986fdacdec0dad9ffef86",
    }
    for rel, expected in expected_hashes.items():
        assert hashlib.sha256((PROD / rel).read_bytes()).hexdigest() == expected, rel
    admin_src = {
        p.relative_to(PROD).as_posix()
        for p in (PROD / "src/memory_server").rglob("*admin*.py")
    }
    assert admin_src == {
        "src/memory_server/admin_cli.py",
        "src/memory_server/application/admin_service.py",
    }
    admin_storage = {
        p.relative_to(PROD).as_posix()
        for p in (PROD / "storage").rglob("*admin*.py")
    }
    assert admin_storage == {
        "storage/models/admin_audit.py",
        "storage/repositories/admin_repo.py",
    }
    assert not any((PROD / "src/memory_server/transports").rglob("*admin*"))


def test_v7_admin_local_path_guards_refuse_without_mutation(tmp_path):
    req = {"transfers": [_item("fact", "f_guard", "direct:desk-a", "direct:desk-b")]}

    def invoke(db_arg, root_arg, request_arg):
        return _run_cli([
            "admin", "owner-transfer", "--db", str(db_arg), "--data-root", str(root_arg),
            "--request", str(request_arg), "--actor", "alice", "--reason", "cleanup",
            "--confirm", "--acknowledge-projection-rebuild",
        ])

    def assert_refused(result, db, root, files_before, facts_before, reason=None):
        payload = _assert_err(result, "E_ADMIN_INVALID")
        assert payload["error"]["details"] == ({} if reason is None else {"reason": reason})
        assert _rows(db, "facts") == facts_before
        assert _audit_rows(db) == []
        assert _dir_snapshot(root) == files_before

    db, ini = _sub(tmp_path, "guard-outside-db")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_guard", owner="direct:desk-a")
    root = db.parent
    other_root = tmp_path / "guard-outside-root"
    other_root.mkdir()
    request = tmp_path / "guard-outside.json"
    request.write_text(json.dumps(req), encoding="utf-8")
    files_before, facts_before = _dir_snapshot(root), _rows(db, "facts")
    assert_refused(invoke(db, other_root, request), db, root, files_before, facts_before)
    assert list(other_root.iterdir()) == []

    real_db, real_ini = _sub(tmp_path, "guard-symlink-root-db")
    assert _run(real_ini, "upgrade", "0014").returncode == 0
    _seed_fact(real_db, "f_guard", owner="direct:desk-a")
    real_root = real_db.parent
    link_root = tmp_path / "guard-symlink-root"
    link_root.symlink_to(real_root, target_is_directory=True)
    request = tmp_path / "guard-symlink-root.json"
    request.write_text(json.dumps(req), encoding="utf-8")
    files_before, facts_before = _dir_snapshot(real_root), _rows(real_db, "facts")
    assert_refused(
        invoke(link_root / "memory.db", link_root, request),
        real_db, real_root, files_before, facts_before, "E_PATH_SYMLINK_PARENT",
    )
    assert link_root.is_symlink() and link_root.resolve() == real_root.resolve()

    db, ini = _sub(tmp_path, "guard-symlink-db-db")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_guard", owner="direct:desk-a")
    root = db.parent
    alias = root / "alias.db"
    alias.symlink_to(db)
    request = tmp_path / "guard-symlink-db.json"
    request.write_text(json.dumps(req), encoding="utf-8")
    files_before, facts_before = _dir_snapshot(root), _rows(db, "facts")
    assert_refused(
        invoke(alias, root, request),
        db, root, files_before, facts_before, "E_PATH_SYMLINK_FINAL",
    )
    assert alias.is_symlink() and alias.resolve() == db.resolve()

    db, ini = _sub(tmp_path, "guard-symlink-request-db")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_guard", owner="direct:desk-a")
    root = db.parent
    real_request = tmp_path / "guard-symlink-request-real.json"
    real_request.write_text(json.dumps(req), encoding="utf-8")
    link_request = tmp_path / "guard-symlink-request-link.json"
    link_request.symlink_to(real_request)
    files_before, facts_before = _dir_snapshot(root), _rows(db, "facts")
    assert_refused(
        invoke(db, root, link_request),
        db, root, files_before, facts_before, "E_PATH_SYMLINK_FINAL",
    )
    assert link_request.is_symlink() and link_request.resolve() == real_request.resolve()

    db, ini = _sub(tmp_path, "guard-hardlink-db-db")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_guard", owner="direct:desk-a")
    root = db.parent
    hard = root / "hard.db"
    hard.hardlink_to(db)
    request = tmp_path / "guard-hardlink-db.json"
    request.write_text(json.dumps(req), encoding="utf-8")
    files_before, facts_before = _dir_snapshot(root), _rows(db, "facts")
    assert_refused(
        invoke(hard, root, request),
        db, root, files_before, facts_before, "E_ARTIFACT_IDENTITY_CHANGED",
    )
    assert hard.samefile(db) and db.stat().st_nlink == 2 and hard.stat().st_nlink == 2


def test_v7_admin_sidecar_refusals_keep_sidecar_and_db_unchanged(tmp_path):
    for suffix in ("-wal", "-journal"):
        db, ini = _sub(tmp_path, f"guard-sidecar{suffix}")
        assert _run(ini, "upgrade", "0014").returncode == 0
        _seed_fact(db, "f_sidecar", owner="direct:desk-a")
        root = db.parent
        facts_before = _rows(db, "facts")
        audit_before = _audit_rows(db)
        sidecar = Path(str(db) + suffix)
        sidecar.write_bytes(b"intentional sidecar fixture")
        files_before = _dir_snapshot(root)
        req = {"transfers": [_item("fact", "f_sidecar", "direct:desk-a", "direct:desk-b")]}
        result = _transfer_cli(
            tmp_path, db, req, mode="confirm", ack=True, name=f"guard-sidecar{suffix}.json",
        )
        _assert_err(result, "E_ADMIN_LOCKED")
        with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro&immutable=1", uri=True)) as c:
            c.row_factory = sqlite3.Row
            facts_after = [dict(r) for r in c.execute("SELECT * FROM facts ORDER BY id")]
            audit_after = [dict(r) for r in c.execute("SELECT * FROM admin_audit ORDER BY id")]
        assert facts_after == facts_before
        assert audit_after == audit_before == []
        assert sidecar.exists() and sidecar.read_bytes() == b"intentional sidecar fixture"
        assert _dir_snapshot(root) == files_before


def test_v7_admin_tampered_audit_schema_refused_before_mutation(tmp_path):
    db, ini = _sub(tmp_path, "guard-tampered-table")
    assert _run(ini, "upgrade", "0014").returncode == 0
    _seed_fact(db, "f_tamp_table", owner="direct:desk-a")
    with _db(db) as c:
        c.execute("DROP TABLE admin_audit")
        c.execute("CREATE TABLE admin_audit (id TEXT PRIMARY KEY)")
    root = db.parent
    facts_before = _rows(db, "facts")
    audit_before = _rows(db, "admin_audit")
    shape_before = _audit_shape(db)
    files_before = _dir_snapshot(root)
    req = {"transfers": [_item("fact", "f_tamp_table", "direct:desk-a", "direct:desk-b")]}
    result = _transfer_cli(
        tmp_path, db, req, mode="confirm", ack=True, name="guard-tampered-table.json",
    )
    _assert_err(result, "E_ADMIN_SCHEMA")
    assert _version(db) == ["0014"]
    assert _rows(db, "facts") == facts_before
    assert _rows(db, "admin_audit") == audit_before == []
    assert _audit_shape(db) == shape_before
    assert _dir_snapshot(root) == files_before

    tdb, tini = _sub(tmp_path, "guard-tampered-trigger")
    assert _run(tini, "upgrade", "0014").returncode == 0
    _seed_fact(tdb, "f_tamp_trigger", owner="direct:desk-a")
    with _db(tdb) as c:
        c.execute("DROP TRIGGER admin_audit_no_update")
        c.execute(
            "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit "
            "BEGIN SELECT 1; END"
        )
    troot = tdb.parent
    tfacts_before = _rows(tdb, "facts")
    taudit_before = _audit_rows(tdb)
    tshape_before = _audit_shape(tdb)
    tfiles_before = _dir_snapshot(troot)
    treq = {"transfers": [_item("fact", "f_tamp_trigger", "direct:desk-a", "direct:desk-b")]}
    result = _transfer_cli(
        tmp_path, tdb, treq, mode="confirm", ack=True, name="guard-tampered-trigger.json",
    )
    _assert_err(result, "E_ADMIN_SCHEMA")
    assert _version(tdb) == ["0014"]
    assert _rows(tdb, "facts") == tfacts_before
    assert _audit_rows(tdb) == taudit_before == []
    assert _audit_shape(tdb) == tshape_before
    assert _dir_snapshot(troot) == tfiles_before
