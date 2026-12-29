"""Classify historical creators and add internal ownership columns."""

import re

from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None

_TABLES = ("facts", "decisions", "beliefs")
_CHECK = "CHECK (creator_kind IN ('unclassified','legacy_label','known_identity'))"
_KIND = f"creator_kind TEXT NOT NULL DEFAULT 'unclassified' {_CHECK}"
_TOKEN = re.compile(r"--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|`[^`]*`|\[[^\]]*\]|\w+|[^\s]", re.S)


def _tokens(sql):
    return [t if t.startswith("'") else t.lower() for t in _TOKEN.findall(sql)
            if not t.startswith(("--", "/*"))]


def _definitions(sql):
    # Split the outer CREATE TABLE list, not the commas in types, checks or literals.
    depth = 0
    definition = []
    for token in _tokens(sql):
        if depth == 1 and token in (",", ")"):
            yield definition
            definition = []
        elif depth >= 1:
            definition.append(token)
        depth += (token == "(") - (token == ")")


def _begin(conn):
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _needs_columns(conn, table):
    columns = {r[1].lower(): tuple(r[2:]) for r in conn.exec_driver_sql(f"PRAGMA table_xinfo({table})")}
    if "creator" not in columns:
        raise RuntimeError(f"0008 requires a creator column: {table}")
    if "owner" not in columns and "creator_kind" not in columns:
        return True
    sql = conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).scalar_one()
    definitions = {d[0].strip('"`[]'): d[1:] for d in _definitions(sql) if d}
    if (
        columns.get("owner") != ("TEXT", 0, None, 0, 0)
        or columns.get("creator_kind") != ("TEXT", 1, "'unclassified'", 0, 0)
        or definitions.get("owner") not in (['text'], ['text', 'null'])
        or definitions.get("creator_kind") not in (
            _tokens(_KIND)[1:],
            _tokens(f"TEXT DEFAULT 'unclassified' NOT NULL {_CHECK}"),
        )
    ):
        raise RuntimeError(f"0008 ownership columns have a conflicting definition: {table}")
    if conn.exec_driver_sql(
        f"SELECT 1 FROM {table} WHERE owner IS NOT NULL OR creator_kind <> 'unclassified' LIMIT 1"
    ).first():
        raise RuntimeError(f"0008 ownership columns already claim classification: {table}")
    return False


def upgrade():
    conn = op.get_bind()
    _begin(conn)
    missing = [table for table in _TABLES if _needs_columns(conn, table)]
    for table in missing:
        conn.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN owner TEXT")
        conn.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {_KIND}")
    for table in _TABLES:
        conn.exec_driver_sql(
            f"UPDATE {table} SET creator_kind = 'legacy_label' "
            "WHERE creator_kind = 'unclassified' AND owner IS NULL"
        )


def downgrade():
    conn = op.get_bind()
    _begin(conn)
    for table in _TABLES:
        if conn.exec_driver_sql(
            f"SELECT 1 FROM {table} WHERE creator_kind = 'known_identity' LIMIT 1"
        ).first():
            raise RuntimeError(f"0008 cannot downgrade after identified writes: {table}")
    for table in reversed(_TABLES):
        conn.exec_driver_sql(f"ALTER TABLE {table} DROP COLUMN creator_kind")
        conn.exec_driver_sql(f"ALTER TABLE {table} DROP COLUMN owner")
