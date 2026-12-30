"""Partition active fact dedup uniqueness by owner."""

from __future__ import annotations

import re
from typing import Any

from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None

_ACTIVE_WHERE = "lifecycle_state IN ('candidate', 'validated', 'active')"
_COMMON_WHERE = f"{_ACTIVE_WHERE} AND owner IS NULL"
_OWNER_WHERE = f"{_ACTIVE_WHERE} AND owner IS NOT NULL"
_NEW_SHAPE: dict[str, tuple[bool, tuple[str, ...], str | None]] = {
    "uq_facts_spo_active": (False, ("dedup_key",), None),
    "uq_facts_spo_common_active": (True, ("dedup_key",), "owner IS NULL"),
    "uq_facts_owner_spo_active": (True, ("owner", "dedup_key"), "owner IS NOT NULL"),
}
_OLD_SHAPE: dict[str, tuple[bool, tuple[str, ...], str | None]] = {
    "uq_facts_spo_active": (True, ("dedup_key",), None),
}
_WHERE_RE = r"lifecycle_state\s+IN\s*\(\s*'candidate'\s*,\s*'validated'\s*,\s*'active'\s*\)"


def _begin(conn) -> None:
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _require_columns(conn) -> None:
    columns = {str(row[1]) for row in conn.exec_driver_sql("PRAGMA table_xinfo('facts')")}
    missing = sorted({"dedup_key", "owner", "lifecycle_state"} - columns)
    if missing:
        raise RuntimeError("0009 requires facts columns: " + ", ".join(missing))


def _index_sql(conn, name: str) -> str | None:
    return conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'facts' AND name = ?",
        (name,),
    ).scalar_one_or_none()


def _ddl_matches(
    sql: str | None,
    name: str,
    unique: bool,
    columns: tuple[str, ...],
    owner_predicate: str | None,
) -> bool:
    if not sql:
        return False
    text = sql.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    unique_sql = r"UNIQUE\s+" if unique else ""
    columns_sql = r"\s*,\s*".join(re.escape(column) for column in columns)
    suffix = rf"\s+AND\s+{re.escape(owner_predicate)}" if owner_predicate else ""
    pattern = re.compile(
        rf"CREATE\s+{unique_sql}INDEX\s+{re.escape(name)}\s+ON\s+facts\s*\(\s*{columns_sql}\s*\)\s+"
        rf"WHERE\s+{_WHERE_RE}{suffix}",
        flags=re.IGNORECASE,
    )
    return pattern.fullmatch(text) is not None


def _index_state(conn) -> dict[str, tuple[int, str, int]]:
    return {
        str(row[1]): (int(row[2]), str(row[3]), int(row[4]))
        for row in conn.exec_driver_sql("PRAGMA index_list('facts')")
    }


def _key_columns(conn, name: str) -> list[tuple[str, int, str]]:
    return [
        (str(row[2]), int(row[3]), str(row[4]))
        for row in conn.exec_driver_sql(f"PRAGMA index_xinfo('{name}')")
        if int(row[5]) == 1
    ]


def _shape_ok(
    conn,
    shape: dict[str, tuple[bool, tuple[str, ...], str | None]],
    *,
    other_names_absent: tuple[str, ...],
) -> bool:
    state: dict[str, Any] = _index_state(conn)
    for name in other_names_absent:
        if name in state:
            return False
    for name, (unique, columns, owner_predicate) in shape.items():
        item = state.get(name)
        if item is None or item[0] != int(unique) or item[1] != "c" or item[2] != 1:
            return False
        if not _ddl_matches(_index_sql(conn, name), name, unique, columns, owner_predicate):
            return False
        if _key_columns(conn, name) != [(column, 0, "BINARY") for column in columns]:
            return False
    return True


def upgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_columns(conn)
    if _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        return
    if not _shape_ok(conn, _OLD_SHAPE, other_names_absent=("uq_facts_spo_common_active", "uq_facts_owner_spo_active")):
        raise RuntimeError("0009 incompatible fact indexes")
    conn.exec_driver_sql(
        f"CREATE UNIQUE INDEX uq_facts_spo_common_active ON facts (dedup_key) WHERE {_COMMON_WHERE}"
    )
    conn.exec_driver_sql(
        f"CREATE UNIQUE INDEX uq_facts_owner_spo_active ON facts (owner, dedup_key) WHERE {_OWNER_WHERE}"
    )
    conn.exec_driver_sql("DROP INDEX uq_facts_spo_active")
    conn.exec_driver_sql(f"CREATE INDEX uq_facts_spo_active ON facts (dedup_key) WHERE {_ACTIVE_WHERE}")
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0009 failed to install the owner-partitioned fact indexes")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_columns(conn)
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0009 incompatible fact indexes")
    collision = conn.exec_driver_sql(
        f"SELECT dedup_key FROM facts WHERE {_ACTIVE_WHERE} GROUP BY dedup_key HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if collision is not None:
        raise RuntimeError("0009 cannot downgrade: active dedup_key collision across owners")
    conn.exec_driver_sql("DROP INDEX uq_facts_spo_active")
    conn.exec_driver_sql(f"CREATE UNIQUE INDEX uq_facts_spo_active ON facts (dedup_key) WHERE {_ACTIVE_WHERE}")
    conn.exec_driver_sql("DROP INDEX uq_facts_owner_spo_active")
    conn.exec_driver_sql("DROP INDEX uq_facts_spo_common_active")
    if not _shape_ok(conn, _OLD_SHAPE, other_names_absent=("uq_facts_spo_common_active", "uq_facts_owner_spo_active")):
        raise RuntimeError("0009 downgrade did not restore the 0008 fact index")
