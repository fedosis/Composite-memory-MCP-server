"""Partition active decision dedup uniqueness by owner."""

from __future__ import annotations

import re
from typing import Any

from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None

_ACTIVE_WHERE = "lifecycle_state IN ('candidate', 'validated', 'active')"
_COMMON_WHERE = f"{_ACTIVE_WHERE} AND owner IS NULL"
_OWNER_WHERE = f"{_ACTIVE_WHERE} AND owner IS NOT NULL"
_NEW_SHAPE: dict[str, tuple[bool, tuple[str, ...], str | None]] = {
    "uq_decisions_context_dedup_active": (True, ("context", "dedup_key"), "owner IS NULL"),
    "uq_decisions_owner_context_dedup_active": (
        True,
        ("owner", "context", "dedup_key"),
        "owner IS NOT NULL",
    ),
}
_OLD_SHAPE: dict[str, tuple[bool, tuple[str, ...], str | None]] = {
    "uq_decisions_context_dedup_active": (True, ("context", "dedup_key"), None),
}
_WHERE_RE = r"lifecycle_state\s+IN\s*\(\s*'candidate'\s*,\s*'validated'\s*,\s*'active'\s*\)"


def _begin(conn) -> None:
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _require_columns(conn) -> None:
    columns = {str(row[1]) for row in conn.exec_driver_sql("PRAGMA table_xinfo('decisions')")}
    missing = sorted({"dedup_key", "owner", "lifecycle_state"} - columns)
    if missing:
        raise RuntimeError("0010 requires decisions columns: " + ", ".join(missing))


def _index_sql(conn, name: str) -> str | None:
    return conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'decisions' AND name = ?",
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
        rf"CREATE\s+{unique_sql}INDEX\s+{re.escape(name)}\s+ON\s+decisions\s*\(\s*{columns_sql}\s*\)\s+"
        rf"WHERE\s+{_WHERE_RE}{suffix}",
        flags=re.IGNORECASE,
    )
    return pattern.fullmatch(text) is not None


def _index_state(conn) -> dict[str, tuple[int, str, int]]:
    return {
        str(row[1]): (int(row[2]), str(row[3]), int(row[4]))
        for row in conn.exec_driver_sql("PRAGMA index_list('decisions')")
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
        if item is None or item != (int(unique), "c", 1):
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
    if not _shape_ok(
        conn, _OLD_SHAPE, other_names_absent=("uq_decisions_owner_context_dedup_active",)
    ):
        raise RuntimeError("0010 incompatible decision indexes")
    conn.exec_driver_sql("DROP INDEX uq_decisions_context_dedup_active")
    conn.exec_driver_sql(
        f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) "
        f"WHERE {_COMMON_WHERE}"
    )
    conn.exec_driver_sql(
        "CREATE UNIQUE INDEX uq_decisions_owner_context_dedup_active ON decisions "
        f"(owner, context, dedup_key) WHERE {_OWNER_WHERE}"
    )
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0010 failed to install the owner-partitioned decision indexes")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_columns(conn)
    if not _shape_ok(conn, _NEW_SHAPE, other_names_absent=()):
        raise RuntimeError("0010 incompatible decision indexes")
    collision = conn.exec_driver_sql(
        f"SELECT context, dedup_key FROM decisions WHERE {_ACTIVE_WHERE} "
        "GROUP BY context, dedup_key HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if collision is not None:
        raise RuntimeError("0010 cannot downgrade: active decision dedup_key collision across owners")
    conn.exec_driver_sql("DROP INDEX uq_decisions_context_dedup_active")
    conn.exec_driver_sql(
        f"CREATE UNIQUE INDEX uq_decisions_context_dedup_active ON decisions (context, dedup_key) "
        f"WHERE {_ACTIVE_WHERE}"
    )
    conn.exec_driver_sql("DROP INDEX uq_decisions_owner_context_dedup_active")
    if not _shape_ok(
        conn, _OLD_SHAPE, other_names_absent=("uq_decisions_owner_context_dedup_active",)
    ):
        raise RuntimeError("0010 downgrade did not restore the 0009 decision index")
