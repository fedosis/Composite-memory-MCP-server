"""Install the durable pending_conflicts table for owner fact conflicts."""

from __future__ import annotations

from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None

_TABLE = "pending_conflicts"
_TABLE_DDL = {
    "pending_conflicts": (
        "CREATE TABLE pending_conflicts (\n"
        "\tid TEXT NOT NULL, \n"
        "\tkind TEXT NOT NULL, \n"
        "\tcommon_record_id TEXT NOT NULL, \n"
        "\tprofile_record_id TEXT NOT NULL, \n"
        "\tprofile_owner TEXT NOT NULL, \n"
        "\trule TEXT NOT NULL, \n"
        "\tstatus TEXT NOT NULL CHECK (status IN ('open','resolved')), \n"
        "\tcreated_at DATETIME NOT NULL, \n"
        "\tresolved_at DATETIME, \n"
        "\treason TEXT, \n"
        "\tPRIMARY KEY (id)\n"
        ")"
    ),
}
_INDEX_DDL = {
    "uq_pending_conflicts_pair_rule": (
        "CREATE UNIQUE INDEX uq_pending_conflicts_pair_rule "
        "ON pending_conflicts (kind, common_record_id, profile_record_id, rule)"
    ),
    "ix_pending_conflicts_profile_owner_status": (
        "CREATE INDEX ix_pending_conflicts_profile_owner_status "
        "ON pending_conflicts (profile_owner, status)"
    ),
}
_INDEX_ORDER = (
    "uq_pending_conflicts_pair_rule",
    "ix_pending_conflicts_profile_owner_status",
)
_TABLE_INDEXES = {
    "pending_conflicts": {
        "sqlite_autoindex_pending_conflicts_1",
        "uq_pending_conflicts_pair_rule",
        "ix_pending_conflicts_profile_owner_status",
    },
}
_COLUMNS = {
    "pending_conflicts": (
        ("id", "TEXT", 1, 1),
        ("kind", "TEXT", 1, 0),
        ("common_record_id", "TEXT", 1, 0),
        ("profile_record_id", "TEXT", 1, 0),
        ("profile_owner", "TEXT", 1, 0),
        ("rule", "TEXT", 1, 0),
        ("status", "TEXT", 1, 0),
        ("created_at", "DATETIME", 1, 0),
        ("resolved_at", "DATETIME", 0, 0),
        ("reason", "TEXT", 0, 0),
    ),
}


def _norm_sql(sql: str) -> str:
    return " ".join(sql.split())


def _begin(conn) -> None:
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _table_sql(conn, name: str) -> str:
    return conn.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).scalar_one()


def _table_exists(conn, name: str) -> bool:
    return (
        conn.exec_driver_sql(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).scalar_one()
        > 0
    )


def _require_facts(conn) -> None:
    if not _table_exists(conn, "facts"):
        raise RuntimeError("0012 requires facts table")


def _shape_ok(conn, name: str) -> bool:
    if not _table_exists(conn, name) or _norm_sql(_table_sql(conn, name)) != _norm_sql(
        _TABLE_DDL[name]
    ):
        return False
    indexes = {str(r[1]) for r in conn.exec_driver_sql(f"PRAGMA index_list('{name}')").fetchall()}
    if sorted(indexes) != sorted(_TABLE_INDEXES[name]):
        return False
    for index_name in _TABLE_INDEXES[name]:
        if index_name.startswith("sqlite_autoindex_"):
            continue
        sql = conn.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (index_name,)
        ).scalar_one_or_none()
        if sql is None or _norm_sql(sql) != _norm_sql(_INDEX_DDL[index_name]):
            return False
    columns = [
        (str(r[1]), str(r[2]), int(r[3]), int(r[5]))
        for r in conn.exec_driver_sql(f"PRAGMA table_xinfo('{name}')").fetchall()
    ]
    return columns == list(_COLUMNS[name])


def upgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_facts(conn)
    if not _table_exists(conn, _TABLE):
        conn.exec_driver_sql(_TABLE_DDL[_TABLE])
        for index_name in _INDEX_ORDER:
            conn.exec_driver_sql(_INDEX_DDL[index_name])
    elif not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 incompatible pending conflict schema")
    if not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 failed to install pending conflict schema")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    if not _table_exists(conn, _TABLE) or not _shape_ok(conn, _TABLE):
        raise RuntimeError("0012 incompatible pending conflict schema")
    conn.exec_driver_sql(f"DROP TABLE {_TABLE}")
    if _table_exists(conn, _TABLE):
        raise RuntimeError("0012 downgrade did not remove pending conflict table")
