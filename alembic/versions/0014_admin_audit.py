"""Install the append-only admin_audit table for local administrative operations."""

from __future__ import annotations

from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None

_TABLE = "admin_audit"
_TABLE_DDL = {
    "admin_audit": (
        "CREATE TABLE admin_audit (\n"
        "\tid TEXT NOT NULL, \n"
        "\tbatch_id TEXT NOT NULL, \n"
        "\tcreated_at DATETIME NOT NULL, \n"
        "\taction TEXT NOT NULL, \n"
        "\tactor TEXT NOT NULL, \n"
        "\treason TEXT NOT NULL, \n"
        "\trecord_type TEXT, \n"
        "\trecord_id TEXT, \n"
        "\told_owner TEXT, \n"
        "\tnew_owner TEXT, \n"
        "\told_version TEXT, \n"
        "\tconflict_id TEXT, \n"
        "\tPRIMARY KEY (id), \n"
        "\tCONSTRAINT ck_admin_audit_action CHECK (action IN ('owner_transfer','conflict_resolve')), \n"
        "\tCONSTRAINT ck_admin_audit_shape CHECK ((action = 'owner_transfer' AND record_type IN ('fact','decision','belief') AND record_id IS NOT NULL AND old_owner IS NOT NULL AND new_owner IS NOT NULL AND old_version IS NOT NULL AND conflict_id IS NULL) OR (action = 'conflict_resolve' AND record_type IS NULL AND record_id IS NULL AND old_owner IS NULL AND new_owner IS NULL AND old_version IS NULL AND conflict_id IS NOT NULL)), \n"  # noqa: E501
        "\tCONSTRAINT ck_admin_audit_record_type CHECK (record_type IS NULL OR record_type IN ('fact','decision','belief')), \n"  # noqa: E501
        "\tCONSTRAINT ck_admin_audit_actor CHECK (length(actor) BETWEEN 1 AND 128), \n"
        "\tCONSTRAINT ck_admin_audit_reason CHECK (length(reason) BETWEEN 1 AND 1024)\n"
        ")"
    ),
}
_INDEX_DDL = {
    "ix_admin_audit_record": "CREATE INDEX ix_admin_audit_record ON admin_audit (record_type, record_id)",
    "ix_admin_audit_conflict": "CREATE INDEX ix_admin_audit_conflict ON admin_audit (conflict_id)",
}
_INDEX_ORDER = ("ix_admin_audit_record", "ix_admin_audit_conflict")
_TRIGGER_DDL = {
    "admin_audit_no_update": "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",  # noqa: E501
    "admin_audit_no_delete": "CREATE TRIGGER admin_audit_no_delete BEFORE DELETE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",  # noqa: E501
}
_TRIGGER_ORDER = ("admin_audit_no_update", "admin_audit_no_delete")
_COLUMNS = {
    "admin_audit": (
        ("id", "TEXT", 1, 1),
        ("batch_id", "TEXT", 1, 0),
        ("created_at", "DATETIME", 1, 0),
        ("action", "TEXT", 1, 0),
        ("actor", "TEXT", 1, 0),
        ("reason", "TEXT", 1, 0),
        ("record_type", "TEXT", 0, 0),
        ("record_id", "TEXT", 0, 0),
        ("old_owner", "TEXT", 0, 0),
        ("new_owner", "TEXT", 0, 0),
        ("old_version", "TEXT", 0, 0),
        ("conflict_id", "TEXT", 0, 0),
    )
}
_TABLE_INDEXES = {
    "admin_audit": {
        "sqlite_autoindex_admin_audit_1",
        "ix_admin_audit_record",
        "ix_admin_audit_conflict",
    }
}
_TABLE_TRIGGERS = set(_TRIGGER_DDL)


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


def _require_tables(conn) -> None:
    for table in ("facts", "decisions", "beliefs", "pending_conflicts"):
        if not _table_exists(conn, table):
            raise RuntimeError(f"0014 requires {table} table")


def _shape_ok(conn) -> bool:
    if not _table_exists(conn, _TABLE) or _norm_sql(_table_sql(conn, _TABLE)) != _norm_sql(
        _TABLE_DDL[_TABLE]
    ):
        return False
    if conn.exec_driver_sql("PRAGMA foreign_key_list('admin_audit')").fetchall():
        return False
    index_names = {
        str(r[1]) for r in conn.exec_driver_sql("PRAGMA index_list('admin_audit')").fetchall()
    }
    if index_names != _TABLE_INDEXES["admin_audit"]:
        return False
    for index_name in _TABLE_INDEXES["admin_audit"]:
        if index_name.startswith("sqlite_autoindex_"):
            continue
        sql = conn.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (index_name,)
        ).scalar_one_or_none()
        if sql is None or _norm_sql(sql) != _norm_sql(_INDEX_DDL[index_name]):
            return False
    columns = [
        (str(r[1]), str(r[2]), int(r[3]), int(r[5]))
        for r in conn.exec_driver_sql("PRAGMA table_xinfo('admin_audit')").fetchall()
    ]
    if columns != list(_COLUMNS["admin_audit"]):
        return False
    triggers = {
        str(r[0]): str(r[1] or "")
        for r in conn.exec_driver_sql(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name='admin_audit'"
        ).fetchall()
    }
    if set(triggers) != _TABLE_TRIGGERS:
        return False
    return all(
        _norm_sql(triggers[name]) == _norm_sql(_TRIGGER_DDL[name]) for name in _TABLE_TRIGGERS
    )


def upgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_tables(conn)
    if not _table_exists(conn, _TABLE):
        conn.exec_driver_sql(_TABLE_DDL[_TABLE])
        for index_name in _INDEX_ORDER:
            conn.exec_driver_sql(_INDEX_DDL[index_name])
        for trigger_name in _TRIGGER_ORDER:
            conn.exec_driver_sql(_TRIGGER_DDL[trigger_name])
    elif not _shape_ok(conn):
        raise RuntimeError("0014 incompatible admin audit schema")
    if not _shape_ok(conn):
        raise RuntimeError("0014 failed to install admin audit schema")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    if not _table_exists(conn, _TABLE) or not _shape_ok(conn):
        raise RuntimeError("0014 incompatible admin audit schema")
    if conn.exec_driver_sql("SELECT 1 FROM admin_audit LIMIT 1").first() is not None:
        raise RuntimeError("0014 cannot downgrade with existing admin audit rows")
    for trigger_name in reversed(_TRIGGER_ORDER):
        conn.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
    conn.exec_driver_sql("DROP TABLE admin_audit")
    if _table_exists(conn, _TABLE):
        raise RuntimeError("0014 downgrade did not remove admin audit table")
