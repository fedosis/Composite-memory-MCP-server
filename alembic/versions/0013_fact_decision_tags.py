"""Install fact_tags and decision_tags membership tables for canonical tags."""

from __future__ import annotations

from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None

_TABLE_DDL = {
    "fact_tags": "CREATE TABLE fact_tags (\n\tfact_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (fact_id, tag_id), \n\tFOREIGN KEY(fact_id) REFERENCES facts (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",  # noqa: E501
    "decision_tags": "CREATE TABLE decision_tags (\n\tdecision_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (decision_id, tag_id), \n\tFOREIGN KEY(decision_id) REFERENCES decisions (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",  # noqa: E501
}
_INDEX_DDL = {
    "ix_fact_tags_tag_id_fact_id": "CREATE INDEX ix_fact_tags_tag_id_fact_id ON fact_tags (tag_id, fact_id)",
    "ix_decision_tags_tag_id_decision_id": "CREATE INDEX ix_decision_tags_tag_id_decision_id ON decision_tags (tag_id, decision_id)",  # noqa: E501
}
_INDEX_ORDER = ("ix_fact_tags_tag_id_fact_id", "ix_decision_tags_tag_id_decision_id")
_TAG_TABLES = ("fact_tags", "decision_tags")
_TABLE_INDEXES = {
    "fact_tags": {"sqlite_autoindex_fact_tags_1", "ix_fact_tags_tag_id_fact_id"},
    "decision_tags": {"sqlite_autoindex_decision_tags_1", "ix_decision_tags_tag_id_decision_id"},
}
_COLUMNS = {
    "fact_tags": (("fact_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
    "decision_tags": (("decision_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
}
_FOREIGN_KEYS = {
    "fact_tags": {("facts", "fact_id", "id"), ("tags", "tag_id", "id")},
    "decision_tags": {("decisions", "decision_id", "id"), ("tags", "tag_id", "id")},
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


def _require_tables(conn) -> None:
    for table in ("facts", "decisions", "tags"):
        if not _table_exists(conn, table):
            raise RuntimeError(f"0013 requires {table} table")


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


def _all_shape_ok(conn) -> bool:
    return all(_shape_ok(conn, name) for name in _TAG_TABLES)


def _foreign_keys_ok(conn) -> bool:
    for name in _TAG_TABLES:
        rows = conn.exec_driver_sql(f"PRAGMA foreign_key_list('{name}')").fetchall()
        found = {(str(row[2]), str(row[3]), str(row[4])) for row in rows}
        if found != _FOREIGN_KEYS[name]:
            return False
    return True


def upgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    _require_tables(conn)
    present = {table for table in _TAG_TABLES if _table_exists(conn, table)}
    if not present:
        for table in _TAG_TABLES:
            conn.exec_driver_sql(_TABLE_DDL[table])
        for index_name in _INDEX_ORDER:
            conn.exec_driver_sql(_INDEX_DDL[index_name])
    elif present != set(_TAG_TABLES):
        raise RuntimeError("0013 incompatible fact decision tag schema")
    elif not _all_shape_ok(conn) or not _foreign_keys_ok(conn):
        raise RuntimeError("0013 incompatible fact decision tag schema")
    if not _all_shape_ok(conn) or not _foreign_keys_ok(conn):
        raise RuntimeError("0013 failed to install fact decision tag schema")


def downgrade() -> None:
    conn = op.get_bind()
    _begin(conn)
    if (
        not all(_table_exists(conn, table) for table in _TAG_TABLES)
        or not _all_shape_ok(conn)
        or not _foreign_keys_ok(conn)
    ):
        raise RuntimeError("0013 incompatible fact decision tag schema")
    conn.exec_driver_sql("DROP " + "TABLE decision_tags")
    conn.exec_driver_sql("DROP " + "TABLE fact_tags")
    if any(_table_exists(conn, table) for table in _TAG_TABLES):
        raise RuntimeError("0013 downgrade did not remove fact decision tag tables")
