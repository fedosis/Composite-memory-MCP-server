"""Install canonical tag registry tables and backfill legacy belief tags."""

from __future__ import annotations

import json
import unicodedata
import uuid
from datetime import datetime, timezone

from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None

_TABLE_DDL = {
    "tags": "CREATE TABLE tags (\n\tid TEXT NOT NULL, \n\tcanonical_name TEXT NOT NULL, \n\tnormalized_name TEXT NOT NULL, \n\tcreated_at DATETIME NOT NULL, \n\tupdated_at DATETIME NOT NULL, \n\tPRIMARY KEY (id), \n\tUNIQUE (canonical_name)\n)",  # noqa: E501
    "tag_aliases": "CREATE TABLE tag_aliases (\n\ttag_id TEXT NOT NULL, \n\talias TEXT NOT NULL, \n\tnormalized_alias TEXT NOT NULL, \n\tcreated_at DATETIME NOT NULL, \n\tPRIMARY KEY (tag_id, alias), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",  # noqa: E501
    "belief_tags": "CREATE TABLE belief_tags (\n\tbelief_id TEXT NOT NULL, \n\ttag_id TEXT NOT NULL, \n\tPRIMARY KEY (belief_id, tag_id), \n\tFOREIGN KEY(belief_id) REFERENCES beliefs (id), \n\tFOREIGN KEY(tag_id) REFERENCES tags (id)\n)",  # noqa: E501
}
_INDEX_DDL = {
    "ix_tags_normalized_name": "CREATE INDEX ix_tags_normalized_name ON tags (normalized_name)",
    "uq_tag_aliases_alias": "CREATE UNIQUE INDEX uq_tag_aliases_alias ON tag_aliases (alias)",
    "ix_tag_aliases_normalized_alias": "CREATE INDEX ix_tag_aliases_normalized_alias ON tag_aliases (normalized_alias)",
    "ix_belief_tags_tag_id_belief_id": "CREATE INDEX ix_belief_tags_tag_id_belief_id ON belief_tags (tag_id, belief_id)",  # noqa: E501
}
_TAG_TABLES = ("tags", "tag_aliases", "belief_tags")
_TABLE_INDEXES = {
    "tags": {"sqlite_autoindex_tags_1", "sqlite_autoindex_tags_2", "ix_tags_normalized_name"},
    "tag_aliases": {"sqlite_autoindex_tag_aliases_1", "uq_tag_aliases_alias", "ix_tag_aliases_normalized_alias"},
    "belief_tags": {"sqlite_autoindex_belief_tags_1", "ix_belief_tags_tag_id_belief_id"},
}
_COLUMNS = {
    "tags": (("id", "TEXT", 1, 1), ("canonical_name", "TEXT", 1, 0), ("normalized_name", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0), ("updated_at", "DATETIME", 1, 0)),  # noqa: E501
    "tag_aliases": (("tag_id", "TEXT", 1, 1), ("alias", "TEXT", 1, 2), ("normalized_alias", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0)),  # noqa: E501
    "belief_tags": (("belief_id", "TEXT", 1, 1), ("tag_id", "TEXT", 1, 2)),
}


def _norm_sql(sql):
    return " ".join(sql.split())


def _begin(conn):
    if not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN")


def _table_sql(conn, name):
    return conn.exec_driver_sql("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (name,)).scalar_one()


def _table_exists(conn, name):
    return conn.exec_driver_sql("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", (name,)).scalar_one() > 0  # noqa: E501


def _shape_ok(conn, name):
    if not _table_exists(conn, name) or _norm_sql(_table_sql(conn, name)) != _norm_sql(_TABLE_DDL[name]):
        return False
    indexes = {str(r[1]) for r in conn.exec_driver_sql(f"PRAGMA index_list('{name}')").fetchall()}
    if sorted(indexes) != sorted(_TABLE_INDEXES[name]):
        return False
    for index_name in _TABLE_INDEXES[name]:
        if index_name.startswith("sqlite_autoindex_"):
            continue
        sql = conn.exec_driver_sql("SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (index_name,)).scalar_one_or_none()  # noqa: E501
        if sql is None or _norm_sql(sql) != _norm_sql(_INDEX_DDL[index_name]):
            return False
    columns = [(str(r[1]), str(r[2]), int(r[3]), int(r[5])) for r in conn.exec_driver_sql(f"PRAGMA table_xinfo('{name}')").fetchall()]  # noqa: E501
    return columns == list(_COLUMNS[name])


def _all_shape_ok(conn):
    return all(_table_exists(conn, name) and _shape_ok(conn, name) for name in _TAG_TABLES)


def _foreign_keys_ok(conn):
    alias = {(str(r[2]), str(r[3]), str(r[4])) for r in conn.exec_driver_sql("PRAGMA foreign_key_list('tag_aliases')").fetchall()}  # noqa: E501
    membership = {(str(r[2]), str(r[3]), str(r[4])) for r in conn.exec_driver_sql("PRAGMA foreign_key_list('belief_tags')").fetchall()}  # noqa: E501
    return alias == {("tags", "tag_id", "id")} and membership == {("beliefs", "belief_id", "id"), ("tags", "tag_id", "id")}  # noqa: E501


def _require_beliefs(conn):
    if not _table_exists(conn, "beliefs"):
        raise RuntimeError("0011 requires beliefs table")
    cols = {str(r[1]) for r in conn.exec_driver_sql("PRAGMA table_xinfo('beliefs')")}
    if "tags" not in cols:
        raise RuntimeError("0011 requires beliefs.tags column")


def _parse_legacy_tags(raw):
    if not isinstance(raw, str):
        raise RuntimeError("0011 malformed beliefs.tags")
    try:
        value = json.loads(raw)
    except (ValueError, TypeError):
        raise RuntimeError("0011 malformed beliefs.tags") from None
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise RuntimeError("0011 malformed beliefs.tags")
    return value


def _validate_belief_tags(conn):
    for _belief_id, raw in conn.exec_driver_sql("SELECT id, tags FROM beliefs ORDER BY id").fetchall():
        _parse_legacy_tags(raw)


def _normalize_tag_name(name):
    return " ".join(unicodedata.normalize("NFC", name).split()).casefold()


def _backfill(conn):
    now = datetime.now(timezone.utc).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S.%f")
    rows = conn.exec_driver_sql("SELECT id, tags FROM beliefs ORDER BY id").fetchall()
    parsed = [(str(belief_id), list(dict.fromkeys(_parse_legacy_tags(raw)))) for belief_id, raw in rows]
    ids = {}
    for name in sorted({name for _, names in parsed for name in names}):
        existing = conn.exec_driver_sql("SELECT id, canonical_name FROM tags WHERE canonical_name = ?", (name,)).first()
        if existing is not None:
            if str(existing[1]) != name:
                raise RuntimeError("0011 incompatible tag schema")
            ids[name] = str(existing[0])
            continue
        tag_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "cmms-tag:" + name))
        if conn.exec_driver_sql("SELECT canonical_name FROM tags WHERE id = ?", (tag_id,)).first() is not None:
            raise RuntimeError("0011 incompatible tag schema")
        conn.exec_driver_sql(
            "INSERT INTO tags (id, canonical_name, normalized_name, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (tag_id, name, _normalize_tag_name(name), now, now),
        )
        ids[name] = tag_id
    for belief_id, names in parsed:
        for name in names:
            tag_id = ids[name]
            if conn.exec_driver_sql("SELECT 1 FROM belief_tags WHERE belief_id = ? AND tag_id = ?", (belief_id, tag_id)).first() is None:  # noqa: E501
                conn.exec_driver_sql("INSERT INTO belief_tags (belief_id, tag_id) VALUES (?, ?)", (belief_id, tag_id))


def upgrade():
    conn = op.get_bind()
    _begin(conn)
    _require_beliefs(conn)
    _validate_belief_tags(conn)
    present = {name for name in _TAG_TABLES if _table_exists(conn, name)}
    if not present:
        for name in _TAG_TABLES:
            conn.exec_driver_sql(_TABLE_DDL[name])
        for name in ("ix_tags_normalized_name", "uq_tag_aliases_alias", "ix_tag_aliases_normalized_alias", "ix_belief_tags_tag_id_belief_id"):  # noqa: E501
            conn.exec_driver_sql(_INDEX_DDL[name])
        _backfill(conn)
    elif present != set(_TAG_TABLES):
        raise RuntimeError("0011 incompatible tag schema")
    else:
        if not _all_shape_ok(conn) or not _foreign_keys_ok(conn):
            raise RuntimeError("0011 incompatible tag schema")
        counts = [int(conn.exec_driver_sql(f"SELECT COUNT(*) FROM {table}").scalar_one()) for table in _TAG_TABLES]
        if counts == [0, 0, 0]:
            _backfill(conn)
        elif counts[0] == 0:
            raise RuntimeError("0011 incompatible tag schema")
    if not _all_shape_ok(conn) or not _foreign_keys_ok(conn):
        raise RuntimeError("0011 failed to install canonical tag schema")


def downgrade():
    conn = op.get_bind()
    _begin(conn)
    if not all(_table_exists(conn, name) for name in _TAG_TABLES):
        raise RuntimeError("0011 incompatible tag schema")
    if not _all_shape_ok(conn) or not _foreign_keys_ok(conn):
        raise RuntimeError("0011 incompatible tag schema")
    for name in ("belief_tags", "tag_aliases", "tags"):
        conn.exec_driver_sql(f"DROP TABLE {name}")
    remaining = conn.exec_driver_sql(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('tags', 'tag_aliases', 'belief_tags')"
    ).fetchall()
    if remaining:
        raise RuntimeError("0011 downgrade did not remove canonical tag tables")
