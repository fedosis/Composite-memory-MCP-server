"""SQLite repository for local administrative owner transfer and conflict audit (V7)."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any, Mapping

from storage.dedup import ACTIVE_LIFECYCLE_STATES

_TABLES = {"fact": "facts", "decision": "decisions", "belief": "beliefs"}
_AUDIT_TABLE_SQL = (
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
)
_AUDIT_INDEX_SQL = {
    "ix_admin_audit_record": "CREATE INDEX ix_admin_audit_record ON admin_audit (record_type, record_id)",
    "ix_admin_audit_conflict": "CREATE INDEX ix_admin_audit_conflict ON admin_audit (conflict_id)",
}
_AUDIT_TRIGGERS = {
    "admin_audit_no_update": "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",  # noqa: E501
    "admin_audit_no_delete": "CREATE TRIGGER admin_audit_no_delete BEFORE DELETE ON admin_audit BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END",  # noqa: E501
}
_AUDIT_COLUMNS = (
    ("id", "TEXT", 1, 1), ("batch_id", "TEXT", 1, 0), ("created_at", "DATETIME", 1, 0),
    ("action", "TEXT", 1, 0), ("actor", "TEXT", 1, 0), ("reason", "TEXT", 1, 0),
    ("record_type", "TEXT", 0, 0), ("record_id", "TEXT", 0, 0),
    ("old_owner", "TEXT", 0, 0), ("new_owner", "TEXT", 0, 0),
    ("old_version", "TEXT", 0, 0), ("conflict_id", "TEXT", 0, 0),
)
_AUDIT_INDEXES = {
    "sqlite_autoindex_admin_audit_1",
    "ix_admin_audit_record",
    "ix_admin_audit_conflict",
}

_MESSAGES = {
    "E_ADMIN_INVALID": "invalid admin request",
    "E_ADMIN_COMMON_UNSUPPORTED": "owner transfer supports concrete known_identity owners only",
    "E_ADMIN_NOT_FOUND": "record not found",
    "E_ADMIN_RECORD_NOT_ELIGIBLE": "record is not eligible for owner transfer",
    "E_ADMIN_OWNER_MISMATCH": "current owner does not match expected_owner",
    "E_ADMIN_VERSION_MISMATCH": "current version does not match expected_version",
    "E_ADMIN_COLLISION": "target owner partition has an active collision",
    "E_ADMIN_PENDING_CONFLICT": "record has an open pending conflict",
    "E_ADMIN_CONFLICT_NOT_FOUND": "pending conflict not found",
    "E_ADMIN_SCHEMA": "store schema is not 0014 or admin audit schema is incompatible",
    "E_ADMIN_CONFIRM_REQUIRED": "exactly one of --dry-run or --confirm is required; confirmed transfer requires --acknowledge-projection-rebuild",  # noqa: E501
    "E_ADMIN_LOCKED": "store is locked by an active runtime or writer",
}


class AdminError(ValueError):
    def __init__(
        self, code: str, message: str = "", details: dict[str, Any] | None = None
    ) -> None:
        super().__init__(code if not message else f"{code}: {message}")
        self.code = code
        self.message = message or _MESSAGES.get(code, "admin operation failed")
        self.details = {} if details is None else details


def _norm_sql(sql: str) -> str:
    return " ".join(sql.split())


def _stamp_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat()


def _conflict_payload(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "kind": str(row["kind"]),
        "rule": str(row["rule"]),
        "status": str(row["status"]),
        "common_record_id": str(row["common_record_id"]),
        "profile_record_id": str(row["profile_record_id"]),
        "profile_owner": str(row["profile_owner"]),
        "subject": str(row["subject"]),
        "predicate": str(row["predicate"]),
        "common_object": str(row["common_object"]),
        "profile_object": str(row["profile_object"]),
        "created_at": _stamp_value(row["created_at"]),
        "resolved_at": _stamp_value(row["resolved_at"]),
        "reason": None if row["reason"] is None else str(row["reason"]),
    }


_CONFLICT_SELECT = (
    "SELECT p.id, p.kind, p.rule, p.status, p.common_record_id, p.profile_record_id, "
    "p.profile_owner, c.subject, c.predicate, c.object AS common_object, "
    "f.object AS profile_object, p.created_at, p.resolved_at, p.reason "
    "FROM pending_conflicts AS p "
    "LEFT JOIN facts AS c ON c.id = p.common_record_id "
    "LEFT JOIN facts AS f ON f.id = p.profile_record_id "
)


class AdminRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
    def schema_revisions(self) -> tuple[str, ...]:
        try:
            rows = self.conn.execute(
                "SELECT version_num FROM alembic_version ORDER BY 1"
            ).fetchall()
        except sqlite3.OperationalError as exc:
            raise AdminError("E_ADMIN_SCHEMA") from exc
        return tuple(str(row[0]) for row in rows)
    def audit_schema_ok(self) -> bool:
        try:
            row = self.conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='admin_audit'"
            ).fetchone()
            if row is None or _norm_sql(str(row[0])) != _norm_sql(_AUDIT_TABLE_SQL):
                return False
            if self.conn.execute("PRAGMA foreign_key_list('admin_audit')").fetchall():
                return False
            index_rows = self.conn.execute("PRAGMA index_list('admin_audit')").fetchall()
            names = {str(r[1]) for r in index_rows}
            if names != _AUDIT_INDEXES:
                return False
            for name, sql in _AUDIT_INDEX_SQL.items():
                actual = self.conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (name,)
                ).fetchone()
                if actual is None or _norm_sql(str(actual[0])) != _norm_sql(sql):
                    return False
            columns = tuple(
                (str(r[1]), str(r[2]), int(r[3]), int(r[5]))
                for r in self.conn.execute("PRAGMA table_xinfo('admin_audit')").fetchall()
            )
            if columns != _AUDIT_COLUMNS:
                return False
            triggers = {
                str(r[0]): str(r[1] or "")
                for r in self.conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='trigger' "
                    "AND tbl_name='admin_audit'"
                ).fetchall()
            }
            if set(triggers) != set(_AUDIT_TRIGGERS):
                return False
            return all(
                _norm_sql(triggers[name]) == _norm_sql(_AUDIT_TRIGGERS[name])
                for name in _AUDIT_TRIGGERS
            )
        except sqlite3.Error:
            return False
    def load_record(self, record_type: str, record_id: str) -> sqlite3.Row | None:
        if record_type == "fact":
            sql = "SELECT id, owner, creator_kind, version, dedup_key FROM facts WHERE id = ?"
        elif record_type == "decision":
            sql = (
                "SELECT id, owner, creator_kind, version, context, dedup_key "
                "FROM decisions WHERE id = ?"
            )
        elif record_type == "belief":
            sql = (
                "SELECT id, owner, creator_kind, version, proposition "
                "FROM beliefs WHERE id = ?"
            )
        else:
            raise AdminError("E_ADMIN_INVALID", details={"field": "record_type"})
        return self.conn.execute(sql, (record_id,)).fetchone()
    def find_existing_collisions(
        self, record_type: str, source_row: sqlite3.Row, to_owner: str
    ) -> list[str]:
        active = ",".join("?" for _ in ACTIVE_LIFECYCLE_STATES)
        source_id = str(source_row["id"])
        if record_type == "fact":
            rows = self.conn.execute(
                f"SELECT id FROM facts WHERE owner = ? AND lifecycle_state IN ({active}) "
                "AND dedup_key = ? AND id <> ? ORDER BY id",
                (to_owner, *ACTIVE_LIFECYCLE_STATES, str(source_row["dedup_key"]), source_id),
            ).fetchall()
            return sorted(str(r[0]) for r in rows)
        if record_type == "decision":
            rows = self.conn.execute(
                f"SELECT id FROM decisions WHERE owner = ? AND lifecycle_state IN ({active}) "
                "AND context = ? AND dedup_key = ? AND id <> ? ORDER BY id",
                (
                    to_owner,
                    *ACTIVE_LIFECYCLE_STATES,
                    str(source_row["context"]),
                    str(source_row["dedup_key"]),
                    source_id,
                ),
            ).fetchall()
            return sorted(str(r[0]) for r in rows)
        if record_type == "belief":
            rows = self.conn.execute(
                "SELECT id, proposition FROM beliefs WHERE owner = ? "
                "AND lifecycle_state = 'active' AND id <> ? ORDER BY id",
                (to_owner, source_id),
            ).fetchall()
            target = str(source_row["proposition"]).strip().lower()
            return sorted(
                str(r["id"])
                for r in rows
                if str(r["proposition"]).strip().lower() == target
            )
        raise AdminError("E_ADMIN_INVALID", details={"field": "record_type"})
    def find_open_pending_conflicts(self, record_id: str) -> list[str]:
        rows = self.conn.execute(
            "SELECT id FROM pending_conflicts WHERE status = 'open' "
            "AND (common_record_id = ? OR profile_record_id = ?) ORDER BY id",
            (record_id, record_id),
        ).fetchall()
        return [str(r[0]) for r in rows]
    def update_owner(
        self, record_type: str, record_id: str, expected_owner: str, to_owner: str
    ) -> int:
        table = _TABLES.get(record_type)
        if table is None:
            raise AdminError("E_ADMIN_INVALID", details={"field": "record_type"})
        cursor = self.conn.execute(
            f"UPDATE {table} SET owner = ? WHERE id = ? AND owner = ?",
            (to_owner, record_id, expected_owner),
        )
        return int(cursor.rowcount)
    def insert_audit(self, row: Mapping[str, Any]) -> None:
        try:
            self.conn.execute(
                "INSERT INTO admin_audit (id, batch_id, created_at, action, actor, reason, "
                "record_type, record_id, old_owner, new_owner, old_version, conflict_id) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    row["id"],
                    row["batch_id"],
                    row["created_at"],
                    row["action"],
                    row["actor"],
                    row["reason"],
                    row["record_type"],
                    row["record_id"],
                    row["old_owner"],
                    row["new_owner"],
                    row["old_version"],
                    row["conflict_id"],
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise AdminError(
                "E_ADMIN_INVALID", "audit row rejected", {"constraint": "admin_audit"}
            ) from exc
    def list_conflict_rows(self, status: str) -> list[dict[str, Any]]:
        if status not in ("open", "resolved", "all"):
            raise AdminError("E_ADMIN_INVALID", details={"field": "status"})
        if status == "all":
            rows = self.conn.execute(
                _CONFLICT_SELECT + "ORDER BY p.created_at ASC, p.id ASC"
            ).fetchall()
        else:
            rows = self.conn.execute(
                _CONFLICT_SELECT + "WHERE p.status = ? ORDER BY p.created_at ASC, p.id ASC",
                (status,),
            ).fetchall()
        return [_conflict_payload(row) for row in rows]
    def get_conflict_payload(self, conflict_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            _CONFLICT_SELECT + "WHERE p.id = ?", (conflict_id,)
        ).fetchone()
        return None if row is None else _conflict_payload(row)
    def get_conflict_status(self, conflict_id: str) -> str | None:
        row = self.conn.execute(
            "SELECT status FROM pending_conflicts WHERE id = ?", (conflict_id,)
        ).fetchone()
        return None if row is None else str(row[0])
    def resolve_conflict_admin(self, conflict_id: str, reason: str, resolved_at: str) -> int:
        cursor = self.conn.execute(
            "UPDATE pending_conflicts SET status = 'resolved', resolved_at = ?, reason = ? "
            "WHERE id = ? AND status = 'open'",
            (resolved_at, reason, conflict_id),
        )
        return int(cursor.rowcount)
