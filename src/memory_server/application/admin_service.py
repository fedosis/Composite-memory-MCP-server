"""Local administrative owner transfer and pending-conflict orchestration (V7, S3)."""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NoReturn, Sequence
from uuid import uuid4

from storage.repositories.admin_repo import AdminError, AdminRepository

_OWNER_RE = re.compile(
    r"(?:direct:[a-z0-9][a-z0-9._-]{0,63}|gateway:[A-Za-z0-9][A-Za-z0-9_-]{0,63})\Z",
    re.ASCII,
)
_RESERVED_OWNERS = {"", "common", "all", "ownerless", "~unclassified"}
_TRANSFER_KEYS = {"record_type", "record_id", "expected_owner", "to_owner", "expected_version"}
_RECORD_TYPES = ("fact", "decision", "belief")


@dataclass(frozen=True)
class TransferItem:
    record_type: str
    record_id: str
    expected_owner: str
    to_owner: str
    expected_version: str


def _raise(code: str, details: dict[str, Any] | None = None) -> NoReturn:
    raise AdminError(code, details=details)


def _has_control(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def _valid_id(value: object) -> bool:
    return isinstance(value, str) and 1 <= len(value) <= 128 and not _has_control(value)


def validate_owner_token(value: object, *, field: str) -> str:
    if value is None:
        _raise("E_ADMIN_COMMON_UNSUPPORTED", {"field": field, "value": None})
    if not isinstance(value, str):
        _raise("E_ADMIN_INVALID", {"field": field})
    if value in _RESERVED_OWNERS:
        _raise("E_ADMIN_COMMON_UNSUPPORTED", {"field": field, "value": value})
    if _OWNER_RE.fullmatch(value) is None:
        _raise("E_ADMIN_INVALID", {"field": field})
    return value


def validate_actor_reason(actor: object, reason: object) -> tuple[str, str]:
    if not isinstance(actor, str):
        _raise("E_ADMIN_INVALID", {"field": "actor"})
    act = actor.strip()
    if not 1 <= len(act) <= 128 or _has_control(act):
        _raise("E_ADMIN_INVALID", {"field": "actor"})
    if not isinstance(reason, str):
        _raise("E_ADMIN_INVALID", {"field": "reason"})
    rs = reason.strip()
    if not 1 <= len(rs) <= 1024 or _has_control(rs):
        _raise("E_ADMIN_INVALID", {"field": "reason"})
    return act, rs


def _valid_version(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 64
        and value != ""
        and value == value.strip()
        and not _has_control(value)
    )


def parse_transfer_request(raw: bytes | str) -> tuple[TransferItem, ...]:
    if isinstance(raw, bytes):
        if len(raw) > 65536:
            _raise("E_ADMIN_INVALID", {"reason": "request_size"})
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise AdminError("E_ADMIN_INVALID", details={"reason": "encoding"}) from exc
    elif isinstance(raw, str):
        text = raw
    else:
        _raise("E_ADMIN_INVALID")
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise AdminError("E_ADMIN_INVALID", details={"reason": "json"}) from exc
    if not isinstance(payload, dict) or set(payload) != {"transfers"}:
        _raise("E_ADMIN_INVALID", {"reason": "envelope"})
    raw_items = payload["transfers"]
    if not isinstance(raw_items, list) or not 1 <= len(raw_items) <= 100:
        _raise("E_ADMIN_INVALID", {"reason": "batch_size", "max": 100})
    items: list[TransferItem] = []
    seen: set[tuple[str, str]] = set()
    for index, raw_item in enumerate(raw_items):
        if not isinstance(raw_item, dict) or set(raw_item) != _TRANSFER_KEYS:
            _raise("E_ADMIN_INVALID", {"index": index})
        record_type = raw_item["record_type"]
        if record_type == "skill":
            _raise("E_ADMIN_RECORD_NOT_ELIGIBLE", {"index": index, "record_type": "skill"})
        if record_type not in _RECORD_TYPES:
            _raise("E_ADMIN_INVALID", {"index": index, "field": "record_type"})
        record_id = raw_item["record_id"]
        if not _valid_id(record_id):
            _raise("E_ADMIN_INVALID", {"index": index, "field": "record_id"})
        expected_version = raw_item["expected_version"]
        if not _valid_version(expected_version):
            _raise("E_ADMIN_INVALID", {"index": index, "field": "expected_version"})
        expected_owner = validate_owner_token(raw_item["expected_owner"], field="expected_owner")
        to_owner = validate_owner_token(raw_item["to_owner"], field="to_owner")
        key = (record_type, record_id)
        if key in seen:
            _raise("E_ADMIN_INVALID", {
                "reason": "duplicate", "record_type": record_type, "record_id": record_id,
            })
        seen.add(key)
        items.append(TransferItem(record_type, record_id, expected_owner, to_owner, expected_version))
    return tuple(items)


def _utc_stamp(now: datetime | None = None) -> str:
    return (now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S.%f"
    )


def _map_sqlite_error(exc: sqlite3.Error) -> AdminError:
    message = str(exc).lower()
    if "locked" in message or "busy" in message:
        return AdminError("E_ADMIN_LOCKED", details={"reason": "sqlite_busy"})
    if "no such table" in message or "no such column" in message:
        return AdminError("E_ADMIN_SCHEMA")
    return AdminError("E_ADMIN_INVALID")


class AdminService:
    def __init__(self, repo: AdminRepository) -> None:
        self._repo = repo
        self._conn = repo.conn
    def _rollback(self) -> None:
        if self._conn.in_transaction:
            self._conn.execute("ROLLBACK")
    def _check_schema(self) -> None:
        if self._repo.schema_revisions() != ("0014",) or not self._repo.audit_schema_ok():
            _raise("E_ADMIN_SCHEMA")
    def _begin(self, statement: str) -> None:
        try:
            self._conn.execute(statement)
        except sqlite3.OperationalError as exc:
            raise _map_sqlite_error(exc) from exc
    def _classify(self, items: Sequence[TransferItem]) -> list[dict[str, Any]]:
        plan: list[dict[str, Any]] = []
        for index, item in enumerate(items):
            row = self._repo.load_record(item.record_type, item.record_id)
            if row is None:
                _raise("E_ADMIN_NOT_FOUND", {
                    "index": index, "record_type": item.record_type, "record_id": item.record_id,
                })
            owner = row["owner"]
            creator_kind = row["creator_kind"]
            if not (
                creator_kind == "known_identity"
                and isinstance(owner, str)
                and owner != ""
                and _OWNER_RE.fullmatch(owner) is not None
            ):
                _raise("E_ADMIN_RECORD_NOT_ELIGIBLE", {
                    "index": index, "record_type": item.record_type,
                    "record_id": item.record_id, "creator_kind": creator_kind,
                })
            current_version = str(row["version"])
            if current_version != item.expected_version:
                _raise("E_ADMIN_VERSION_MISMATCH", {
                    "index": index, "record_type": item.record_type,
                    "record_id": item.record_id, "expected_version": item.expected_version,
                    "current_version": current_version,
                })
            if owner == item.to_owner:
                action = "unchanged"
            elif owner != item.expected_owner:
                _raise("E_ADMIN_OWNER_MISMATCH", {
                    "index": index, "record_type": item.record_type,
                    "record_id": item.record_id, "expected_owner": item.expected_owner,
                    "current_owner": owner,
                })
            else:
                action = "transfer"
            plan.append({
                "index": index, "item": item, "source_row": row,
                "current_owner": owner, "current_version": current_version, "action": action,
            })
        return plan
    @staticmethod
    def _batch_key(record_type: str, row: sqlite3.Row, to_owner: str) -> tuple[Any, ...]:
        if record_type == "fact":
            return (record_type, to_owner, str(row["dedup_key"]))
        if record_type == "decision":
            return (record_type, to_owner, str(row["context"]), str(row["dedup_key"]))
        return (record_type, to_owner, str(row["proposition"]).strip().lower())
    def _preflight(self, plan: list[dict[str, Any]]) -> None:
        changed = [entry for entry in plan if entry["action"] == "transfer"]
        groups: dict[tuple[Any, ...], list[str]] = {}
        for entry in changed:
            item = entry["item"]
            key = self._batch_key(item.record_type, entry["source_row"], item.to_owner)
            groups.setdefault(key, []).append(item.record_id)
        collisions: list[dict[str, Any]] = []
        for entry in changed:
            item = entry["item"]
            existing = self._repo.find_existing_collisions(
                item.record_type, entry["source_row"], item.to_owner
            )
            group = groups[self._batch_key(item.record_type, entry["source_row"], item.to_owner)]
            batch_ids = sorted(group) if len(group) > 1 else []
            if existing or batch_ids:
                collisions.append({
                    "record_type": item.record_type, "record_id": item.record_id,
                    "target_owner": item.to_owner,
                    "existing_record_ids": sorted(existing), "batch_record_ids": batch_ids,
                })
        if collisions:
            _raise("E_ADMIN_COLLISION", {"collisions": collisions})
        pending: list[dict[str, Any]] = []
        for entry in changed:
            item = entry["item"]
            conflict_ids = self._repo.find_open_pending_conflicts(item.record_id)
            if conflict_ids:
                pending.append({
                    "record_type": item.record_type, "record_id": item.record_id,
                    "conflict_ids": sorted(conflict_ids),
                })
        if pending:
            _raise("E_ADMIN_PENDING_CONFLICT", {"pending_conflicts": pending})
    @staticmethod
    def _plan_items(plan: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{
            "index": e["index"], "record_type": e["item"].record_type,
            "record_id": e["item"].record_id, "expected_owner": e["item"].expected_owner,
            "to_owner": e["item"].to_owner, "expected_version": e["item"].expected_version,
            "current_owner": e["current_owner"], "current_version": e["current_version"],
            "action": e["action"],
        } for e in plan]
    def preview_transfer(
        self, items: Sequence[TransferItem], *, actor: str, reason: str
    ) -> dict[str, Any]:
        validate_actor_reason(actor, reason)
        try:
            self._begin("BEGIN")
            plan = self._classify(items)
            self._preflight(plan)
            self._rollback()
        except AdminError:
            self._rollback()
            raise
        except sqlite3.Error as exc:
            self._rollback()
            raise _map_sqlite_error(exc) from exc
        changed = sum(1 for entry in plan if entry["action"] == "transfer")
        return {
            "batch_id": None, "changed": changed,
            "unchanged": len(plan) - changed, "items": self._plan_items(plan),
        }
    def apply_transfer(
        self, items: Sequence[TransferItem], *, actor: str, reason: str
    ) -> dict[str, Any]:
        act, rs = validate_actor_reason(actor, reason)
        try:
            self._begin("BEGIN IMMEDIATE")
            self._check_schema()
            plan = self._classify(items)
            self._preflight(plan)
            changed = [entry for entry in plan if entry["action"] == "transfer"]
            if not changed:
                self._conn.execute("COMMIT")
                return {
                    "batch_id": None, "changed": 0,
                    "unchanged": len(plan), "items": self._plan_items(plan),
                }
            batch_id = str(uuid4())
            stamp = _utc_stamp()
            for entry in changed:
                item = entry["item"]
                rc = self._repo.update_owner(
                    item.record_type, item.record_id, entry["current_owner"], item.to_owner
                )
                if rc != 1:
                    _raise("E_ADMIN_OWNER_MISMATCH", {
                        "index": entry["index"], "record_type": item.record_type,
                        "record_id": item.record_id,
                    })
                self._repo.insert_audit({
                    "id": str(uuid4()), "batch_id": batch_id, "created_at": stamp,
                    "action": "owner_transfer", "actor": act, "reason": rs,
                    "record_type": item.record_type, "record_id": item.record_id,
                    "old_owner": entry["current_owner"], "new_owner": item.to_owner,
                    "old_version": entry["current_version"], "conflict_id": None,
                })
            self._conn.execute("COMMIT")
        except AdminError:
            self._rollback()
            raise
        except sqlite3.IntegrityError as exc:
            self._rollback()
            raise AdminError(
                "E_ADMIN_COLLISION", details={"reason": "storage_unique_index"}
            ) from exc
        except sqlite3.Error as exc:
            self._rollback()
            raise _map_sqlite_error(exc) from exc
        return {
            "batch_id": batch_id, "changed": len(changed),
            "unchanged": len(plan) - len(changed), "items": self._plan_items(plan),
        }
    def list_conflicts(self, *, status: str = "open") -> list[dict[str, Any]]:
        if status not in ("open", "resolved", "all"):
            _raise("E_ADMIN_INVALID", {"field": "status"})
        return self._repo.list_conflict_rows(status)
    def preview_resolve_conflict(
        self, conflict_id: str, *, actor: str, reason: str
    ) -> dict[str, Any]:
        validate_actor_reason(actor, reason)
        if not _valid_id(conflict_id):
            _raise("E_ADMIN_INVALID", {"field": "conflict_id"})
        try:
            self._begin("BEGIN")
            status = self._repo.get_conflict_status(conflict_id)
            if status is None:
                _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
            payload = self._repo.get_conflict_payload(conflict_id)
            if payload is None:
                _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
            self._rollback()
        except AdminError:
            self._rollback()
            raise
        except sqlite3.Error as exc:
            self._rollback()
            raise _map_sqlite_error(exc) from exc
        return {
            "action": "resolve" if status == "open" else "unchanged",
            "changed": status == "open", "conflict": payload,
        }
    def apply_resolve_conflict(
        self, conflict_id: str, *, actor: str, reason: str
    ) -> dict[str, Any]:
        act, rs = validate_actor_reason(actor, reason)
        if not _valid_id(conflict_id):
            _raise("E_ADMIN_INVALID", {"field": "conflict_id"})
        try:
            self._begin("BEGIN IMMEDIATE")
            self._check_schema()
            status = self._repo.get_conflict_status(conflict_id)
            if status is None:
                _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
            if status != "open":
                payload = self._repo.get_conflict_payload(conflict_id)
                if payload is None:
                    _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
                self._conn.execute("COMMIT")
                return {
                    "action": "unchanged", "changed": False,
                    "batch_id": None, "conflict": payload,
                }
            stamp = _utc_stamp()
            batch_id = str(uuid4())
            if self._repo.resolve_conflict_admin(conflict_id, rs, stamp) != 1:
                _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
            self._repo.insert_audit({
                "id": str(uuid4()), "batch_id": batch_id, "created_at": stamp,
                "action": "conflict_resolve", "actor": act, "reason": rs,
                "record_type": None, "record_id": None, "old_owner": None,
                "new_owner": None, "old_version": None, "conflict_id": conflict_id,
            })
            payload = self._repo.get_conflict_payload(conflict_id)
            if payload is None:
                _raise("E_ADMIN_CONFLICT_NOT_FOUND", {"conflict_id": conflict_id})
            self._conn.execute("COMMIT")
        except AdminError:
            self._rollback()
            raise
        except sqlite3.IntegrityError as exc:
            self._rollback()
            raise AdminError(
                "E_ADMIN_COLLISION", details={"reason": "storage_unique_index"}
            ) from exc
        except sqlite3.Error as exc:
            self._rollback()
            raise _map_sqlite_error(exc) from exc
        return {"action": "resolve", "changed": True, "batch_id": batch_id, "conflict": payload}


__all__ = [
    "AdminError", "AdminService", "TransferItem", "parse_transfer_request",
    "validate_actor_reason", "validate_owner_token",
]
