"""Local-only CMMS store administration CLI (V7, S3)."""

from __future__ import annotations

import json
import os
import sqlite3
import urllib.parse
from pathlib import Path

import typer

from memory_server import storage_lock

app = typer.Typer(help="Local-only CMMS store administration (S3).", no_args_is_help=True)


def _validate_paths(db_raw: str, root_raw: str) -> tuple[Path, Path]:
    from memory_server.application.admin_service import AdminError

    for raw in (db_raw, root_raw):
        if not isinstance(raw, str) or not raw.strip() or "\x00" in raw or not Path(raw).is_absolute():
            raise AdminError("E_ADMIN_INVALID")
    root = Path(os.path.abspath(os.path.expanduser(str(root_raw))))
    db = Path(os.path.abspath(os.path.expanduser(str(db_raw))))
    try:
        common = os.path.commonpath([str(root), str(db)])
    except ValueError as exc:
        raise AdminError("E_ADMIN_INVALID") from exc
    if common != str(root) or db == root:
        raise AdminError("E_ADMIN_INVALID")
    try:
        with storage_lock.open_directory_nofollow(root):
            pass
        with storage_lock.open_file_nofollow(db):
            pass
    except storage_lock.StorageLockError as exc:
        raise AdminError("E_ADMIN_INVALID", details={"reason": exc.code}) from exc
    return db, root


def _read_request_file(raw_path: str) -> bytes:
    from memory_server.application.admin_service import AdminError

    try:
        with storage_lock.open_file_nofollow(Path(raw_path)) as fd:
            chunks: list[bytes] = []
            remaining = 65537
            while remaining > 0:
                chunk = os.read(fd, remaining)
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            data = b"".join(chunks)
    except storage_lock.StorageLockError as exc:
        raise AdminError("E_ADMIN_INVALID", details={"reason": exc.code}) from exc
    if len(data) > 65536:
        raise AdminError("E_ADMIN_INVALID", details={"reason": "request_size"})
    return data


def _open_readonly(db: Path) -> sqlite3.Connection:
    from memory_server.application.admin_service import AdminError

    if Path(str(db) + "-wal").exists() or Path(str(db) + "-journal").exists():
        msg = "store has WAL/journal sidecars; stop runtime/checkpoint before read-only admin"
        raise AdminError("E_ADMIN_LOCKED", msg)
    uri = "file:" + urllib.parse.quote(str(db), safe="/") + "?mode=ro&immutable=1"
    conn = sqlite3.connect(uri, uri=True, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _open_writable(db: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _check_schema(conn: sqlite3.Connection) -> None:
    from storage.repositories.admin_repo import AdminError, AdminRepository

    repo = AdminRepository(conn)
    if repo.schema_revisions() != ("0014",) or not repo.audit_schema_ok():
        raise AdminError("E_ADMIN_SCHEMA")


def _acquire_lock(root: Path) -> storage_lock.RuntimeStorageLock:
    from memory_server.application.admin_service import AdminError

    try:
        return storage_lock.RuntimeStorageLock.acquire_exclusive(root, timeout=0.0)
    except storage_lock.StorageLockError as exc:
        if exc.code in (
            "E_PATH_SYMLINK_PARENT", "E_PATH_SYMLINK_FINAL", "E_PATH_SPECIAL_FILE",
            "E_ARTIFACT_IDENTITY_CHANGED",
        ):
            raise AdminError("E_ADMIN_INVALID", details={"reason": exc.code}) from exc
        raise AdminError("E_ADMIN_LOCKED", details={"lock": exc.code}) from exc


def _emit_error(command: str, exc: Exception) -> None:
    from memory_server.application.admin_service import AdminError, _map_sqlite_error

    if isinstance(exc, AdminError):
        error = exc
    elif isinstance(exc, storage_lock.StorageLockError):
        if exc.code.startswith("E_LOCK_"):
            error = AdminError("E_ADMIN_LOCKED", details={"lock": exc.code})
        else:
            error = AdminError("E_ADMIN_INVALID", details={"reason": exc.code})
    elif isinstance(exc, sqlite3.Error):
        error = _map_sqlite_error(exc)
    else:
        error = AdminError("E_ADMIN_INVALID")
    payload = {
        "ok": False, "command": command,
        "error": {"code": error.code, "message": error.message, "details": error.details},
    }
    typer.echo(json.dumps(payload, sort_keys=True, ensure_ascii=False))
    raise typer.Exit(1)


def _emit_ok(payload: dict) -> None:
    typer.echo(json.dumps(payload, sort_keys=True, ensure_ascii=False))


def _owner_transfer_impl(db, data_root, request, actor, reason, dry_run, confirm, ack) -> dict:
    from storage.repositories.admin_repo import AdminRepository

    from memory_server.application.admin_service import (
        AdminError,
        AdminService,
        parse_transfer_request,
        validate_actor_reason,
    )

    if dry_run == confirm or (confirm and not ack):
        raise AdminError("E_ADMIN_CONFIRM_REQUIRED")
    act, rs = validate_actor_reason(actor, reason)
    items = parse_transfer_request(_read_request_file(request))
    db_path, root = _validate_paths(db, data_root)
    if confirm:
        precheck = _open_readonly(db_path)
        try:
            _check_schema(precheck)
        finally:
            precheck.close()
        lock = _acquire_lock(root)
        try:
            conn = _open_writable(db_path)
            try:
                result = AdminService(AdminRepository(conn)).apply_transfer(
                    items, actor=act, reason=rs
                )
            finally:
                conn.close()
        finally:
            lock.release()
    else:
        conn = _open_readonly(db_path)
        try:
            _check_schema(conn)
            result = AdminService(AdminRepository(conn)).preview_transfer(
                items, actor=act, reason=rs
            )
        finally:
            conn.close()
    return {
        "ok": True, "command": "owner-transfer", "mode": "confirm" if confirm else "dry-run",
        "dry_run": not confirm, "schema_revision": "0014", "batch_id": result["batch_id"],
        "projection_rebuild_required": True, "changed": result["changed"],
        "unchanged": result["unchanged"], "items": result["items"],
    }


@app.command("owner-transfer")
def owner_transfer(
    db: str = typer.Option(..., "--db"),
    data_root: str = typer.Option(..., "--data-root"),
    request: str = typer.Option(..., "--request"),
    actor: str = typer.Option(..., "--actor"),
    reason: str = typer.Option(..., "--reason"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    confirm: bool = typer.Option(False, "--confirm"),
    acknowledge_projection_rebuild: bool = typer.Option(
        False, "--acknowledge-projection-rebuild"
    ),
) -> None:
    """Transfer fact/decision/belief owners between concrete known_identity owners."""
    try:
        payload = _owner_transfer_impl(
            db, data_root, request, actor, reason, dry_run, confirm,
            acknowledge_projection_rebuild,
        )
    except Exception as exc:
        _emit_error("owner-transfer", exc)
    _emit_ok(payload)


def _conflicts_list_impl(db: str, data_root: str, status: str) -> dict:
    from storage.repositories.admin_repo import AdminRepository

    from memory_server.application.admin_service import AdminError, AdminService

    if status not in ("open", "resolved", "all"):
        raise AdminError("E_ADMIN_INVALID", details={"field": "status"})
    db_path, _root = _validate_paths(db, data_root)
    conn = _open_readonly(db_path)
    try:
        _check_schema(conn)
        conflicts = AdminService(AdminRepository(conn)).list_conflicts(status=status)
    finally:
        conn.close()
    return {
        "ok": True, "command": "conflicts-list", "schema_revision": "0014",
        "status": status, "conflicts": conflicts,
    }


@app.command("conflicts-list")
def conflicts_list(
    db: str = typer.Option(..., "--db"),
    data_root: str = typer.Option(..., "--data-root"),
    status: str = typer.Option("open", "--status"),
) -> None:
    """List pending conflicts across all owners without caller filtering."""
    try:
        payload = _conflicts_list_impl(db, data_root, status)
    except Exception as exc:
        _emit_error("conflicts-list", exc)
    _emit_ok(payload)


def _conflicts_resolve_impl(db, data_root, conflict_id, actor, reason, dry_run, confirm) -> dict:
    from storage.repositories.admin_repo import AdminRepository

    from memory_server.application.admin_service import (
        AdminError,
        AdminService,
        _valid_id,
        validate_actor_reason,
    )

    if dry_run == confirm:
        raise AdminError("E_ADMIN_CONFIRM_REQUIRED")
    act, rs = validate_actor_reason(actor, reason)
    if not _valid_id(conflict_id):
        raise AdminError("E_ADMIN_INVALID", details={"field": "conflict_id"})
    db_path, root = _validate_paths(db, data_root)
    if confirm:
        precheck = _open_readonly(db_path)
        try:
            _check_schema(precheck)
        finally:
            precheck.close()
        lock = _acquire_lock(root)
        try:
            conn = _open_writable(db_path)
            try:
                result = AdminService(AdminRepository(conn)).apply_resolve_conflict(
                    conflict_id, actor=act, reason=rs
                )
            finally:
                conn.close()
        finally:
            lock.release()
    else:
        conn = _open_readonly(db_path)
        try:
            _check_schema(conn)
            result = AdminService(AdminRepository(conn)).preview_resolve_conflict(
                conflict_id, actor=act, reason=rs
            )
            result.setdefault("batch_id", None)
        finally:
            conn.close()
    return {
        "ok": True, "command": "conflicts-resolve",
        "mode": "confirm" if confirm else "dry-run", "dry_run": not confirm,
        "schema_revision": "0014", "conflict_id": conflict_id,
        "action": result["action"], "changed": result["changed"],
        "batch_id": result.get("batch_id"), "conflict": result["conflict"],
    }


@app.command("conflicts-resolve")
def conflicts_resolve(
    db: str = typer.Option(..., "--db"),
    data_root: str = typer.Option(..., "--data-root"),
    conflict_id: str = typer.Option(..., "--conflict-id"),
    actor: str = typer.Option(..., "--actor"),
    reason: str = typer.Option(..., "--reason"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    confirm: bool = typer.Option(False, "--confirm"),
) -> None:
    """Resolve one open pending conflict across owners with append-only audit."""
    try:
        payload = _conflicts_resolve_impl(
            db, data_root, conflict_id, actor, reason, dry_run, confirm
        )
    except Exception as exc:
        _emit_error("conflicts-resolve", exc)
    _emit_ok(payload)
