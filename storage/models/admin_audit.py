"""Append-only administrative audit ORM model (V7)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DDL, CheckConstraint, DateTime, Index, Text, event
from sqlalchemy.orm import Mapped, mapped_column

from storage.base import Base

_SHAPE_CHECK = (
    "(action = 'owner_transfer' AND record_type IN ('fact','decision','belief') "
    "AND record_id IS NOT NULL AND old_owner IS NOT NULL AND new_owner IS NOT NULL "
    "AND old_version IS NOT NULL AND conflict_id IS NULL) OR "
    "(action = 'conflict_resolve' AND record_type IS NULL AND record_id IS NULL "
    "AND old_owner IS NULL AND new_owner IS NULL AND old_version IS NULL "
    "AND conflict_id IS NOT NULL)"
)


class AdminAuditORM(Base):
    """Append-only audit row for local administrative transfers and resolves."""

    __tablename__ = "admin_audit"
    __table_args__ = (
        CheckConstraint(
            "action IN ('owner_transfer','conflict_resolve')", name="ck_admin_audit_action"
        ),
        CheckConstraint(_SHAPE_CHECK, name="ck_admin_audit_shape"),
        CheckConstraint(
            "record_type IS NULL OR record_type IN ('fact','decision','belief')",
            name="ck_admin_audit_record_type",
        ),
        CheckConstraint("length(actor) BETWEEN 1 AND 128", name="ck_admin_audit_actor"),
        CheckConstraint("length(reason) BETWEEN 1 AND 1024", name="ck_admin_audit_reason"),
        Index("ix_admin_audit_record", "record_type", "record_id"),
        Index("ix_admin_audit_conflict", "conflict_id"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    batch_id: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    actor: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    record_type: Mapped[str | None] = mapped_column(Text, nullable=True)
    record_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    old_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    new_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    old_version: Mapped[str | None] = mapped_column(Text, nullable=True)
    conflict_id: Mapped[str | None] = mapped_column(Text, nullable=True)


event.listen(
    AdminAuditORM.__table__,
    "after_create",
    DDL(
        "CREATE TRIGGER admin_audit_no_update BEFORE UPDATE ON admin_audit "
        "BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END"
    ).execute_if(dialect="sqlite"),
)
event.listen(
    AdminAuditORM.__table__,
    "after_create",
    DDL(
        "CREATE TRIGGER admin_audit_no_delete BEFORE DELETE ON admin_audit "
        "BEGIN SELECT RAISE(ABORT, 'admin_audit is append-only'); END"
    ).execute_if(dialect="sqlite"),
)
