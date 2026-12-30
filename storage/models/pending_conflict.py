"""Pending owner-conflict ORM model."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, Text
from sqlalchemy.orm import Mapped, mapped_column

from storage.base import Base


class PendingConflictORM(Base):
    """Durable pending conflict between a common fact and a profile fact."""

    __tablename__ = "pending_conflicts"
    __table_args__ = (
        Index(
            "uq_pending_conflicts_pair_rule",
            "kind",
            "common_record_id",
            "profile_record_id",
            "rule",
            unique=True,
        ),
        Index("ix_pending_conflicts_profile_owner_status", "profile_owner", "status"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    kind: Mapped[str] = mapped_column(Text, nullable=False)
    common_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    profile_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    profile_owner: Mapped[str] = mapped_column(Text, nullable=False)
    rule: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(
        Text, CheckConstraint("status IN ('open','resolved')"), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
