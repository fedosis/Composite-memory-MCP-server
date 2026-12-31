"""Canonical tag registry ORM models."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Text
from sqlalchemy.orm import Mapped, mapped_column

from storage.base import Base, utcnow


class TagORM(Base):
    __tablename__ = "tags"
    __table_args__ = (Index("ix_tags_normalized_name", "normalized_name"),)
    id: Mapped[str] = mapped_column(Text, primary_key=True)
    canonical_name: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    normalized_name: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class TagAliasORM(Base):
    __tablename__ = "tag_aliases"
    __table_args__ = (
        Index("uq_tag_aliases_alias", "alias", unique=True),
        Index("ix_tag_aliases_normalized_alias", "normalized_alias"),
    )
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)
    alias: Mapped[str] = mapped_column(Text, primary_key=True)
    normalized_alias: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class BeliefTagORM(Base):
    __tablename__ = "belief_tags"
    __table_args__ = (Index("ix_belief_tags_tag_id_belief_id", "tag_id", "belief_id"),)
    belief_id: Mapped[str] = mapped_column(Text, ForeignKey("beliefs.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)


class FactTagORM(Base):
    __tablename__ = "fact_tags"
    __table_args__ = (Index("ix_fact_tags_tag_id_fact_id", "tag_id", "fact_id"),)
    fact_id: Mapped[str] = mapped_column(Text, ForeignKey("facts.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)


class DecisionTagORM(Base):
    __tablename__ = "decision_tags"
    __table_args__ = (Index("ix_decision_tags_tag_id_decision_id", "tag_id", "decision_id"),)
    decision_id: Mapped[str] = mapped_column(Text, ForeignKey("decisions.id"), primary_key=True)
    tag_id: Mapped[str] = mapped_column(Text, ForeignKey("tags.id"), primary_key=True)
