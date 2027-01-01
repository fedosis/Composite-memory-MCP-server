"""Ingestion service — transactional boundary for memory writes.

Ensures fact/decision/skill + receipt + outbox entry are committed atomically.
Per CMMS-001: replaces the old pattern of N separate transactions per ingestion
with a single transaction via session.begin().

Card 003: Learn-to-Belief Bridge — optional belief extraction after the
main transaction, using a separate session for belief CRUD.
"""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Mapping, Optional
from uuid import uuid4

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from storage.dedup import decision_dedup_key, fact_dedup_key
from storage.models.belief import BeliefORM
from storage.outbox import OutboxRepository
from storage.repositories import (
    BeliefRepository,
    ConflictRepository,
    DecisionRepository,
    EvidenceRepository,
    FactRepository,
    ReceiptRepository,
    RelationRepository,
    SkillRepository,
    TagRepository,
)
from storage.repositories.lifecycle_repo import normalize_version

from memory_server.extractors.belief_extractor import BeliefExtractor
from memory_server.extractors.decision_extractor import DecisionExtractor
from memory_server.extractors.fact_extractor import FactExtractor
from memory_server.extractors.llm_response import ExtractedResult, validate_llm_result
from memory_server.extractors.noise_filter import filter_facts
from memory_server.extractors.skill_extractor import SkillExtractor
from memory_server.models import (
    Belief,
    Decision,
    Evidence,
    Fact,
    MemoryReceipt,
    Skill,
    VerificationStatus,
)

if TYPE_CHECKING:
    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.application.remote_ingestion import LearnPlan

logger = logging.getLogger(__name__)

# LLM-mode confidence gate (D2). Card B replaces this default with resolved
# config; the value is also the default of the llm_confidence_gate kwarg.
LLM_CONFIDENCE_GATE = 0.7


def _safe_confidence(value: Any, default: float = 0.5) -> float:
    """Coerce an extraction-confidence value to a finite [0, 1] number.

    Booleans and malformed/non-finite values fall back to ``default`` so a
    bad extractor artifact can never abort the write transaction.
    """
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return max(0.0, min(1.0, float(value)))
    return default


def _valid_skill_purpose(value: Any) -> str:
    """Return a stripped non-empty purpose string, or '' when unusable."""
    if isinstance(value, str):
        return value.strip()
    return ""


def _valid_skill_steps(value: Any) -> list[str]:
    """Return a clean list of non-empty string steps, or [] when unusable.

    The Skill model requires ``steps: min_length=1``; an entry with no
    recognizable step must be skipped BEFORE the constructor so a malformed
    skill can never crash learn() (SVC-3).
    """
    if not isinstance(value, list):
        return []
    steps: list[str] = []
    for item in value:
        if isinstance(item, str) and item.strip():
            steps.append(item.strip())
    return steps


async def reinforce_memory_item(
    session: AsyncSession, *, memory_type: str, item_id: str,
    new_confidence: float, source: str,
    previous_confidence: float | None = None,
) -> tuple[Fact | Decision, MemoryReceipt]:
    if memory_type == "fact":
        item_repo = FactRepository(session)
    elif memory_type == "decision":
        item_repo = DecisionRepository(session)
    else:
        raise ValueError(f"unsupported memory_type: {memory_type!r}")
    persisted = await item_repo.get(item_id)
    if persisted is None:
        raise LookupError(f"memory item not found: {memory_type}/{item_id}")
    old = persisted.confidence
    if previous_confidence is not None and previous_confidence != old:
        raise ValueError("stale reinforcement caller value")
    top = max(old, new_confidence)
    now = datetime.now(timezone.utc)
    if memory_type == "fact":
        version = int(persisted.version) + 1
    else:
        major, middle, patch = (int(x) for x in persisted.version.split("."))
        version = f"{major}.{middle + 1}.{patch}"
    stored_item = await item_repo.update(
        item_id, confidence=top, updated_at=now, version=version
    )
    if stored_item is None:
        raise RuntimeError(f"memory item disappeared during update: {item_id}")
    receipt_repo = ReceiptRepository(session)
    receipt = await receipt_repo.get(item_id)
    if receipt is None:
        receipt = await receipt_repo.create(MemoryReceipt(
            id=item_id, memory_type=memory_type, source=source,
            created_by="learn", timestamp=now, confidence=top,
            verification_status=VerificationStatus.CANDIDATE, history=[],
        ))
    entry = {"confidence": top, "kind": "reinforce", "source": source,
             "previous_confidence": old, "timestamp": now.isoformat()}
    history = [*receipt.history, entry]
    stored_receipt = await receipt_repo.update(
        item_id, confidence=top, source=source, updated_at=now, history=history,
    )
    if stored_receipt is None:
        raise RuntimeError(f"receipt disappeared during update: {item_id}")
    fresh_item = await item_repo.get(item_id)
    fresh_receipt = await receipt_repo.get(item_id)
    if fresh_item is None or fresh_receipt is None:
        raise RuntimeError(f"reinforcement reload failed: {item_id}")
    if fresh_receipt.history[-1] != entry:
        raise RuntimeError(f"reinforcement receipt mismatch: {item_id}")
    return fresh_item, fresh_receipt


async def reinforce_belief_item(
    session: AsyncSession,
    *,
    proposition: str,
    new_confidence: float,
    source: str,
    parsed_sources: list[dict[str, Any]] | None = None,
    parsed_tags: list[str] | None = None,
    owner: str | None = None,
    tag_ids: list[str] | None = None,
    tag_names: list[str] | None = None,
) -> tuple[Belief, MemoryReceipt] | None:
    """Reinforce an existing active belief inside the caller's UoW.

    Returns ``None`` when no exact active match exists, so callers can fall
    through to the normal create path without opening a second session.
    """
    belief_repo = BeliefRepository(session)
    match = await belief_repo.find_active_exact(proposition, owner=owner)
    if match is None:
        return None

    old_confidence = match.confidence
    top_confidence = max(0.0, min(1.0, (old_confidence + new_confidence) / 2))
    now = datetime.now(timezone.utc)

    from storage.repositories.lifecycle_repo import LifecycleRepository

    await LifecycleRepository(session).transition(
        belief_repo,
        memory_id=match.id,
        memory_type="belief",
        from_state=match.lifecycle_state,
        to_state=match.lifecycle_state,
        expected_version=match.version,
        confidence=top_confidence,
        reason="Belief reinforced",
        triggered_by=source,
    )
    belief_orm = await session.get(BeliefORM, match.id)
    if belief_orm is None:
        raise RuntimeError(f"belief disappeared during reinforcement: {match.id}")

    belief_orm.confidence = top_confidence
    if tag_ids is not None or tag_names is not None:
        canonical_names = list(dict.fromkeys(tag_names or []))
        merged_tags = list(belief_orm.tags or [])
        for tag in canonical_names:
            if tag not in merged_tags:
                merged_tags.append(tag)
        belief_orm.tags = merged_tags
        if tag_ids:
            await TagRepository(session).set_membership(match.id, tag_ids)
    elif parsed_tags:
        merged_tags = list(belief_orm.tags or [])
        for tag in parsed_tags:
            if tag not in merged_tags:
                merged_tags.append(tag)
        belief_orm.tags = merged_tags
    if parsed_sources:
        merged_source_ids = list(belief_orm.source_ids or [])
        for entry in parsed_sources:
            if not isinstance(entry, dict):
                continue
            source_id = entry.get("source_id")
            if source_id and source_id not in merged_source_ids:
                merged_source_ids.append(source_id)
        belief_orm.source_ids = merged_source_ids
    await session.flush()
    await belief_repo.update_reinforced_at(match.id)

    receipt_repo = ReceiptRepository(session)
    receipt = await receipt_repo.get(match.id)
    history_entry: dict[str, Any] = {
        "confidence": top_confidence,
        "kind": "reinforce",
        "source": source,
        "previous_confidence": old_confidence,
        "timestamp": now.isoformat(),
    }
    if parsed_sources:
        history_entry["parsed_sources"] = parsed_sources
    if parsed_tags:
        history_entry["parsed_tags"] = parsed_tags

    history = [*receipt.history, history_entry] if receipt is not None else [history_entry]
    if receipt is None:
        await receipt_repo.create(
            MemoryReceipt(
                id=match.id,
                memory_type="belief",
                source=source,
                created_by=source,
                timestamp=now,
                confidence=top_confidence,
                history=[],
            )
        )

    stored_receipt = await receipt_repo.update(
        match.id,
        confidence=top_confidence,
        source=source,
        updated_at=now,
        history=history,
    )
    fresh_belief = await belief_repo.get_by_id(match.id)
    fresh_receipt = await receipt_repo.get(match.id)
    if fresh_belief is None or stored_receipt is None or fresh_receipt is None:
        raise RuntimeError(f"belief reinforcement reload failed: {match.id}")
    evidence_repo = EvidenceRepository(session)
    for entry in parsed_sources or []:
        await evidence_repo.create(Evidence(
            belief_id=match.id,
            source_type=entry.get("source_type", "observation"),
            source_id=entry.get("source_id", ""),
            weight=entry.get("weight", 0.5),
            contributor=source,
        ))
    await OutboxRepository(session).add_entry(
        record_type="belief", record_id=match.id, operation="index_belief",
        payload={"proposition": fresh_belief.proposition,
                 "confidence": fresh_belief.confidence,
                 "tags": fresh_belief.tags, "source": fresh_belief.source},
    )
    return fresh_belief, fresh_receipt


def _validate_remember_inputs(subject, predicate, object, confidence) -> None:
    if not subject:
        raise ValueError("'subject' is required and cannot be empty")
    if not predicate:
        raise ValueError("'predicate' is required and cannot be empty")
    if not object:
        raise ValueError("'object' is required and cannot be empty")
    if confidence < 0.0 or confidence > 1.0:
        raise ValueError(f"'confidence' must be between 0.0 and 1.0, got {confidence}")


def _owner_scope(owner: str | None) -> dict[str, str]:
    """Pass an owner partition only when identified; the default partition is common."""
    return {"owner": owner} if owner is not None else {}


async def _record_fact_conflicts(session: AsyncSession, fact: Fact) -> None:
    """Insert pending conflict rows for a stored fact in the caller's transaction."""
    await ConflictRepository(session).record_fact_write(
        fact_id=fact.id,
        subject=fact.subject,
        predicate=fact.predicate,
        object=fact.object,
        owner=getattr(fact, "_owner", None),
    )


async def _resolve_learn_tags(tag_repo: TagRepository, raw_tags: list[str] | None) -> tuple[list[str], list[str]]:
    tag_ids: list[str] = []
    names: list[str] = []
    for raw in raw_tags or []:
        if not isinstance(raw, str) or not raw.strip():
            logger.warning("Dropped unresolved extracted belief tag %r (status=invalid)", raw)
            continue
        res = await tag_repo.resolve(raw)
        if res.status != "match":
            logger.warning("Dropped unresolved extracted belief tag %r (status=%s)", raw, res.status)
            continue
        if res.tag.id not in tag_ids:
            tag_ids.append(res.tag.id)
        if res.tag.canonical_name not in names:
            names.append(res.tag.canonical_name)
    return tag_ids, names


class MemoryIngestionService:
    """Transactional service for memory ingestion (remember + learn).

    All writes within a single call happen inside one database transaction.
    If any part fails, the entire operation rolls back — no orphaned data.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        max_active_beliefs: int | None = None,
        native_submitter=None,
    ) -> None:
        """Bind the session factory and capture the belief soft limit once.

        ``None`` means "not injected": the ambient value is captured HERE, at
        construction (legacy default preserved), and never consulted again.
        An explicit value is used verbatim. The positional-only usage
        ``MemoryIngestionService(provider._session_factory)`` stays
        source-compatible (``api/remember.py:98``, ``api/learn.py:57`` and the
        ``tests/test_llm_extraction.py`` call sites).
        """
        self._session_factory = session_factory
        if max_active_beliefs is None:
            from memory_server.settings import get_settings

            max_active_beliefs = get_settings().max_active_beliefs
        self._max_active_beliefs = max_active_beliefs
        self._native_submitter = native_submitter

    async def remember(
        self,
        subject: str,
        predicate: str,
        object: str,
        confidence: float = 1.0,
        source: str = "user",
        metadata: dict[str, Any] | None = None,
        *,
        caller_identity: DirectCallerIdentity | None = None,
        tags: list[str] | None = None,
    ) -> dict:
        """Store a fact + receipt + outbox entry in a single transaction.

        Args:
            subject: The subject of the fact (required, non-empty).
            predicate: The predicate/relation (required, non-empty).
            object: The object of the fact (required, non-empty).
            confidence: Confidence score 0.0-1.0 (default 1.0).
            source: Source identifier (default "user").
            metadata: Optional extra metadata (stored in receipt history).

        Returns:
            Dict with 'receipt' (MemoryReceipt) and 'fact' (Fact).

        Raises:
            ValueError: If subject, predicate, or object are empty, or
                        confidence is outside [0, 1].
        """
        _validate_remember_inputs(subject, predicate, object, confidence)
        async with self._session_factory() as session:
            async with session.begin():
                kwargs = dict(
                    subject=subject,
                    predicate=predicate,
                    object=object,
                    confidence=confidence,
                    source=source,
                    metadata=metadata,
                    caller_identity=caller_identity,
                )
                if tags:
                    kwargs["tags"] = tags
                return await self.remember_in_session(session, **kwargs)

    async def remember_in_session(
        self,
        session: AsyncSession,
        *,
        subject: str,
        predicate: str,
        object: str,
        confidence: float = 1.0,
        source: str = "user",
        metadata: dict[str, Any] | None = None,
        caller_identity: DirectCallerIdentity | None = None,
        tags: list[str] | None = None,
    ) -> dict:
        """Write using only the caller's session, without commit or external effects."""
        _validate_remember_inputs(subject, predicate, object, confidence)
        tag_repo = TagRepository(session)
        tag_ids: list[str] = []
        if tags:
            tag_ids, _ = await tag_repo.resolve_many_strict(tags)
        now = datetime.now(timezone.utc)
        fact_id = str(uuid4())
        owner = caller_identity.canonical if caller_identity is not None else None

        fact_repo = FactRepository(session)
        existing = await fact_repo.find_existing(subject, predicate, object, **_owner_scope(owner))
        if existing is not None:
            stored_fact, stored_receipt = await reinforce_memory_item(
                session,
                memory_type="fact",
                item_id=existing.id,
                new_confidence=confidence,
                source=source,
                previous_confidence=existing.confidence,
            )
            await _record_fact_conflicts(session, stored_fact)
            if tag_ids:
                await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
            return {"receipt": stored_receipt, "fact": stored_fact}

        # Create fact. The savepoint makes a concurrent duplicate
        # recoverable without aborting the caller's outer UoW.
        fact = Fact(
            id=fact_id,
            subject=subject,
            predicate=predicate,
            object=object,
            dedup_key=fact_dedup_key(subject, predicate, object),
            confidence=confidence,
            source=source,
            created_at=now,
        )
        if caller_identity is not None:
            fact.creator = caller_identity.canonical
            fact._owner = caller_identity.canonical
            fact._creator_kind = "known_identity"

        if session.get_bind().dialect.name == "sqlite":
            connection = await session.connection()
            raw = await connection.get_raw_connection()
            # SQLite's logical transaction need not enclose a SAVEPOINT. Start
            # the physical transaction after the dedup read to avoid a stale WAL snapshot.
            if not raw.dbapi_connection._connection.in_transaction:
                await connection.exec_driver_sql("BEGIN IMMEDIATE")
        try:
            async with session.begin_nested():
                stored_fact = await fact_repo.create(fact)
                if tag_ids:
                    await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
        except IntegrityError as exc:
            expected_message = (
                "UNIQUE constraint failed: facts.owner, facts.dedup_key"
                if owner is not None
                else "UNIQUE constraint failed: facts.dedup_key"
            )
            if (
                getattr(exc.orig, "sqlite_errorname", None) != "SQLITE_CONSTRAINT_UNIQUE"
                or str(exc.orig) != expected_message
            ):
                raise
            keeper = await fact_repo.find_existing(subject, predicate, object, owner=owner)
            if keeper is None or keeper._owner != owner or keeper.dedup_key != fact.dedup_key:
                raise
            stored_fact, stored_receipt = await reinforce_memory_item(
                session,
                memory_type="fact",
                item_id=keeper.id,
                new_confidence=confidence,
                source=source,
                previous_confidence=keeper.confidence,
            )
            await _record_fact_conflicts(session, stored_fact)
            if tag_ids:
                await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
            return {"receipt": stored_receipt, "fact": stored_fact}

        # Create receipt
        receipt_history: list[dict[str, Any]] = []
        if metadata:
            receipt_history.append({"metadata": metadata, "timestamp": now.isoformat()})
        receipt = MemoryReceipt(
            id=fact_id,
            memory_type="fact",
            source=source,
            created_by="user",
            timestamp=now,
            confidence=confidence,
            verification_status=VerificationStatus.CANDIDATE,
            history=receipt_history,
        )
        receipt_repo = ReceiptRepository(session)
        stored_receipt = await receipt_repo.create(receipt)

        relation_entries: list[dict[str, Any]] = []
        evidence_metadata = metadata.get("evidence") if metadata else None
        derived_from = evidence_metadata.get("derived_from") if isinstance(evidence_metadata, dict) else None
        if derived_from:
            relation_entries = [
                {
                    "source_id": fact_id,
                    "target_id": parent_id,
                    "relation_type": "derived_from",
                }
                for parent_id in derived_from
            ]
            relation_repo = RelationRepository(session)
            for entry in relation_entries:
                await relation_repo.create(
                    source_id=entry["source_id"],
                    target_id=entry["target_id"],
                    relation_type=entry["relation_type"],
                )

        # Write outbox entry (same transaction!)
        outbox_repo = OutboxRepository(session)
        await outbox_repo.add_entry(
            record_type="fact",
            record_id=fact_id,
            operation="index_fact",
            payload={
                "subject": subject,
                "predicate": predicate,
                "object": object,
                "source": source,
            },
        )
        await _record_fact_conflicts(session, stored_fact)
        return {"receipt": stored_receipt, "fact": stored_fact}

    async def learn(
        self,
        text: str,
        source: str = "user",
        extract_beliefs: bool = False,
        min_belief_confidence: float = 0.6,
        llm_extractor: Optional[Callable[[str], object]] = None,
        llm_timeout_seconds: float = 15.0,
        llm_max_input_chars: int = 8000,
        llm_confidence_gate: float = LLM_CONFIDENCE_GATE,
        caller_identity: DirectCallerIdentity | None = None,
        tags: list[str] | None = None,
    ) -> dict:
        """Extract and store facts, decisions, skills in one transaction.

        Runs FactExtractor, DecisionExtractor, and SkillExtractor on the
        input text, then stores all extracted items + receipts + outbox
        entries in a single database transaction.

        When extract_beliefs=True, also runs BeliefExtractor AFTER the
        main transaction (outside its scope) and creates or reinforces
        beliefs with evidence linked to extracted facts.

        Args:
            text: Natural language text to analyze and extract knowledge from.
            source: Source identifier (default "user").
            extract_beliefs: If True, also extract and store beliefs (default False).
            min_belief_confidence: Minimum confidence to create a belief (default 0.6).
            llm_extractor: Optional callable(text) performing ONE combined
                LLM extraction per call. When provided and its result
                validates (A1 validate_llm_result), the SAME validated
                combined result feeds both FactExtractor and DecisionExtractor
                through their DI closures — one callable invocation per
                learn(); neither extractor re-invokes the callable. Any
                failure (callable exception, timeout, validator exception,
                malformed kwargs, or a None/invalid result) falls back to
                regex extraction for the batch and NEVER crashes the write
                path. The callable runs in a worker thread bounded by
                llm_timeout_seconds; the worker thread is NOT cancellable and
                may finish AFTER learn() returns (thread-may-finish-later) —
                its late result is discarded.
            llm_timeout_seconds: Outer timeout for the LLM call (default 15.0).
                Values <= 0 or non-finite (NaN/Inf) disable the LLM path for
                the batch (callable NOT invoked) with a warning + regex
                fallback; malformed types (str/None/bool) also degrade to
                regex fallback. Callers SHOULD pass a valid finite positive
                number.
            llm_max_input_chars: Tail truncation of the text passed to the
                callable (default 8000 — keeps the most recent content).
                A non-positive value disables truncation (full text passed).
                The extractors always run on the FULL text; only the callable
                input is truncated. Non-int types (str/float/None/bool)
                degrade to regex fallback; callers SHOULD pass a valid int.
            llm_confidence_gate: LLM-mode confidence gate (default 0.7).
                In LLM mode the extractors consume ONLY the validated LLM
                lists (the regex pass is skipped via include_regex=False,
                so regex items never enter the list) and every item below
                the gate is dropped. A non-finite gate (NaN/Inf) drops
                every item (nothing passes an undefined threshold) without
                crashing; pure regex mode is unaffected (no gate applies —
                regex confidence stays 0.5).

        Returns:
            Dict with keys: facts, decisions, skills, beliefs, receipts.
        """
        facts_result: list[dict] = []
        decisions_result: list[dict] = []
        skills_result: list[dict] = []
        beliefs_result: list[dict] = []
        receipts: list[dict] = []
        owner = caller_identity.canonical if caller_identity is not None else None

        if not text or not text.strip():
            return {
                "facts": facts_result,
                "decisions": decisions_result,
                "skills": skills_result,
                "beliefs": beliefs_result,
                "receipts": receipts,
            }

        # --- LLM extraction boundary (D1) ---
        # ONE combined call per learn() when an LLM extractor is configured.
        # Bounded-input computation and parameter validation live INSIDE this
        # boundary: malformed kwargs can never crash learn() — they degrade
        # to warning + regex fallback exactly like a callable exception. The
        # catch is STRICTLY scoped to the call+validation block; DB writes,
        # receipts, outbox, and belief loops below are never covered by it.
        llm_result: Optional[ExtractedResult] = None
        if llm_extractor is not None:
            try:
                if isinstance(llm_max_input_chars, bool) or not isinstance(
                    llm_max_input_chars, int
                ):
                    raise TypeError(
                        f"llm_max_input_chars must be int, got {type(llm_max_input_chars).__name__}"
                    )
                call_text = (
                    text[-llm_max_input_chars:] if llm_max_input_chars > 0 else text
                )
                if isinstance(llm_timeout_seconds, bool) or not isinstance(
                    llm_timeout_seconds, (int, float)
                ):
                    raise TypeError(
                        f"llm_timeout_seconds must be int or float, got {type(llm_timeout_seconds).__name__}"
                    )
                timeout = float(llm_timeout_seconds)
                if not math.isfinite(timeout) or timeout <= 0:
                    raise ValueError(
                        f"llm_timeout_seconds must be finite and > 0, got {llm_timeout_seconds!r}"
                    )
                async def _invoke_llm():
                    submitter = self._native_submitter
                    if submitter is None:
                        return await asyncio.to_thread(llm_extractor, call_text)
                    handle = await submitter(llm_extractor, call_text, kind="extract-llm")
                    return await handle.result()

                raw = await asyncio.wait_for(_invoke_llm(), timeout=timeout)
                # Validation sits INSIDE the guarded path: a validator
                # exception falls back to regex exactly like a callable
                # exception (review #1).
                if isinstance(raw, ExtractedResult):
                    llm_result = raw
                else:
                    llm_result = validate_llm_result(raw)
            except (asyncio.TimeoutError, TimeoutError):
                logger.warning(
                    "LLM extraction timed out after %.1fs — regex fallback for this batch",
                    timeout,
                )
            except Exception:
                logger.exception("LLM extraction failed — regex fallback for this batch")
            else:
                if llm_result is None:
                    logger.warning(
                        "LLM extraction returned an invalid response — regex fallback for this batch"
                    )

        # llm_mode = the callable produced a VALID combined result. Both DI
        # closures close over the SAME validated llm_result (cell capture —
        # pinned structurally by tests); list(...) adapts the frozen tuple to
        # the extractors' list[dict] DI contract. Neither closure re-invokes
        # the callable. In LLM mode extract() is driven with
        # include_regex=False: ONLY the validated LLM lists (possibly empty)
        # are consumed, so the regex pass contributes no items regardless of
        # llm_confidence_gate (SPEC AC3).
        llm_mode = llm_result is not None
        now = datetime.now(timezone.utc)

        # Run all extractors first (no DB writes yet)
        fact_extractor = FactExtractor(
            llm_extractor=(lambda _t: list(llm_result.facts)) if llm_mode else None
        )
        extracted_facts = fact_extractor.extract(text, include_regex=not llm_mode)

        decision_extractor = DecisionExtractor(
            llm_extractor=(lambda _t: list(llm_result.decisions)) if llm_mode else None
        )
        extracted_decisions = decision_extractor.extract(text, include_regex=not llm_mode)

        skill_extractor = SkillExtractor()
        extracted_skills = skill_extractor.extract(text)

        # A1 noise filter runs in BOTH modes (A1 contract; facts side — the
        # only A1-provided filter). Then the LLM-mode confidence gate: in
        # LLM mode the extracted lists already contain ONLY validated LLM
        # items (regex skipped via include_regex=False), so the gate filters
        # LLM items only; pure regex mode is unchanged (0.5, no gate).
        extracted_facts = filter_facts(extracted_facts)

        if llm_mode:
            extracted_facts = [
                f
                for f in extracted_facts
                if f.get("confidence", 0.0) >= llm_confidence_gate
            ]
            extracted_decisions = [
                d
                for d in extracted_decisions
                if d.get("confidence", 0.0) >= llm_confidence_gate
            ]

        # Write everything in one transaction
        async with self._session_factory() as session:
            async with session.begin():
                fact_repo = FactRepository(session)
                decision_repo = DecisionRepository(session)
                skill_repo = SkillRepository(session)
                receipt_repo = ReceiptRepository(session)
                outbox_repo = OutboxRepository(session)
                tag_repo = TagRepository(session)
                tag_ids: list[str] = []
                if tags:
                    tag_ids, _ = await tag_repo.resolve_many_learn(tags)

                created_facts: list[Fact] = []

                for ef in extracted_facts:
                    subject, predicate, object = (
                        ef.get(k, "") for k in ("subject", "predicate", "object")
                    )
                    existing = await fact_repo.find_existing(subject, predicate, object, **_owner_scope(owner))
                    if existing is not None:
                        stored_fact, stored_receipt = await reinforce_memory_item(
                            session,
                            memory_type="fact",
                            item_id=existing.id,
                            new_confidence=_safe_confidence(
                                ef.get("confidence", 0.5)
                            ),
                            source=source,
                            previous_confidence=existing.confidence,
                        )
                        await _record_fact_conflicts(session, stored_fact)
                        if tag_ids:
                            await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
                        facts_result.append({
                            "receipt": stored_receipt.model_dump(mode="json"),
                            "item": stored_fact.model_dump(mode="json"),
                        })
                        receipts.append(stored_receipt.model_dump(mode="json"))
                        continue
                    fact_id = str(uuid4())
                    dedup_key = fact_dedup_key(subject, predicate, object)
                    fact_conf = _safe_confidence(ef.get("confidence", 0.5))
                    fact = Fact(
                        id=fact_id,
                        subject=subject,
                        predicate=predicate,
                        object=object,
                        dedup_key=dedup_key,
                        confidence=fact_conf,
                        source=source,
                        creator=owner or source,
                        created_at=now,
                    )
                    if owner is not None:
                        fact._owner = owner
                        fact._creator_kind = "known_identity"
                    try:
                        async with session.begin_nested():
                            stored_fact = await fact_repo.create(fact)
                            if tag_ids:
                                await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
                    except IntegrityError as exc:
                        expected_message = (
                            "UNIQUE constraint failed: facts.owner, facts.dedup_key"
                            if owner is not None
                            else "UNIQUE constraint failed: facts.dedup_key"
                        )
                        if (
                            getattr(exc.orig, "sqlite_errorname", None) != "SQLITE_CONSTRAINT_UNIQUE"
                            or str(exc.orig) != expected_message
                        ):
                            raise
                        logger.debug(
                            "Concurrent duplicate fact insert for "
                            "(subject=%r, predicate=%r, object=%r) — unique index "
                            "fired, treating as duplicate (race loser)",
                            subject,
                            predicate,
                            object,
                        )
                        keeper_fact = await fact_repo.find_existing(
                            subject, predicate, object, **_owner_scope(owner)
                        )
                        if keeper_fact is None:
                            raise RuntimeError("fact dedup race lost but keeper could not be reloaded")
                        if keeper_fact._owner != owner or keeper_fact.dedup_key != fact.dedup_key:
                            raise
                        stored_fact, stored_receipt = await reinforce_memory_item(
                            session,
                            memory_type="fact",
                            item_id=keeper_fact.id,
                            new_confidence=_safe_confidence(
                                ef.get("confidence", 0.5)
                            ),
                            source=source,
                            previous_confidence=keeper_fact.confidence,
                        )
                        await _record_fact_conflicts(session, stored_fact)
                        if tag_ids:
                            await tag_repo.set_fact_membership(stored_fact.id, tag_ids)
                        facts_result.append({
                            "receipt": stored_receipt.model_dump(mode="json"),
                            "item": stored_fact.model_dump(mode="json"),
                        })
                        receipts.append(stored_receipt.model_dump(mode="json"))
                        created_facts.append(stored_fact)
                        continue
                    created_facts.append(stored_fact)

                    receipt = MemoryReceipt(
                        id=stored_fact.id,
                        memory_type="fact",
                        source=source,
                        created_by="learn",
                        timestamp=now,
                        confidence=fact_conf,
                        verification_status=VerificationStatus.CANDIDATE,
                    )
                    stored_receipt = await receipt_repo.create(receipt)

                    await outbox_repo.add_entry(
                        record_type="fact",
                        record_id=stored_fact.id,
                        operation="index_fact",
                        payload={
                            "subject": ef.get("subject", ""),
                            "predicate": ef.get("predicate", ""),
                            "object": ef.get("object", ""),
                            "source": source,
                        },
                    )
                    await _record_fact_conflicts(session, stored_fact)

                    facts_result.append({
                        "receipt": stored_receipt.model_dump(mode="json"),
                        "item": stored_fact.model_dump(mode="json"),
                    })
                    receipts.append(stored_receipt.model_dump(mode="json"))

                for ed in extracted_decisions:
                    # N3: LLM extractors may emit an explicit None instead of a
                    # missing key — coerce so the dedup key never crashes and
                    # Decision(choice=None) can't abort the transaction.
                    context = (ed.get("context") or "").strip()
                    choice = ed.get("choice") or ""

                    # Dedup: skip when an ACTIVE decision with the same
                    # NORMALIZED (context, choice) key already exists. The key
                    # is (context.strip(), whitespace-collapsed 200-char prefix
                    # of choice) — identical to the read-path collapse in
                    # get_context.py and the DB partial unique index, so
                    # near-duplicate variants of the same decision (e.g. a
                    # growing parenthetical in `choice`) collapse too (W1).
                    # Matching is deliberately cross-source — the same real
                    # decision is re-ingested under different hermes_turn_*
                    # session prefixes. Only ACTIVE rows participate (W3): a
                    # rejected/archived row must not permanently block
                    # re-ingestion of the same decision.
                    existing = await decision_repo.find_existing(
                        context=context, choice=choice, **_owner_scope(owner)
                    )
                    if existing is not None:
                        logger.debug(
                            "Skipping duplicate decision (context=%r, choice=%r): "
                            "existing id=%s source=%s confidence=%s",
                            context,
                            choice,
                            existing.id,
                            existing.source,
                            existing.confidence,
                        )
                        continue

                    decision_id = str(uuid4())
                    decision_conf = _safe_confidence(ed.get("confidence", 0.5))
                    decision = Decision(
                        id=decision_id,
                        context=context,
                        choice=choice,
                        rejected_alternatives=ed.get("alternatives", []),
                        reason=ed.get("reason", ""),
                        source=source,
                        creator=owner or source,
                        confidence=decision_conf,
                        created_at=now,
                    )
                    if owner is not None:
                        decision._owner = owner
                        decision._creator_kind = "known_identity"
                    try:
                        # B1: two concurrent learn() calls can both pass
                        # find_existing() before either commits. The partial
                        # unique index on (context, dedup_key) makes the second
                        # insert fail; the savepoint lets us roll back just the
                        # losing insert (not the whole transaction) and treat
                        # it as a duplicate — no new row, receipt, or outbox
                        # entry.
                        async with session.begin_nested():
                            stored_decision = await decision_repo.create(decision)
                    except IntegrityError as exc:
                        expected_message = (
                            "UNIQUE constraint failed: decisions.owner, decisions.context, decisions.dedup_key"
                            if owner is not None
                            else "UNIQUE constraint failed: decisions.context, decisions.dedup_key"
                        )
                        if (
                            getattr(exc.orig, "sqlite_errorname", None) != "SQLITE_CONSTRAINT_UNIQUE"
                            or str(exc.orig) != expected_message
                        ):
                            raise
                        logger.debug(
                            "Concurrent duplicate decision insert for "
                            "(context=%r, choice=%r) — unique index fired, "
                            "treating as duplicate (race loser)",
                            context,
                            choice,
                        )
                        keeper = await decision_repo.find_existing(
                            context=context, choice=choice, **_owner_scope(owner)
                        )
                        if (
                            keeper is None
                            or keeper._owner != owner
                            or decision_dedup_key(keeper.context, keeper.choice)
                            != decision_dedup_key(context, choice)
                        ):
                            raise
                        continue

                    if tag_ids:
                        await tag_repo.set_decision_membership(stored_decision.id, tag_ids)

                    receipt = MemoryReceipt(
                        id=decision_id,
                        memory_type="decision",
                        source=source,
                        created_by="learn",
                        timestamp=now,
                        confidence=decision_conf,
                        verification_status=VerificationStatus.CANDIDATE,
                    )
                    stored_receipt = await receipt_repo.create(receipt)

                    await outbox_repo.add_entry(
                        record_type="decision",
                        record_id=decision_id,
                        operation="index_decision",
                        payload={
                            "choice": ed.get("choice", ""),
                            "reason": ed.get("reason", ""),
                            "context": ed.get("context", ""),
                        },
                    )

                    decisions_result.append({
                        "receipt": stored_receipt.model_dump(mode="json"),
                        "item": stored_decision.model_dump(mode="json"),
                    })
                    receipts.append(stored_receipt.model_dump(mode="json"))

                for es in extracted_skills:
                    # SVC-3: validate BEFORE the Skill constructor. The model
                    # requires a purpose and at least one string step; a
                    # malformed skill (missing purpose, non-list/empty steps,
                    # non-string items) must be skipped, never crash learn().
                    purpose = _valid_skill_purpose(es.get("purpose"))
                    steps = _valid_skill_steps(es.get("steps"))
                    if not purpose or not steps:
                        logger.debug(
                            "Skipping malformed skill (purpose=%r, steps=%r)",
                            purpose,
                            steps,
                        )
                        continue
                    skill_conf = _safe_confidence(es.get("confidence", 0.5))
                    skill_id = str(uuid4())
                    skill = Skill(
                        id=skill_id,
                        name="",
                        version="1.0.0",
                        purpose=purpose,
                        steps=steps,
                        constraints=_valid_skill_steps(es.get("constraints")),
                        validation=[],
                        # SVC-2: success_rate is the OBSERVED operational
                        # success metric (measured over executions), not the
                        # extraction confidence. A freshly extracted skill has
                        # no observation history, so it stays at the model
                        # default 0.0; the extraction confidence is carried by
                        # Skill.confidence (kept in lockstep with the receipt).
                        success_rate=0.0,
                        source=source,
                        creator=source,
                        confidence=skill_conf,
                        created_at=now,
                    )
                    stored_skill = await skill_repo.create(skill)

                    receipt = MemoryReceipt(
                        id=skill_id,
                        memory_type="skill",
                        source=source,
                        created_by="learn",
                        timestamp=now,
                        confidence=skill_conf,
                        verification_status=VerificationStatus.CANDIDATE,
                    )
                    stored_receipt = await receipt_repo.create(receipt)

                    await outbox_repo.add_entry(
                        record_type="skill",
                        record_id=skill_id,
                        operation="index_skill",
                        payload={
                            "purpose": purpose,
                            "steps": steps,
                        },
                    )

                    skills_result.append({
                        "receipt": stored_receipt.model_dump(mode="json"),
                        "item": stored_skill.model_dump(mode="json"),
                    })
                    receipts.append(stored_receipt.model_dump(mode="json"))

            # Transaction committed here by session.begin() context manager

        # --- Belief extraction (outside the main transaction) ---
        if extract_beliefs:
            try:
                beliefs_result = await self._extract_and_store_beliefs(
                    text=text,
                    source=source,
                    min_belief_confidence=min_belief_confidence,
                    created_facts=created_facts,
                    owner=owner,
                )
            except Exception:
                logger.exception("Belief extraction failed — learn() results still returned")
                # Don't fail — existing learn() results are still valid

        return {
            "facts": facts_result,
            "decisions": decisions_result,
            "skills": skills_result,
            "beliefs": beliefs_result,
            "receipts": receipts,
        }

    async def _extract_and_store_beliefs(
        self,
        text: str,
        source: str,
        min_belief_confidence: float,
        created_facts: list[Fact],
        owner: str | None = None,
    ) -> list[dict]:
        """Extract beliefs from text and store/reinforce them.

        Runs outside the main learn() transaction. Uses its own session
        for belief CRUD. Skips if soft limit (500 active beliefs) is reached.
        """
        beliefs_result: list[dict] = []

        async with self._session_factory() as session:
            belief_repo = BeliefRepository(session)
            ev_repo = EvidenceRepository(session)
            tag_repo = TagRepository(session)

            # 1. Check soft limit (captured once at construction; ambient
            #    MEMORY_SERVER_MAX_ACTIVE_BELIEFS is no longer read here)
            max_active_beliefs = self._max_active_beliefs
            active_beliefs = await belief_repo.search(
                lifecycle_state="active",
                limit=0,
            )
            active_count = len(active_beliefs) if active_beliefs else 0
            if active_count >= max_active_beliefs:
                logger.warning(
                    "Active beliefs (%s) at limit (%s): skipping belief extraction",
                    active_count,
                    max_active_beliefs,
                )
                return beliefs_result

            # 2. Build content-based evidence linking map
            proposition_to_fact_id: dict[str, str] = {}
            for f in created_facts:
                key = f"{f.subject} {f.predicate} {f.object}"
                proposition_to_fact_id[key] = f.id

            # 3. Run BeliefExtractor
            extractor = BeliefExtractor(llm_extractor=None)  # No LLM in service layer
            extracted = await extractor.extract(text)

            # 4. Process each extracted belief
            for eb in extracted:
                if eb.confidence < min_belief_confidence:
                    continue

                # Check for existing active belief (case-insensitive exact match)
                match = await belief_repo.find_active_exact(
                    eb.proposition, owner=owner, limit=100
                )

                if match:
                    # Reinforcement: weighted average confidence
                    new_confidence = max(
                        0.0,
                        min(
                            1.0,
                            (match.confidence * match.version + eb.confidence)
                            / (match.version + 1),
                        ),
                    )
                    await belief_repo.update_confidence(match.id, new_confidence)
                    await belief_repo.update_reinforced_at(match.id)
                    await belief_repo.increment_version(match.id)

                    # Link evidence to reinforced belief
                    actual_source_ids = [
                        proposition_to_fact_id[ref]
                        for ref in eb.source_refs
                        if ref in proposition_to_fact_id
                    ]
                    for fid in actual_source_ids:
                        ev = Evidence(
                            belief_id=match.id,
                            source_type="fact",
                            source_id=fid,
                            weight=eb.confidence,
                            contributor=source,
                        )
                        await ev_repo.create(ev)

                    await session.commit()

                    beliefs_result.append({
                        "belief": match.model_dump(mode="json"),
                        "extracted": eb.model_dump(mode="json"),
                        "reinforced": True,
                    })
                else:
                    # Create new belief
                    tag_ids, canonical_names = await _resolve_learn_tags(tag_repo, eb.tags)
                    belief = Belief(
                        proposition=eb.proposition,
                        confidence=eb.confidence,
                        source=source,
                        tags=canonical_names,
                        creator=owner or source,
                    )
                    if owner is not None:
                        belief._owner = owner
                        belief._creator_kind = "known_identity"

                    # Build evidence from linked facts
                    actual_source_ids = [
                        proposition_to_fact_id[ref]
                        for ref in eb.source_refs
                        if ref in proposition_to_fact_id
                    ]
                    evidence_list = [
                        Evidence(
                            belief_id=belief.id,
                            source_type="fact",
                            source_id=fid,
                            weight=eb.confidence,
                            contributor=source,
                        )
                        for fid in actual_source_ids
                    ]

                    # Create receipt
                    receipt = MemoryReceipt(
                        id=belief.id,
                        memory_type="belief",
                        source=source,
                        created_by="learn",
                        timestamp=datetime.now(timezone.utc),
                        confidence=eb.confidence,
                    )

                    # Store belief + evidence + receipt + outbox in one transaction
                    await belief_repo.create(belief)
                    if tag_ids:
                        await tag_repo.set_membership(belief.id, tag_ids)
                    for ev in evidence_list:
                        ev.belief_id = belief.id
                        await ev_repo.create(ev)

                    receipt_repo = ReceiptRepository(session)
                    await receipt_repo.create(receipt)

                    # Write outbox entry for async indexing
                    outbox_repo = OutboxRepository(session)
                    await outbox_repo.add_entry(
                        record_type="belief",
                        record_id=belief.id,
                        operation="index_belief",
                        payload={
                            "proposition": eb.proposition,
                            "tags": canonical_names,
                            "confidence": eb.confidence,
                            "source": source,
                        },
                    )

                    await session.commit()

                    beliefs_result.append({
                        "belief": belief.model_dump(mode="json"),
                        "extracted": eb.model_dump(mode="json"),
                        "reinforced": False,
                    })

        return beliefs_result


def _find_exact_match(beliefs: list, proposition: str):
    """Case-insensitive exact match for proposition in belief list."""
    norm = proposition.strip().lower()
    for b in beliefs:
        if b.proposition.strip().lower() == norm and b.lifecycle_state == "active":
            return b
    return None


@dataclass
class RemoteLearnWrite:
    """Raw persisted models and IDs produced by one remote learn call.

    Lists contain only rows touched by this invocation; no historical rows are queried.
    """

    facts: list[Fact]
    decisions: list[Decision]
    skills: list[Skill]
    beliefs: list[Belief]
    receipts: list[MemoryReceipt]
    outbox_ids: list[str]
    reinforced_ids: list[str]


async def _outbox(
    session: AsyncSession, ids: list[str], kind: str, record_id: str, operation: str, payload: dict[str, Any]
) -> None:
    """Record the exact outbox row emitted by this UoW."""
    entry = await OutboxRepository(session).add_entry(
        record_type=kind, record_id=record_id, operation=operation, payload=payload
    )
    ids.append(str(entry.id))


class FactVersionError(Exception):
    """A fact CAS failure independent of the remote error adapter."""

    code: str
    details: dict[str, Any]

    def __init__(self, code: str, *, details: dict[str, Any]) -> None:
        self.code = code
        self.details = details
        super().__init__(code)


def check_fact_version(row: Fact, expected_versions: Mapping[str, int]) -> None:
    """Reject missing or stale remote preconditions before a write."""
    item_id = str(row.id)
    if item_id not in expected_versions:
        raise FactVersionError("E_PRECONDITION_REQUIRED", details={"id": item_id})
    actual = normalize_version(row.version)
    expected = expected_versions[item_id]
    if actual != expected:
        raise FactVersionError("E_VERSION_CONFLICT", details={"expected": expected, "actual": actual})


async def _checked_fact(
    session: AsyncSession, s: str, p: str, o: str, expected: Mapping[str, int], *, owner: str | None = None
) -> Fact | None:
    """Find an active duplicate and apply its fact-version precondition."""
    row = await FactRepository(session).find_existing(s, p, o, **_owner_scope(owner))
    if row is not None:
        check_fact_version(row, expected)
    return row


def _belief_confidence(old: float, old_version: int, incoming: float) -> float:
    """Apply the legacy weighted-average reinforcement formula."""
    return max(0.0, min(1.0, (old * old_version + incoming) / (old_version + 1)))


def _reinforcement_history(receipt: MemoryReceipt | None, confidence: float, source: str) -> list[dict[str, Any]]:
    """Append a small remote reinforcement event to an existing receipt."""
    history = list(receipt.history) if receipt is not None else []
    history.append({"kind": "reinforce", "confidence": confidence, "source": source})
    return history


async def _create_evidence(
    session: AsyncSession, belief_id: str, source_ids: list[str], weight: float, contributor: str
) -> None:
    """Persist all fact links for one belief in the caller transaction."""
    repo = EvidenceRepository(session)
    for source_id in source_ids:
        await repo.create(
            Evidence(
                belief_id=belief_id, source_type="fact", source_id=source_id, weight=weight, contributor=contributor
            )
        )


async def _receipt(
    session: AsyncSession,
    item_id: str,
    kind: str,
    source: str,
    confidence: float,
    now: datetime,
    admission: dict[str, Any] | None = None,
) -> MemoryReceipt:
    """Create the common candidate receipt without committing the session."""
    return await ReceiptRepository(session).create(
        MemoryReceipt(
            id=item_id,
            memory_type=kind,
            history=[{"metadata": {"admission": admission}, "timestamp": now.isoformat()}] if admission else [],
            source=source,
            created_by="learn",
            timestamp=now,
            confidence=confidence,
            verification_status=VerificationStatus.CANDIDATE,
        )
    )


async def _remote_fact(
    session: AsyncSession,
    candidate: Mapping[str, Any],
    source: str,
    now: datetime,
    expected: Mapping[str, int],
    outbox: list[str],
    reinforced: list[str],
    *,
    owner: str | None = None,
) -> tuple[Fact, MemoryReceipt]:
    """Persist one admitted fact, including the race-safe CAS recovery path."""
    s, p, o = (candidate.get(k, "") for k in ("subject", "predicate", "object"))
    confidence = _safe_confidence(candidate.get("confidence", 0.5))
    repo = FactRepository(session)
    existing = await _checked_fact(session, s, p, o, expected, owner=owner)
    if existing is not None:
        item, receipt = await reinforce_memory_item(
            session,
            memory_type="fact",
            item_id=existing.id,
            new_confidence=confidence,
            source=source,
            previous_confidence=existing.confidence,
        )
        await _record_fact_conflicts(session, item)
        reinforced.append(str(item.id))
        return item, receipt
    fact = Fact(
        id=str(uuid4()),
        subject=s,
        predicate=p,
        object=o,
        dedup_key=fact_dedup_key(s, p, o),
        confidence=confidence,
        source=source,
        creator=owner or source,
        created_at=now,
    )
    if owner is not None:
        fact._owner = owner
        fact._creator_kind = "known_identity"
    try:
        async with session.begin_nested():
            item = await repo.create(fact)
    except IntegrityError:
        keeper = await repo.find_existing(s, p, o, **_owner_scope(owner))
        if keeper is None or getattr(keeper, "_owner", None) != owner:
            raise
        check_fact_version(keeper, expected)
        item, receipt = await reinforce_memory_item(
            session,
            memory_type="fact",
            item_id=keeper.id,
            new_confidence=confidence,
            source=source,
            previous_confidence=keeper.confidence,
        )
        await _record_fact_conflicts(session, item)
        reinforced.append(str(item.id))
        return item, receipt
    receipt = await _receipt(session, item.id, "fact", source, confidence, now, candidate.get("_admission"))
    await _outbox(
        session, outbox, "fact", item.id, "index_fact", {"subject": s, "predicate": p, "object": o, "source": source}
    )
    await _record_fact_conflicts(session, item)
    return item, receipt


async def _remote_decision(
    session: AsyncSession,
    candidate: Mapping[str, Any],
    source: str,
    now: datetime,
    outbox: list[str],
    *,
    owner: str | None = None,
) -> tuple[Decision, MemoryReceipt] | None:
    """Persist a non-duplicate decision and skip concurrent duplicate losers."""
    context, choice = (candidate.get("context") or "").strip(), candidate.get("choice") or ""
    repo = DecisionRepository(session)
    if await repo.find_existing(context=context, choice=choice, **_owner_scope(owner)) is not None:
        return None
    item = Decision(
        id=str(uuid4()),
        context=context,
        choice=choice,
        rejected_alternatives=candidate.get("alternatives", []),
        reason=candidate.get("reason", ""),
        source=source,
        creator=owner or source,
        confidence=_safe_confidence(candidate.get("confidence", 0.5)),
        created_at=now,
    )
    if owner is not None:
        item._owner = owner
        item._creator_kind = "known_identity"
    try:
        async with session.begin_nested():
            item = await repo.create(item)
    except IntegrityError:
        return None
    receipt = await _receipt(session, item.id, "decision", source, item.confidence, now, candidate.get("_admission"))
    await _outbox(
        session,
        outbox,
        "decision",
        item.id,
        "index_decision",
        {"choice": choice, "reason": candidate.get("reason", ""), "context": context},
    )
    return item, receipt


async def _remote_skill(
    session: AsyncSession, candidate: Mapping[str, Any], source: str, now: datetime, outbox: list[str]
) -> tuple[Skill, MemoryReceipt] | None:
    """Validate the admitted skill before constructing its constrained model."""
    purpose, steps = _valid_skill_purpose(candidate.get("purpose")), _valid_skill_steps(candidate.get("steps"))
    if not purpose or not steps:
        return None
    item = Skill(
        id=str(uuid4()),
        name="",
        version="1.0.0",
        purpose=purpose,
        steps=steps,
        constraints=_valid_skill_steps(candidate.get("constraints")),
        validation=[],
        success_rate=0.0,
        source=source,
        creator=source,
        confidence=_safe_confidence(candidate.get("confidence", 0.5)),
        created_at=now,
    )
    item = await SkillRepository(session).create(item)
    receipt = await _receipt(session, item.id, "skill", source, item.confidence, now, candidate.get("_admission"))
    await _outbox(session, outbox, "skill", item.id, "index_skill", {"purpose": purpose, "steps": steps})
    return item, receipt


async def _extract_and_store_beliefs_in_session(
    session: AsyncSession,
    *,
    text: str,
    source: str,
    min_belief_confidence: float,
    created_facts: list[Fact],
    max_active_beliefs: int | None = None,
    outbox_ids: list[str] | None = None,
    owner: str | None = None,
) -> list[tuple[Belief, MemoryReceipt | None, bool]]:
    """Run belief extraction and CRUD inside the caller's transaction only."""
    from memory_server.settings import get_settings

    if max_active_beliefs is None:
        max_active_beliefs = get_settings().max_active_beliefs
    belief_repo = BeliefRepository(session)
    tag_repo = TagRepository(session)
    if len(await belief_repo.search(lifecycle_state="active", limit=0)) >= max_active_beliefs:
        return []
    outbox_ids = outbox_ids if outbox_ids is not None else []
    links = {f"{f.subject} {f.predicate} {f.object}": f.id for f in created_facts}
    receipt_repo = ReceiptRepository(session)
    result: list[tuple[Belief, MemoryReceipt | None, bool]] = []
    for eb in await BeliefExtractor(llm_extractor=None).extract(text):
        if eb.confidence < min_belief_confidence:
            continue
        if owner is None:
            matches = await belief_repo.search(proposition=eb.proposition, lifecycle_state="active", limit=100)
            match = _find_exact_match(matches, eb.proposition)
        else:
            match = await belief_repo.find_active_exact(eb.proposition, owner=owner)
        source_ids = [links[r] for r in eb.source_refs if r in links]
        if match is None:
            tag_ids, canonical_names = await _resolve_learn_tags(tag_repo, eb.tags)
            belief = Belief(
                proposition=eb.proposition,
                confidence=eb.confidence,
                source=source,
                tags=canonical_names,
                creator=owner or source,
            )
            if owner is not None:
                belief._owner = owner
                belief._creator_kind = "known_identity"
            belief = await belief_repo.create(belief)
            if tag_ids:
                await tag_repo.set_membership(belief.id, tag_ids)
            await _create_evidence(session, belief.id, source_ids, eb.confidence, source)
            receipt = await _receipt(session, belief.id, "belief", source, eb.confidence, datetime.now(timezone.utc))
            await _outbox(
                session,
                outbox_ids,
                "belief",
                belief.id,
                "index_belief",
                {
                    "proposition": belief.proposition,
                    "confidence": belief.confidence,
                    "tags": canonical_names,
                    "source": source,
                },
            )
            result.append((belief, receipt, False))
            continue
        confidence = _belief_confidence(match.confidence, match.version, eb.confidence)
        await belief_repo.update_confidence(match.id, confidence)
        await belief_repo.update_reinforced_at(match.id)
        await belief_repo.increment_version(match.id)
        receipt = await receipt_repo.get(match.id)
        history = _reinforcement_history(receipt, confidence, source)
        if receipt is None:
            receipt = await _receipt(session, match.id, "belief", source, confidence, datetime.now(timezone.utc))
        receipt = await receipt_repo.update(
            match.id, confidence=confidence, source=source, updated_at=datetime.now(timezone.utc), history=history
        )
        await _create_evidence(session, match.id, source_ids, eb.confidence, source)
        await _outbox(
            session,
            outbox_ids,
            "belief",
            match.id,
            "index_belief",
            {"proposition": match.proposition, "confidence": confidence, "tags": match.tags, "source": source},
        )
        fresh = await belief_repo.get_by_id(match.id)
        if fresh is None or receipt is None:
            raise RuntimeError(f"belief reinforcement reload failed: {match.id}")
        result.append((fresh, receipt, True))
    return result


async def remote_learn_in_session(
    session: AsyncSession,
    *,
    text: str,
    source: str,
    admitted: "LearnPlan",
    extract_beliefs: bool,
    min_belief_confidence: float,
    expected_versions: Mapping[str, int],
    max_active_beliefs: int | None = None,
    caller_identity: DirectCallerIdentity | None = None,
) -> RemoteLearnWrite:
    """Store admitted candidates and optional beliefs on the injected session."""
    owner = caller_identity.canonical if caller_identity is not None else None
    now = datetime.now(timezone.utc)
    facts: list[Fact] = []
    decisions: list[Decision] = []
    skills: list[Skill] = []
    beliefs: list[Belief] = []
    receipts: list[MemoryReceipt] = []
    outbox_ids: list[str] = []
    reinforced_ids: list[str] = []
    for candidate in admitted.facts:
        item, receipt = await _remote_fact(
            session, candidate, source, now, expected_versions, outbox_ids, reinforced_ids, owner=owner
        )
        facts.append(item)
        receipts.append(receipt)
    for candidate in admitted.decisions:
        stored = await _remote_decision(session, candidate, source, now, outbox_ids, owner=owner)
        if stored is not None:
            item, receipt = stored
            decisions.append(item)
            receipts.append(receipt)
    for candidate in admitted.skills:
        stored = await _remote_skill(session, candidate, source, now, outbox_ids)
        if stored is not None:
            item, receipt = stored
            skills.append(item)
            receipts.append(receipt)
    if extract_beliefs:
        for belief, receipt, _ in await _extract_and_store_beliefs_in_session(
            session,
            text=text,
            source=source,
            min_belief_confidence=min_belief_confidence,
            created_facts=facts,
            max_active_beliefs=max_active_beliefs,
            outbox_ids=outbox_ids,
            owner=owner,
        ):
            beliefs.append(belief)
            if receipt is not None:
                receipts.append(receipt)
    return RemoteLearnWrite(facts, decisions, skills, beliefs, receipts, outbox_ids, reinforced_ids)
