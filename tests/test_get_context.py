"""Tests for get_context MCP tool (Card 004)."""

import json
import os
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

import pytest

from memory_server.api.get_context import get_context
from memory_server.api.invalidate import invalidate
from memory_server.api.search import search
from memory_server.models import Decision, Fact
from memory_server.providers.sqlite_provider import SQLiteProvider


async def _drop_decision_dedup_index(provider: SQLiteProvider) -> None:
    """Drop the DB-level unique index so tests can seed duplicate data.

    The partial unique index on (context, dedup_key) makes it impossible to
    insert two ACTIVE rows sharing a normalized key — which is exactly its
    job. The read-path dedup tests need to seed such pre-migration legacy data
    (duplicates already in the table), so they drop the index first, the same
    way a pre-migration production DB would look.
    """
    async with provider.engine.begin() as conn:
        await conn.exec_driver_sql("DROP INDEX IF EXISTS uq_decisions_context_dedup_active")


@pytest.fixture
async def provider():
    p = SQLiteProvider(url="sqlite+aiosqlite:///:memory:")
    await p.initialize()
    # Seed some facts
    await p.create_fact(Fact(id="f1", subject="Docker", predicate="runs_on", object="OMV8"))
    await p.create_fact(Fact(id="f2", subject="Caddy", predicate="uses", object="Port 443"))
    await p.create_fact(Fact(id="f3", subject="Nginx", predicate="is", object="Reverse proxy"))
    yield p
    await p.close()


@pytest.mark.asyncio
class TestGetContext:
    async def test_get_context_returns_structured_result(self, provider):
        result = await get_context(provider, task="Docker")
        assert isinstance(result, dict)
        assert "facts" in result
        assert "total" in result
        assert isinstance(result["facts"], list)
        assert isinstance(result["total"], int)

    async def test_get_context_matches_facts(self, provider):
        result = await get_context(provider, task="Docker")
        assert result["total"] >= 1
        subjects = [f["subject"] for f in result["facts"]]
        assert "Docker" in subjects

    async def test_get_context_no_results(self, provider):
        result = await get_context(provider, task="XYZZZDoesNotExist")
        assert result["total"] == 0
        assert result["facts"] == []

    async def test_get_context_with_subject_filter(self, provider):
        result = await get_context(provider, task="runs_on", subject="Docker")
        assert result["total"] >= 1
        for f in result["facts"]:
            assert f["subject"] == "Docker"

    async def test_get_context_respects_max_results(self, provider):
        # Add more facts
        for i in range(10):
            await provider.create_fact(Fact(id=f"fextra_{i}", subject=f"Topic{i}", predicate="is", object="Test"))
        result = await get_context(provider, task="", max_results=3)
        assert len(result["facts"]) <= 3

    async def test_get_context_allows_passing_subject(self, provider):
        """Subject can be passed as a search parameter."""
        result = await get_context(provider, task="", subject="Caddy")
        assert result["total"] >= 1
        assert any(f["subject"] == "Caddy" for f in result["facts"])

    async def test_get_context_returns_decisions(self, provider):
        await provider.create_decision(
            Decision(
                id="d1",
                context="Docker",
                choice="Use OMV8 for Docker",
                reason="OMV8 handles Docker containers well",
            )
        )
        result = await get_context(provider, task="Docker")
        assert result["decisions"], "expected at least one decision"
        assert result["decisions"][0]["context"] == "Docker"
        assert result["decisions"][0]["choice"] == "Use OMV8 for Docker"
        assert result["total"] == len(result["facts"]) + len(result["decisions"])

    async def test_get_context_no_decisions_when_no_match(self, provider):
        # Seed a decision, then prove the wiring both ways: a matching task must
        # surface it (positive proof — red on the pre-change decisions stub),
        # a non-matching task must return nothing (negative proof).
        await provider.create_decision(
            Decision(
                id="d2",
                context="Postgres",
                choice="Keep Postgres",
                reason="Already deployed",
            )
        )

        matching = await get_context(provider, task="Postgres")
        assert any(d["id"] == "d2" for d in matching["decisions"]), (
            "decision search is not wired: matching task returned no decisions"
        )

        result = await get_context(provider, task="XYZZZDoesNotExist")
        assert result["decisions"] == []
        assert result["total"] == 0

    async def test_get_context_excludes_inactive_decisions(self, provider):
        await provider.create_decision(
            Decision(
                id="d3",
                context="Caddy",
                choice="Use Caddy",
                reason="Docker integration",
                lifecycle_state="archived",
            )
        )
        default_result = await get_context(provider, task="Caddy")
        assert default_result["decisions"] == []

        inclusive_result = await get_context(provider, task="Caddy", include_inactive=True)
        assert any(d["id"] == "d3" for d in inclusive_result["decisions"])
        assert inclusive_result["total"] == (len(inclusive_result["facts"]) + len(inclusive_result["decisions"]))

    async def test_get_context_dedups_identical_decisions(self, provider):
        """Duplicate (context, choice) decisions collapse to the best row.

        Regression: the decisions table accumulated the same decision once per
        turn/session, and get_context returned every copy — flooding the
        injected context block with identical entries. Seeds pre-migration
        legacy data (duplicate rows), so the DB-level unique index is dropped
        first.
        """
        await _drop_decision_dedup_index(provider)
        await provider.create_decision(
            Decision(
                id="d_old",
                context="Docker",
                choice="Use OMV8 for Docker",
                reason="OMV8 handles Docker containers well",
                created_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
            )
        )
        await provider.create_decision(
            Decision(
                id="d_new",
                context="Docker",
                choice="Use OMV8 for Docker",
                reason="OMV8 handles Docker containers well",
                created_at=datetime(2024, 1, 2, tzinfo=timezone.utc),
            )
        )
        result = await get_context(provider, task="Docker")
        assert len(result["decisions"]) == 1
        assert result["decisions"][0]["id"] == "d_new"

    async def test_get_context_dedups_near_duplicate_decisions(self, provider):
        """Near-duplicate choices (same normalized prefix) collapse (W1).

        Regression: the regex extractor captures a *growing parenthetical*
        into ``choice`` (travel-agent decision re-ingested with choice lengths
        1381/1393/3610/6401 chars), so exact (context, choice) equality never
        fires and the context block floods with near-duplicates. The read path
        must collapse rows sharing the normalized dedup key — the same key the
        write path and the DB index use.
        """
        from storage.dedup import decision_dedup_key

        await _drop_decision_dedup_index(provider)
        # Both choices are >= 200 chars and share their first 200 collapsed
        # chars — the observed production pattern (growing parenthetical).
        prefix = (
            "Use OMV8 for Docker (the NAS platform with containers, plugins, "
            "RAID management, and a growing parenthetical that keeps "
            "accumulating more configuration detail with every re-ingest "
            "across turns and cron runs until the extractor captures the "
            "entire accumulated context in one long choice string"
        )
        choice_short = prefix + ")"
        choice_long = prefix + ", plus more options, and even more tail)"
        assert decision_dedup_key("Docker", choice_short) == decision_dedup_key("Docker", choice_long), (
            "test precondition: variants must share the normalized dedup key"
        )

        await provider.create_decision(
            Decision(
                id="d_short",
                context="Docker",
                choice=choice_short,
                reason="Docker integration",
                created_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
            )
        )
        await provider.create_decision(
            Decision(
                id="d_long",
                context="Docker",
                choice=choice_long,
                reason="Docker integration",
                created_at=datetime(2024, 1, 2, tzinfo=timezone.utc),
            )
        )
        result = await get_context(provider, task="Docker")
        assert len(result["decisions"]) == 1, "near-duplicate variants must collapse to a single decision (W1)"
        assert result["decisions"][0]["id"] == "d_long"

    async def test_get_context_dedup_prefers_higher_confidence(self, provider):
        """A high-confidence decision wins over a newer low-confidence dup (W4).

        Regression: dedup kept the NEWEST row regardless of confidence and the
        provider filters confidence >= 0.8 AFTER dedup, so a newer
        low-confidence copy evicted an older high-confidence one — making it
        permanently invisible. The dedup winner must be the higher-confidence
        row, tie-breaking to newest.
        """
        from storage.dedup import decision_dedup_key

        await _drop_decision_dedup_index(provider)
        prefix = (
            "Use OMV8 for Docker (the NAS platform with containers, plugins, "
            "RAID management, and a growing parenthetical that keeps "
            "accumulating more configuration detail with every re-ingest "
            "across turns and cron runs until the extractor captures the "
            "entire accumulated context in one long choice string"
        )
        choice_high = prefix + ")"
        choice_low = prefix + ", re-ingested low-confidence variant)"
        assert decision_dedup_key("Docker", choice_high) == decision_dedup_key("Docker", choice_low), (
            "test precondition: variants must share the normalized dedup key"
        )

        await provider.create_decision(
            Decision(
                id="d_high_old",
                context="Docker",
                choice=choice_high,
                reason="Confirmed",
                confidence=0.95,
                created_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
            )
        )
        await provider.create_decision(
            Decision(
                id="d_low_new",
                context="Docker",
                choice=choice_low,
                reason="Uncertain",
                confidence=0.5,
                created_at=datetime(2024, 1, 2, tzinfo=timezone.utc),
            )
        )
        result = await get_context(provider, task="Docker")
        assert len(result["decisions"]) == 1
        assert result["decisions"][0]["id"] == "d_high_old", (
            "higher-confidence decision must not be hidden behind a low-confidence duplicate (W4)"
        )

    async def test_get_context_dedup_still_fills_budget(self, provider, monkeypatch):
        """The ×4 over-fetch is REQUIRED for dedup to still fill the budget (N1).

        Seeds 11 distinct decisions, each duplicated 4x (44 rows), ordered so
        the 10 newest rows are only 3 distinct pairs. With the over-fetch
        factor forced to 1, the budget cannot fill; with the real factor the
        budget fills with 10 distinct decisions. This pins the factor: without
        it, the assertion on the factor-1 run would pass trivially.
        """
        await _drop_decision_dedup_index(provider)
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        for j in range(11):  # 11 distinct decisions
            for c in range(4):  # each duplicated 4x
                await provider.create_decision(
                    Decision(
                        id=f"d_{j}_{c}",
                        context=f"Topic{j}",
                        choice=f"Choice{j}",
                        reason="dup",
                        created_at=base + timedelta(hours=1000 - (j * 4 + c)),
                    )
                )

        # Without over-fetch (factor 1): the 10 newest rows are 3 distinct
        # pairs, so dedup cannot fill the budget. The factor is Settings-fed,
        # so we override the env var and clear the settings cache.
        from memory_server.settings import get_settings

        monkeypatch.setenv("MEMORY_SERVER_CONTEXT_DEDUP_OVERFETCH_FACTOR", "1")
        get_settings.cache_clear()
        under = await get_context(provider, task="", max_results=10)
        assert len(under["decisions"]) < 10, "over-fetch factor must be needed to fill the budget (N1)"

        # With the real ×4 factor, the budget fills with 10 distinct decisions.
        monkeypatch.setenv("MEMORY_SERVER_CONTEXT_DEDUP_OVERFETCH_FACTOR", "4")
        get_settings.cache_clear()
        full = await get_context(provider, task="", max_results=10)
        assert len(full["decisions"]) == 10
        assert {d["choice"] for d in full["decisions"]} == {f"Choice{j}" for j in range(10)}


def quality_corpus():
    path = Path(
        os.environ.get("CMMS_QUALITY_CORPUS")
        or Path(__file__).resolve().parents[1] / ".dev/cards/CMMS-QUALITY-01/BENCHMARK_CORPUS.json"
    )
    raw = path.read_bytes()
    digest = sha256(raw).hexdigest()
    assert digest == "9829b3f3226e70c4c760a0fd9ab40cd419764c14417b2e87ca86dca37ee577ed"
    return json.loads(raw), digest


def quality_cases(*, long_only=False):
    corpus, _ = quality_corpus()
    return [
        pytest.param(case, id=case["name"])
        for case in corpus["cases"]
        if not long_only or "lexical_only_required_ids" in case
    ]


async def seed_quality_facts(provider, corpus):
    for fields in corpus["fixtures"]:
        fact = Fact(
            **fields,
            created_at=datetime.fromisoformat(corpus["created_at"]),
            updated_at=datetime.fromisoformat(corpus["updated_at"]),
            verification_status=corpus["verification_status"],
            lifecycle_state="active",
        )
        fact._owner = None
        fact._creator_kind = "legacy_label"
        await provider.create_fact(fact)
    for action in corpus["lifecycle_actions"]:
        # Deliberately don't pass the projection: this fixture represents lag.
        retired = await invalidate(
            provider,
            action["id"],
            reason="frozen corpus lifecycle transition",
            to_state=action["to_state"],
            superseded_by=action["superseded_by"] or "",
        )
        assert retired["memory"]["lifecycle_state"] == action["to_state"]
        assert retired["superseded_by"] == action["superseded_by"]


@asynccontextmanager
async def quality_sqlite(corpus, *, no_fts=False):
    provider = SQLiteProvider(url="sqlite+aiosqlite:///:memory:")
    await provider.initialize()
    try:
        await seed_quality_facts(provider, corpus)
        engine = provider.engine
        assert engine is not None
        async with engine.begin() as conn:
            if no_fts:
                await conn.exec_driver_sql("DROP TABLE facts_fts")
            table = await conn.exec_driver_sql("SELECT name FROM sqlite_master WHERE name='facts_fts'")
            assert table.scalar_one_or_none() == (None if no_fts else "facts_fts")
        yield provider
    finally:
        await provider.close()


def emit_quality_observation(case, digest, track, api, **observed):
    record = dict(
        case=case["name"],
        track=track,
        corpus_sha256=digest,
        api=api,
        app_version=version("composite-memory-mcp-server"),
        sqlite_version=sqlite3.sqlite_version,
        **observed,
    )
    print("C1_OBSERVATION " + json.dumps(record, ensure_ascii=False, sort_keys=True), flush=True)


def quality_id_observation(ordered_ids):
    return {"ordered_ids": ordered_ids, "unique_ids": sorted(set(ordered_ids))}


@pytest.mark.parametrize("case", quality_cases())
@pytest.mark.parametrize("no_fts", [False, True], ids=["fts", "like"])
async def test_quality_corpus_capture(case, no_fts):
    corpus, digest = quality_corpus()
    task = case["task"]
    async with quality_sqlite(corpus, no_fts=no_fts) as provider:
        context = await get_context(provider, task, max_results=5)
        strict = await search(provider, task)
    facts = quality_id_observation([item["id"] for item in context["facts"]])
    matches = quality_id_observation([item["id"] for item in strict["results"]])
    emit_quality_observation(
        case, digest, "direct-base-capture", "get_context/search", fts=not no_fts, context=facts, strict=matches
    )
    assert facts["unique_ids"] == sorted(set(facts["ordered_ids"]))
    assert set(facts["unique_ids"]).isdisjoint(corpus["banned_ids_default_active"])
    assert len(context["facts"]) <= 5
    assert len(context["decisions"]) <= 5
    assert context["total"] == len(context["facts"]) + len(context["decisions"]) <= 10
    assert matches["unique_ids"] == sorted(case["strict_ids"]), "EVIDENCE_FINDING: strict search prediction"


@pytest.mark.parametrize("case", quality_cases(long_only=True))
async def test_quality_long_context_lexical_red(case):
    corpus, digest = quality_corpus()
    async with quality_sqlite(corpus) as provider:
        result = await get_context(provider, case["task"], max_results=5)
    observed = quality_id_observation([item["id"] for item in result["facts"]])
    emit_quality_observation(case, digest, "direct-lexical", "get_context", max_results=5, **observed)
    returned = set(observed["unique_ids"])
    assert returned.isdisjoint(corpus["banned_ids_default_active"])
    assert set(case["lexical_only_required_ids"]) <= returned, "long task lost active lexical fallback targets"
    projection_only = set(case["mandatory_ids"]) - set(case["lexical_only_required_ids"])
    assert returned.isdisjoint(projection_only), "unconfigured lexical context should not recover projection-only facts"


@pytest.mark.parametrize("migrated", [False, True])
async def test_quality_active_resolver_index(tmp_path, migrated):
    from sqlalchemy import event, text
    from sqlalchemy.exc import OperationalError

    from tests.test_migration_decision_context import _ini, _run

    path = tmp_path / "active-index.sqlite"
    if migrated:
        migration = _run(_ini(tmp_path, path), "head")
        assert migration.returncode == 0, migration.stderr
    provider = SQLiteProvider(f"sqlite+aiosqlite:///{path}")
    await provider.initialize()
    statements = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append((statement, parameters))

    try:
        engine = provider.engine
        assert engine is not None
        fact = Fact(
            id="indexed", subject="raw  source", predicate="matches", object="target", lifecycle_state="candidate"
        )
        await provider.create_fact(fact)
        triple = (fact.subject, fact.predicate, fact.object)
        for i in range(5):
            stale = fact.model_copy(update={"id": f"history-{i}", "lifecycle_state": "discarded"})
            await provider.create_fact(stale)
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
        async with await provider._get_session() as session:
            assert await provider.resolve_fact_rows(session, (), include_inactive=False, active_indexed=True) == ()
            with pytest.raises(ValueError, match="invalid resolver input"):
                await provider.resolve_fact_rows(session, (triple,), include_inactive=True, active_indexed=True)
            with pytest.raises(ValueError, match="invalid resolver input"):
                await provider.resolve_fact_rows(
                    session,
                    tuple((str(i), *triple[1:]) for i in range(101)),
                    include_inactive=False,
                    active_indexed=True,
                )
            assert not statements
            result = await provider.resolve_fact_rows(session, (triple,), include_inactive=False, active_indexed=True)
            assert [row.id for row in result] == [fact.id]
            assert len(statements) == 1
            statement, binds = statements[0]
            conn = await session.connection()
            plan = (await conn.exec_driver_sql("EXPLAIN QUERY PLAN " + statement, binds)).all()
            assert any("SEARCH facts USING INDEX uq_facts_spo_active" in row[-1] for row in plan), plan
            assert not any("SCAN facts" in row[-1] for row in plan), plan
            print(f"C1_ACTIVE_INDEX migrated={migrated}: {[row[-1] for row in plan]}")
            normalized_only = ("raw source", *triple[1:])
            assert (
                await provider.resolve_fact_rows(
                    session, (normalized_only,), include_inactive=False, active_indexed=True
                )
                == ()
            )
        async with engine.begin() as conn:
            await conn.execute(text("DROP INDEX uq_facts_spo_active"))
        async with await provider._get_session() as session:
            with pytest.raises(OperationalError, match="uq_facts_spo_active"):
                await provider.resolve_fact_rows(session, (triple,), include_inactive=False, active_indexed=True)
    finally:
        await provider.close()


async def test_quality_projection_validation_and_subject():
    from memory_server.application.graph_service import GraphOutcome
    from memory_server.projection_rebuild import deterministic_vector_id
    from memory_server.router.embedding_router import SourceOutcome

    corpus, _ = quality_corpus()
    async with quality_sqlite(corpus) as provider:
        allowed = Fact(
            id="projection-allowed", subject="Exact Subject", predicate="supports", object="item", confidence=0.42
        )
        other = Fact(id="projection-other", subject="Other Subject", predicate="supports", object="another item")
        oversized = Fact(id="projection-large", subject=allowed.subject, predicate="long", object="x" * 8193)
        for fact in (allowed, other, oversized):
            await provider.create_fact(fact)

        def point(fact, score):
            return dict(
                id=deterministic_vector_id("fact", fact.id),
                score=score,
                payload=dict(
                    memory_type="fact",
                    subject=fact.subject,
                    predicate=fact.predicate,
                    object=fact.object,
                    confidence=1,
                ),
            )

        async def sources(task, limit):
            assert task == "unmatched synthetic request" and limit == 10
            bad = GraphOutcome(
                "ok",
                (
                    dict(source_name=allowed.subject, relation="unknown", target_name="item", source_id=allowed.id),
                    dict(source_name=oversized.subject, relation=oversized.predicate, target_name=oversized.object),
                ),
                None,
            )
            return SourceOutcome("ok", (point(allowed, float("nan")), point(oversized, 1), point(other, 1)), None), bad

        task = "unmatched synthetic request"
        assert (await get_context(provider, task, max_results=5))["facts"] == []
        result = await get_context(provider, task, subject=allowed.subject, max_results=5, context_sources=sources)
        assert result["facts"] == []

        async def valid(task, limit):
            return SourceOutcome("ok", (point(allowed, 1), point(other, 1)), None), None

        result = await get_context(provider, task, subject=allowed.subject, max_results=5, context_sources=valid)
        assert [(row["id"], row["confidence"]) for row in result["facts"]] == [(allowed.id, 0.42)]
