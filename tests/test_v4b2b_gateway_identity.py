"""V4B2b: gateway profile->owner identity, write stamping, owner-scoped gateway reads."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text
from storage.models.belief import BeliefORM
from storage.models.decision import DecisionORM
from storage.models.fact import FactORM

from memory_server.application.contracts import DirectCallerIdentity
from memory_server.application.owner_identity import gateway_caller_identity, gateway_owner
from memory_server.gateway_contracts import dto as d
from memory_server.gateway_contracts.ports import RequestContext
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.transports.http.errors import HttpError
from tests.gateway.test_belief_write_foundation import pause_index_consumer as pause_index_consumer
from tests.gateway.test_http_beliefs import belief_http as belief_http
from tests.gateway.test_http_beliefs import context, ident, sql
from tests.gateway.test_http_beliefs import offline_embedder as offline_embedder
from tests.gateway.test_http_retrieval import (
    live_server,
    prepare_indexed_registry,
)
from tests.gateway.test_http_retrieval import (
    similarity_embedder as similarity_embedder,
)
from tests.gateway.test_http_shell import request as http_request

WRITE_PERMS = ("memory.read", "memory.write", "belief.read", "belief.write", "belief.resolve")
FACT_KEYS = set(d.LegacyFact.model_fields)
DECISION_KEYS = set(d.LegacyDecision.model_fields)


def mint_token(state, permissions=WRITE_PERMS, profiles=("alpha", "beta"), subject="v4b2b-actor"):
    now = datetime.now(UTC)
    created = state.deps.tokens._bootstrap_create(
        d.TokenCreate(
            subject=subject,
            profiles=list(profiles),
            permissions=list(permissions),
            expires_at=now + timedelta(hours=1),
        ),
        now=now,
    )
    return f"cmms_{created.token.id}.{created.secret}"


async def call(app, method, path, *, bearer, body=None, idem=True):
    headers = (("Idempotency-Key", str(uuid4())),) if idem and method == "POST" else ()
    return await http_request(
        app,
        path,
        method=method,
        bearer=bearer,
        body=body if body is not None else b"",
        headers=headers,
    )


async def seed_rows(state, *, profile="alpha", facts=(), decisions=(), beliefs=()):
    async with state.deps.leases.acquire(context(state, profile)) as scope:
        async with scope.application.read_resources().session_factory() as session, session.begin():
            for row in facts:
                session.add(
                    FactORM(
                        **{
                            "subject": "s",
                            "predicate": "p",
                            "object": "o",
                            "dedup_key": row["id"],
                            "confidence": 0.8,
                            "source": "seed",
                            "creator": "seed",
                            "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "verification_status": "candidate",
                            "lifecycle_state": "active",
                            "version": "1",
                            **row,
                        }
                    )
                )
            for row in decisions:
                session.add(
                    DecisionORM(
                        **{
                            "context": "ctx",
                            "choice": row["id"],
                            "dedup_key": row["id"],
                            "rejected_alternatives": "[]",
                            "reason": "reason",
                            "confidence": 0.7,
                            "source": "seed",
                            "creator": "seed",
                            "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "verification_status": "candidate",
                            "lifecycle_state": "active",
                            "version": "1",
                            **row,
                        }
                    )
                )
            for row in beliefs:
                session.add(
                    BeliefORM(
                        **{
                            "proposition": row["id"],
                            "confidence": 0.7,
                            "source": "seed",
                            "creator": "seed",
                            "source_ids": [],
                            "tags": [],
                            "created_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "updated_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "last_reinforced_at": datetime(2025, 1, 1, tzinfo=UTC),
                            "version": 1,
                            "verification_status": "candidate",
                            "lifecycle_state": "active",
                            **row,
                        }
                    )
                )


def assert_no_owner_metadata(value):
    if isinstance(value, dict):
        assert not ({"owner", "creator_kind"} & set(value)), value
        for item in value.values():
            assert_no_owner_metadata(item)
    elif isinstance(value, list):
        for item in value:
            assert_no_owner_metadata(item)


async def table_counts(state, profile="alpha"):
    counts = []
    for table in ("facts", "receipts", "outbox_entries", "http_request_journal"):
        counts.append((await sql(state, f"SELECT count(*) FROM {table}", profile=profile))[0][0])
    return tuple(counts)


async def sql_row(state, statement, params=None, profile="alpha"):
    rows = await sql(state, statement, params, profile=profile)
    assert len(rows) == 1, rows
    return rows[0]


# 1
def test_gateway_owner_grammar_and_identity_contract():
    assert gateway_owner("a") == "gateway:a"
    assert gateway_owner("A" + "b" * 63) == "gateway:A" + "b" * 63
    assert gateway_owner("a-b_c") == "gateway:a-b_c"
    for invalid in ("", "a b", "é", "gateway:a", "a" * 65):
        with pytest.raises(ValueError):
            gateway_owner(invalid)
    ctx = SimpleNamespace(profile_id="alpha", principal=SimpleNamespace(profiles={"alpha"}))
    scope = SimpleNamespace(binding=SimpleNamespace(profile=SimpleNamespace(id="alpha")))
    assert gateway_caller_identity(ctx, scope) == DirectCallerIdentity("gateway:alpha")
    wrong_scope = SimpleNamespace(binding=SimpleNamespace(profile=SimpleNamespace(id="beta")))
    with pytest.raises(HttpError) as err:
        gateway_caller_identity(ctx, wrong_scope)
    assert err.value.code == "E_VALIDATION"
    denied = SimpleNamespace(profile_id="beta", principal=SimpleNamespace(profiles={"alpha"}))
    beta_scope = SimpleNamespace(binding=SimpleNamespace(profile=SimpleNamespace(id="beta")))
    with pytest.raises(HttpError) as err:
        gateway_caller_identity(denied, beta_scope)
    assert err.value.code == "E_PERMISSION_DENIED"
    with pytest.raises(HttpError) as err:
        gateway_caller_identity(SimpleNamespace(profile_id=None, principal=SimpleNamespace(profiles=())), scope)
    assert err.value.code == "E_VALIDATION"
    assert DirectCallerIdentity("gateway:alpha").canonical == "gateway:alpha"
    assert re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", "gateway:alpha") is None


# 2
async def test_admission_ordering_and_closed_dtos(belief_http, monkeypatch):
    state = belief_http
    bearer = mint_token(state, profiles=("alpha",))
    body = {
        "type": "fact",
        "subject": "User",
        "predicate": "prefers",
        "object": "concise durable answers",
        "confidence": 0.95,
        "source": "agent",
        "tags": [],
        "evidence": None,
        "expected_version": None,
    }
    before = await table_counts(state)
    denied = await call(state.app, "POST", "/api/v1/profiles/beta/memories", bearer=bearer, body=body)
    assert denied.status == 403
    extra = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/memories",
        bearer=bearer,
        body={**body, "owner": "gateway:evil", "creator": "evil", "caller_identity": "evil"},
    )
    assert extra.status == 422
    malformed = await call(state.app, "POST", "/api/v1/profiles/bad!/memories", bearer=bearer, body=body)
    assert malformed.status in {404, 422}
    assert await table_counts(state) == before

    from memory_server.application import remote_ingestion

    calls = []
    original = remote_ingestion.gateway_caller_identity

    def wrapper(ctx, scope):
        calls.append(1)
        return original(ctx, scope)

    monkeypatch.setattr(remote_ingestion, "gateway_caller_identity", wrapper)
    port = state.deps.ports["memories.create"]
    with pytest.raises(HttpError) as err:
        await port.execute(context(state), SimpleNamespace(operation="bogus"))
    assert err.value.code == "E_VALIDATION" and calls == []

    valid = await call(state.app, "POST", "/api/v1/profiles/alpha/memories", bearer=bearer, body=body)
    assert valid.status == 201, valid.body
    new_id = valid.json["memories"][0]["id"]
    assert await sql_row(
        state,
        "SELECT owner,creator_kind FROM facts WHERE id=:id",
        {"id": new_id},
    ) == ("gateway:alpha", "known_identity")


# 3
async def test_memories_create_owner_stamp_and_partition_dedup(belief_http):
    state = belief_http
    triple = dict(subject="Owner", predicate="is", object="durable")
    await seed_rows(
        state,
        facts=[
            {"id": "legacy-same", **triple, "owner": None, "creator_kind": "legacy_label"},
            {"id": "unclassified-same", **triple, "owner": None, "creator_kind": "unclassified"},
            {"id": "other-same", **triple, "owner": "gateway:beta", "creator_kind": "known_identity"},
        ],
    )
    seeded = dict(
        (row[0], row)
        for row in await sql(
            state,
            "SELECT id,owner,creator_kind,version,lifecycle_state,source,creator FROM facts "
            "WHERE id IN ('legacy-same','unclassified-same','other-same') ORDER BY id",
        )
    )
    bearer = mint_token(state)
    body = {
        "type": "fact",
        "subject": "Owner",
        "predicate": "is",
        "object": "durable",
        "confidence": 0.9,
        "source": "agent",
        "tags": [],
        "evidence": None,
        "expected_version": None,
    }
    created = await call(state.app, "POST", "/api/v1/profiles/alpha/memories", bearer=bearer, body=body)
    assert created.status == 201, created.body
    new_id = created.json["memories"][0]["id"]
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator,source FROM facts WHERE id=:id",
        {"id": new_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha", "agent")
    after = dict(
        (row[0], row)
        for row in await sql(
            state,
            "SELECT id,owner,creator_kind,version,lifecycle_state,source,creator FROM facts "
            "WHERE id IN ('legacy-same','unclassified-same','other-same') ORDER BY id",
        )
    )
    assert after == seeded
    assert await sql_row(state, "SELECT created_by FROM receipts WHERE id=:id", {"id": new_id}) == ("user",)
    reinforced = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/memories",
        bearer=bearer,
        body={**body, "expected_version": 1},
    )
    assert reinforced.status == 200, reinforced.body
    assert reinforced.json["reinforced_ids"] == [new_id]
    wrong = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/memories",
        bearer=bearer,
        body={**body, "expected_version": 99},
    )
    assert wrong.status == 409
    beta_bearer = mint_token(state, profiles=("beta",))
    beta = await call(state.app, "POST", "/api/v1/profiles/beta/memories", bearer=beta_bearer, body=body)
    assert beta.status == 201, beta.body
    beta_id = beta.json["memories"][0]["id"]
    assert beta_id != new_id
    assert await sql_row(
        state,
        "SELECT owner,creator_kind FROM facts WHERE id=:id",
        {"id": beta_id},
        profile="beta",
    ) == ("gateway:beta", "known_identity")


# 4
async def test_remote_learn_owner_stamps_facts_decisions_beliefs_and_skills_unowned(belief_http, monkeypatch):
    from memory_server.extractors.belief_extractor import BeliefExtractor, ExtractedBelief

    async def extract(self, text):
        return [
            ExtractedBelief(
                proposition="Durable database storage improves reliability",
                confidence=0.9,
                source_refs=["Postgres is a reliable relational database"],
                tags=["database"],
            )
        ]

    monkeypatch.setattr(BeliefExtractor, "extract", extract)
    state = belief_http
    triple = dict(subject="Postgres", predicate="is", object="a reliable relational database")
    await seed_rows(
        state,
        facts=[
            {"id": "learn-common", **triple, "owner": None, "creator_kind": "legacy_label"},
            {"id": "learn-other", **triple, "owner": "gateway:beta", "creator_kind": "known_identity"},
        ],
    )
    snapshot_sql = (
        "SELECT id,owner,creator_kind,version,lifecycle_state,source,creator FROM facts "
        "WHERE id IN ('learn-common','learn-other') ORDER BY id"
    )
    seeded = await sql(state, snapshot_sql)
    bearer = mint_token(state)
    mixed = (
        "Postgres is a reliable relational database.\n"
        "We decided to prefer durable database storage because reliability matters.\n"
        "To preserve durable database backups, do: 1) snapshot, 2) verify."
    )
    first = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/learn",
        bearer=bearer,
        body={"text": mixed, "extract_beliefs": True},
    )
    assert first.status == 201, first.body
    fact_id = next(m["id"] for m in first.json["memories"] if m["memory_type"] == "fact")
    decision_id = next(m["id"] for m in first.json["memories"] if m["memory_type"] == "decision")
    skill_id = next(m["id"] for m in first.json["memories"] if m["memory_type"] == "skill")
    belief_id = next(m["id"] for m in first.json["memories"] if m["memory_type"] == "belief")
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM facts WHERE id=:id",
        {"id": fact_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM decisions WHERE id=:id",
        {"id": decision_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM beliefs WHERE id=:id",
        {"id": belief_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    assert await sql_row(state, "SELECT creator,source FROM skills WHERE id=:id", {"id": skill_id}) == (
        "agent",
        "agent",
    )
    for kind in ("fact", "decision", "skill", "belief"):
        assert await sql_row(
            state,
            "SELECT created_by FROM receipts WHERE id=:id",
            {"id": {"fact": fact_id, "decision": decision_id, "skill": skill_id, "belief": belief_id}[kind]},
        ) == ("learn",)
    second = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/learn",
        bearer=bearer,
        body={"text": mixed, "extract_beliefs": True, "expected_versions": {fact_id: 1}},
    )
    assert 200 <= second.status < 300, second.body
    assert second.json["reinforced_ids"] == [fact_id]
    assert await sql_row(state, "SELECT version FROM facts WHERE id=:id", {"id": fact_id}) == ("2",)
    assert await sql_row(state, "SELECT version FROM beliefs WHERE id=:id", {"id": belief_id}) == (2,)
    assert await sql(state, snapshot_sql) == seeded
    third = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/learn",
        bearer=bearer,
        body={"text": mixed, "extract_beliefs": True},
    )
    assert third.status == 428 and third.json["error"]["code"] == "E_PRECONDITION_REQUIRED"
    assert third.json["error"]["details"] == {"id": fact_id}


# 5
async def test_beliefs_set_own_only_and_conflict_resolve_visible_pairs(belief_http):
    from memory_server.application.remote_beliefs import encode_conflict_id

    state = belief_http
    await seed_rows(
        state,
        beliefs=[
            {
                "id": ident(10),
                "proposition": "Own belief durable database storage",
                "owner": "gateway:alpha",
                "creator_kind": "known_identity",
            },
            {
                "id": ident(11),
                "proposition": "Common belief durable database storage",
                "owner": None,
                "creator_kind": "legacy_label",
            },
            {
                "id": ident(12),
                "proposition": "Unclassified belief durable database storage",
                "owner": None,
                "creator_kind": "unclassified",
            },
            {
                "id": ident(13),
                "proposition": "Other belief durable database storage",
                "owner": "gateway:beta",
                "creator_kind": "known_identity",
            },
        ],
    )
    bearer = mint_token(state)

    def set_body(proposition, **updates):
        return {
            "proposition": proposition,
            "replace_belief_id": None,
            "expected_versions": {},
            "reason": "v4b2b reason durable database storage",
            **updates,
        }

    created = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/beliefs",
        bearer=bearer,
        body=set_body("PostgreSQL transactions provide atomic durable database updates."),
    )
    assert created.status == 201, created.body
    created_id = created.json["memories"][0]["id"]
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM beliefs WHERE id=:id",
        {"id": created_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    receipt_id = created.json["receipts"][0]["id"]
    assert await sql_row(state, "SELECT created_by FROM receipts WHERE id=:id", {"id": receipt_id}) == ("v4b2b-actor",)

    reinforced = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/beliefs",
        bearer=bearer,
        body=set_body("Own belief durable database storage", expected_versions={ident(10): 1}),
    )
    assert reinforced.status == 200, reinforced.body
    assert await sql_row(state, "SELECT version FROM beliefs WHERE id=:id", {"id": ident(10)}) == (2,)

    collision = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/beliefs",
        bearer=bearer,
        body=set_body("Common belief durable database storage", expected_versions={ident(11): 1}),
    )
    assert collision.status == 422 and collision.json["error"]["code"] == "E_VALIDATION"
    assert await sql_row(
        state,
        "SELECT version,owner,creator_kind FROM beliefs WHERE id=:id",
        {"id": ident(11)},
    ) == (1, None, "legacy_label")
    for target in (ident(11), ident(13)):
        replaced = await call(
            state.app,
            "POST",
            "/api/v1/profiles/alpha/beliefs",
            bearer=bearer,
            body=set_body(
                "Replacement targeting foreign durable database storage",
                replace_belief_id=target,
                expected_versions={target: 1},
            ),
        )
        assert replaced.status == 404 and replaced.json["error"]["code"] == "E_NOT_FOUND"

    replaced_own = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/beliefs",
        bearer=bearer,
        body=set_body(
            "SQLite transactions provide atomic durable database updates.",
            replace_belief_id=ident(10),
            expected_versions={ident(10): 2},
        ),
    )
    assert replaced_own.status == 201, replaced_own.body
    new_own_id = replaced_own.json["memories"][0]["id"]
    assert new_own_id != ident(10)
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM beliefs WHERE id=:id",
        {"id": new_own_id},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    assert await sql_row(
        state,
        "SELECT lifecycle_state,version FROM beliefs WHERE id=:id",
        {"id": ident(10)},
    ) == ("superseded", 3)
    assert await sql_row(
        state,
        "SELECT lifecycle_state,version,owner FROM beliefs WHERE id=:id",
        {"id": ident(11)},
    ) == ("active", 1, None)

    pair_rows = [
        (ident(20), "Docker is better than Podman", "gateway:alpha", "known_identity"),
        (ident(21), "Docker is worse than Podman", "gateway:alpha", "known_identity"),
        (ident(30), "Docker is better than Podman", None, "legacy_label"),
        (ident(31), "Docker is worse than Podman", None, "legacy_label"),
        (ident(40), "Docker is better than Podman", "gateway:beta", "known_identity"),
        (ident(41), "Docker is worse than Podman", "gateway:beta", "known_identity"),
        (ident(50), "Docker is better than Podman", None, "unclassified"),
        (ident(51), "Docker is worse than Podman", None, "unclassified"),
    ]
    await seed_rows(
        state,
        beliefs=[
            {
                "id": row_id,
                "proposition": proposition,
                "owner": owner,
                "creator_kind": kind,
            }
            for row_id, proposition, owner, kind in pair_rows
        ],
    )

    def resolve_body(a, b, new_prop):
        return {
            "belief_a_id": a,
            "belief_b_id": b,
            "resolution": "merge",
            "new_proposition": new_prop,
            "expected_versions": {a: 1, b: 1},
            "reason": "merge contradiction durable database storage",
            "confirmation": True,
        }

    own_merge = await call(
        state.app,
        "POST",
        f"/api/v1/profiles/alpha/conflicts/{encode_conflict_id(ident(20), ident(21))}/resolve",
        bearer=bearer,
        body=resolve_body(ident(20), ident(21), "Transactions keep database updates atomic."),
    )
    assert own_merge.status == 200, own_merge.body
    own_new = own_merge.json["memories"][-1]["id"]
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator,source FROM beliefs WHERE id=:id",
        {"id": own_new},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha", "conflict_resolution")
    assert await sql_rows_pair(state, ident(20), ident(21)) == [
        ("superseded", 2, "gateway:alpha", "known_identity"),
        ("superseded", 2, "gateway:alpha", "known_identity"),
    ]
    assert await sql_row(
        state,
        "SELECT created_by FROM receipts WHERE id=:id",
        {"id": own_merge.json["receipt_ids"][0]},
    ) == ("v4b2b-actor",)

    common_merge = await call(
        state.app,
        "POST",
        f"/api/v1/profiles/alpha/conflicts/{encode_conflict_id(ident(30), ident(31))}/resolve",
        bearer=bearer,
        body=resolve_body(ident(30), ident(31), "Legacy common rows support atomic merges."),
    )
    assert common_merge.status == 200, common_merge.body
    common_new = common_merge.json["memories"][-1]["id"]
    assert await sql_row(
        state,
        "SELECT owner,creator_kind,creator FROM beliefs WHERE id=:id",
        {"id": common_new},
    ) == ("gateway:alpha", "known_identity", "gateway:alpha")
    assert await sql_row(
        state,
        "SELECT owner,creator_kind FROM beliefs WHERE id=:id",
        {"id": ident(30)},
    ) == (None, "legacy_label")
    assert await sql_row(
        state,
        "SELECT owner,creator_kind FROM beliefs WHERE id=:id",
        {"id": ident(31)},
    ) == (None, "legacy_label")

    for a, b in ((ident(40), ident(41)), (ident(50), ident(51))):
        hidden = await call(
            state.app,
            "POST",
            f"/api/v1/profiles/alpha/conflicts/{encode_conflict_id(a, b)}/resolve",
            bearer=bearer,
            body=resolve_body(a, b, "Hidden pair must never merge."),
        )
        assert hidden.status == 404 and hidden.json["error"]["code"] == "E_NOT_FOUND"

    await seed_rows(
        state,
        beliefs=[
            {
                "id": ident(60),
                "proposition": "Propagating owner target belief",
                "owner": "gateway:alpha",
                "creator_kind": "known_identity",
            },
            {
                "id": ident(61),
                "proposition": "Other owner dependent belief",
                "owner": "gateway:beta",
                "creator_kind": "known_identity",
            },
            {
                "id": ident(62),
                "proposition": "Common dependent belief",
                "owner": None,
                "creator_kind": "legacy_label",
            },
        ],
    )
    for dependent in (ident(61), ident(62)):
        await sql(
            state,
            "INSERT INTO claim_relations(source_id,target_id,relation_type,created_at) "
            "VALUES(:s,:t,'derived_from',CURRENT_TIMESTAMP)",
            {"s": dependent, "t": ident(60)},
        )
    propagated = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/beliefs",
        bearer=bearer,
        body=set_body(
            "Replacement owner target belief durable storage",
            replace_belief_id=ident(60),
            expected_versions={ident(60): 1},
        ),
    )
    assert propagated.status == 201, propagated.body
    assert await sql_row(state, "SELECT lifecycle_state,version FROM beliefs WHERE id=:id", {"id": ident(60)}) == (
        "superseded",
        2,
    )
    for dependent in (ident(61), ident(62)):
        assert await sql_row(
            state,
            "SELECT lifecycle_state,version FROM beliefs WHERE id=:id",
            {"id": dependent},
        ) == ("active", 1)


async def sql_rows_pair(state, a, b):
    return await sql(
        state,
        "SELECT lifecycle_state,version,owner,creator_kind FROM beliefs WHERE id IN (:a,:b) ORDER BY id",
        {"a": a, "b": b},
    )


# 6
async def test_gateway_search_reads_own_and_legacy_common_only(tmp_path, similarity_embedder):
    rows = [
        {
            "id": "own",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": "gateway:alpha",
            "creator_kind": "known_identity",
            "confidence": 0.8,
            "created_at": datetime(2025, 1, 1, tzinfo=UTC),
        },
        {
            "id": "common",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": None,
            "creator_kind": "legacy_label",
            "confidence": 0.7,
            "created_at": datetime(2025, 1, 1, tzinfo=UTC),
        },
        {
            "id": "other",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": "gateway:beta",
            "creator_kind": "known_identity",
            "confidence": 0.99,
            "created_at": datetime(2026, 6, 1, tzinfo=UTC),
        },
        {
            "id": "unclass",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": None,
            "creator_kind": "unclassified",
            "confidence": 0.99,
            "created_at": datetime(2026, 6, 1, tzinfo=UTC),
        },
    ]
    registry = await prepare_indexed_registry(tmp_path, rows)
    async with live_server(tmp_path, registry=registry) as (holder, _port, auth):
        state = SimpleNamespace(deps=holder.app.dependencies)
        bearer = mint_token(state, permissions=("memory.read",))
        for mode in ("keyword", "semantic", "graph", "hybrid"):
            response = await call(
                holder.app,
                "POST",
                "/api/v1/profiles/alpha/search",
                bearer=bearer,
                body={
                    "query": "alpha owns beta",
                    "mode": mode,
                    "limit": 10,
                    "filters": {"source": None, "min_confidence": None},
                },
            )
            assert response.status == 200, (mode, response.body)
            body = response.json
            assert set(body) == {"request_id", "results", "total", "trace_id", "degraded"}
            assert {hit["memory"]["id"] for hit in body["results"]} == {"own", "common"}
            assert body["degraded"] == []
            assert_no_owner_metadata(body)
        limited = await call(
            holder.app,
            "POST",
            "/api/v1/profiles/alpha/search",
            bearer=bearer,
            body={
                "query": "alpha owns beta",
                "mode": "keyword",
                "limit": 1,
                "filters": {"source": None, "min_confidence": None},
            },
        )
        assert limited.status == 200, limited.body
        assert limited.json["results"][0]["memory"]["id"] in {"own", "common"}
        assert_no_owner_metadata(limited.json)


# 7
async def test_gateway_context_reads_own_common_and_strips_owner(belief_http):
    from memory_server.application.gateway_retrieval import mask_context_package

    state = belief_http
    await seed_rows(
        state,
        facts=[
            {
                "id": "ctx-own",
                "subject": "ctxneedle",
                "predicate": "describes",
                "object": "own case",
                "owner": "gateway:alpha",
                "creator_kind": "known_identity",
            },
            {
                "id": "ctx-common",
                "subject": "ctxneedle",
                "predicate": "describes",
                "object": "common case",
                "owner": None,
                "creator_kind": "legacy_label",
            },
            {
                "id": "ctx-other",
                "subject": "ctxneedle",
                "predicate": "describes",
                "object": "other case",
                "owner": "gateway:beta",
                "creator_kind": "known_identity",
            },
            {
                "id": "ctx-unclass",
                "subject": "ctxneedle",
                "predicate": "describes",
                "object": "unclass case",
                "owner": None,
                "creator_kind": "unclassified",
            },
        ],
        decisions=[
            {
                "id": "ctx-dec-own",
                "context": "ctxneedle",
                "choice": "own choice",
                "owner": "gateway:alpha",
                "creator_kind": "known_identity",
            },
            {
                "id": "ctx-dec-common",
                "context": "ctxneedle",
                "choice": "common choice",
                "owner": None,
                "creator_kind": "legacy_label",
            },
            {
                "id": "ctx-dec-other",
                "context": "ctxneedle",
                "choice": "other choice",
                "owner": "gateway:beta",
                "creator_kind": "known_identity",
            },
            {
                "id": "ctx-dec-unclass",
                "context": "ctxneedle",
                "choice": "unclass choice",
                "owner": None,
                "creator_kind": "unclassified",
            },
        ],
    )
    bearer = mint_token(state, permissions=("memory.read",))
    response = await call(
        state.app,
        "POST",
        "/api/v1/profiles/alpha/context",
        bearer=bearer,
        body={"task": "ctxneedle", "subject": None},
    )
    assert response.status == 200, response.body
    package = response.json["package"]
    assert tuple(package) == ("facts", "decisions", "total")
    assert {row["id"] for row in package["facts"]} == {"ctx-own", "ctx-common"}
    assert {row["id"] for row in package["decisions"]} == {"ctx-dec-own", "ctx-dec-common"}
    assert package["total"] == len(package["facts"]) + len(package["decisions"])
    for row in package["facts"]:
        assert set(row) == FACT_KEYS and not ({"owner", "creator_kind"} & set(row))
    for row in package["decisions"]:
        assert set(row) == DECISION_KEYS and not ({"owner", "creator_kind"} & set(row))
    assert mask_context_package(package)["total"] == package["total"]
    assert_no_owner_metadata(response.json)


# 8
async def test_gateway_beliefs_and_conflicts_list_visibility_before_limit(belief_http):
    from urllib.parse import urlencode

    from memory_server.application.remote_beliefs import decode_conflict_id

    state = belief_http
    await seed_rows(
        state,
        beliefs=[
            {
                "id": ident(1),
                "proposition": "Own visible belief",
                "owner": "gateway:alpha",
                "creator_kind": "known_identity",
            },
            {"id": ident(2), "proposition": "Common visible belief", "owner": None, "creator_kind": "legacy_label"},
            {
                "id": ident(3),
                "proposition": "Other hidden belief",
                "owner": "gateway:beta",
                "creator_kind": "known_identity",
            },
            {
                "id": ident(4),
                "proposition": "Unclassified hidden belief",
                "owner": None,
                "creator_kind": "unclassified",
            },
        ],
    )
    bearer = mint_token(state, permissions=("belief.read",))
    seen = []
    cursor = None
    while True:
        params = {"limit": 1, **({"cursor": cursor} if cursor else {})}
        response = await http_request(
            state.app,
            "/api/v1/profiles/alpha/beliefs",
            bearer=bearer,
            query=urlencode(params).encode(),
        )
        assert response.status == 200, response.body
        body = response.json
        assert set(body) == {"items", "has_more", "next_cursor", "request_id"}
        seen.extend(item["id"] for item in body["items"])
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert set(seen) == {ident(1), ident(2)} and len(seen) == 2

    pairs = [
        (ident(20), "Docker is better than Podman", "gateway:alpha", "known_identity"),
        (ident(21), "Docker is worse than Podman", None, "legacy_label"),
        (ident(22), "Cats are better than dogs", "gateway:alpha", "known_identity"),
        (ident(23), "Cats are worse than dogs", None, "legacy_label"),
        (ident(40), "Birds are better than fish", "gateway:alpha", "known_identity"),
        (ident(41), "Birds are worse than fish", "gateway:beta", "known_identity"),
        (ident(50), "Trees are better than rocks", None, "unclassified"),
        (ident(51), "Trees are worse than rocks", None, "unclassified"),
    ]
    await seed_rows(
        state,
        beliefs=[
            {"id": row_id, "proposition": prop, "owner": owner, "creator_kind": kind}
            for row_id, prop, owner, kind in pairs
        ],
    )
    expected_pairs = {
        tuple(sorted((ident(20), ident(21)))),
        tuple(sorted((ident(22), ident(23)))),
    }
    seen_pairs = []
    cursor = None
    pages = 0
    while True:
        params = {"limit": 1, **({"cursor": cursor} if cursor else {})}
        response = await http_request(
            state.app,
            "/api/v1/profiles/alpha/conflicts",
            bearer=bearer,
            query=urlencode(params).encode(),
        )
        assert response.status == 200, response.body
        body = response.json
        assert_no_owner_metadata(body)
        for item in body["items"]:
            seen_pairs.append(decode_conflict_id(item["id"]))
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert pages >= 2
    assert set(seen_pairs) == expected_pairs
    assert {ident(40), ident(41), ident(50), ident(51)}.isdisjoint({v for pair in seen_pairs for v in pair})


# 9
async def test_gateway_search_capability_fail_closed_no_unscoped(tmp_path, similarity_embedder, monkeypatch):
    from time import monotonic

    rows = [
        {
            "id": "own",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": "gateway:alpha",
            "creator_kind": "known_identity",
        },
        {
            "id": "common",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": None,
            "creator_kind": "legacy_label",
        },
        {
            "id": "other",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": "gateway:beta",
            "creator_kind": "known_identity",
        },
        {
            "id": "unclass",
            "subject": "alpha",
            "predicate": "owns",
            "object": "beta",
            "owner": None,
            "creator_kind": "unclassified",
        },
    ]
    registry = await prepare_indexed_registry(tmp_path, rows)
    async with live_server(tmp_path, registry=registry) as (holder, _port, auth):
        state = SimpleNamespace(deps=holder.app.dependencies)
        bearer = mint_token(state, permissions=("memory.read",))
        principal = await holder.app.dependencies.tokens.authenticate(bearer, now=datetime.now(UTC))
        ctx = RequestContext("v4b2b-cap", principal, "alpha", None, monotonic() + 60)
        async with holder.app.dependencies.leases.acquire(ctx) as scope:
            provider = scope.application.read_resources().provider
            router = await scope.application.retrieval._get_embedding_router()
            graph_router = await scope.application.graph._get_graph_router()

            async def vector_probe(collection=None):
                return False

            monkeypatch.setattr(router._vector_provider, "supports_owner_filter", vector_probe)
            monkeypatch.setattr(graph_router, "supports_owner_filter", lambda: False)
            scopes = []
            original_search = provider.search_facts_in_session

            async def spy(session, **kwargs):
                scopes.append(kwargs.get("owner_scope"))
                return await original_search(session, **kwargs)

            monkeypatch.setattr(provider, "search_facts_in_session", spy)

            async with provider._session_factory() as session:
                with pytest.raises(ValueError):
                    await provider.search_facts_in_session(
                        session,
                        text="alpha",
                        limit=1,
                        include_inactive=False,
                        owner_scope="",
                    )
                with pytest.raises(ValueError):
                    await provider.search_facts_in_session(
                        session,
                        text="alpha",
                        limit=1,
                        include_inactive=False,
                        owner_scope=123,
                    )
                scopes.clear()

        for mode in ("semantic", "graph", "hybrid"):
            response = await call(
                holder.app,
                "POST",
                "/api/v1/profiles/alpha/search",
                bearer=bearer,
                body={
                    "query": "alpha owns beta",
                    "mode": mode,
                    "limit": 10,
                    "filters": {"source": None, "min_confidence": None},
                },
            )
            assert response.status == 503, (mode, response.body)
            assert response.json["error"]["code"] == "E_PROJECTION_UNAVAILABLE"
            assert "results" not in response.json and response.json.get("degraded") is None

        context_response = await call(
            holder.app,
            "POST",
            "/api/v1/profiles/alpha/context",
            bearer=bearer,
            body={"task": "alpha owns beta", "subject": None},
        )
        assert context_response.status == 200, context_response.body
        package = context_response.json["package"]
        assert tuple(package) == ("facts", "decisions", "total")
        assert {row["id"] for row in package["facts"]} == {"own", "common"}
        assert_no_owner_metadata(context_response.json)

        keyword = await call(
            holder.app,
            "POST",
            "/api/v1/profiles/alpha/search",
            bearer=bearer,
            body={
                "query": "alpha owns beta",
                "mode": "keyword",
                "limit": 10,
                "filters": {"source": None, "min_confidence": None},
            },
        )
        assert keyword.status == 200 and scopes
        assert all(scope == "gateway:alpha" for scope in scopes), scopes

        async def old_signature(
            session,
            *,
            text,
            limit,
            include_inactive,
            memory_types=(),
            lifecycle_states=(),
            min_confidence=None,
        ):
            raise TypeError("unexpected keyword argument 'owner_scope'")

        monkeypatch.setattr(provider, "search_facts_in_session", old_signature)
        old_fts = await call(
            holder.app,
            "POST",
            "/api/v1/profiles/alpha/search",
            bearer=bearer,
            body={
                "query": "alpha owns beta",
                "mode": "keyword",
                "limit": 10,
                "filters": {"source": None, "min_confidence": None},
            },
        )
        assert old_fts.status == 503
        assert old_fts.json["error"]["code"] == "E_PROJECTION_UNAVAILABLE"


# 10
async def test_sqlite_provider_owner_scope_branches_and_limits():
    from memory_server.models import Belief, Fact, Skill

    def with_owner(model, owner, kind):
        model._owner = owner
        model._creator_kind = kind
        return model

    def list_query(memory_types):
        return d.MemoryListQuery(
            limit=10,
            cursor=None,
            memory_types=memory_types,
            lifecycle_states=[],
            min_confidence=None,
            max_confidence=None,
            source=None,
            tags=[],
            authority_level=None,
            epistemic_status=None,
            created_from=None,
            created_to=None,
            updated_from=None,
            updated_to=None,
            valid_at=None,
            risk_tags=[],
        )

    for no_fts in (False, True):
        provider = SQLiteProvider(url="sqlite+aiosqlite:///:memory:")
        await provider.initialize()
        try:
            for name, owner, kind in (
                ("own", "gateway:alpha", "known_identity"),
                ("common", None, "legacy_label"),
                ("other", "gateway:beta", "known_identity"),
                ("unclass", None, "unclassified"),
            ):
                await provider.create_fact(
                    with_owner(
                        Fact(
                            id=f"fact-{name}",
                            subject="scope",
                            predicate="contains",
                            object=f"needle {name}",
                            dedup_key=f"dedup-{name}",
                            confidence=0.8,
                        ),
                        owner,
                        kind,
                    )
                )
                await provider.create_belief(
                    with_owner(
                        Belief(
                            id=f"belief-{name}",
                            proposition=f"scope needle belief {name}",
                            confidence=0.8,
                        ),
                        owner,
                        kind,
                    )
                )
            await provider.create_skill(
                Skill(
                    id="skill-own",
                    name="scope skill",
                    purpose="scope needle skill",
                    steps=["step one"],
                    source="agent",
                    creator="agent",
                )
            )
            if no_fts:
                async with provider._session_factory() as session, session.begin():
                    await session.execute(text("DROP TABLE facts_fts"))
            for filtered in (False, True):
                async with provider._session_factory() as session:
                    common_kwargs = {
                        "text": "needle",
                        "include_inactive": False,
                        "owner_scope": "gateway:alpha",
                    }
                    if filtered:
                        common_kwargs["memory_types"] = ("fact",)
                    limited = await provider.search_facts_in_session(session, limit=1, **common_kwargs)
                    assert len(limited) == 1 and limited[0].id in {"fact-own", "fact-common"}
                    everyone = await provider.search_facts_in_session(session, limit=10, **common_kwargs)
                    assert {fact.id for fact in everyone} == {"fact-own", "fact-common"}
                    unscoped = await provider.search_facts_in_session(
                        session,
                        text="needle",
                        limit=10,
                        include_inactive=False,
                        **({"memory_types": ("fact",)} if filtered else {}),
                    )
                    assert {fact.id for fact in unscoped} == {
                        "fact-own",
                        "fact-common",
                        "fact-other",
                        "fact-unclass",
                    }
                    for bad in ("", 123):
                        with pytest.raises(ValueError):
                            await provider.search_facts_in_session(
                                session, limit=1, **{**common_kwargs, "owner_scope": bad}
                            )
            async with provider._session_factory() as session:
                scoped_beliefs = await provider.read_memory_page(
                    session, list_query(["belief"]), owner_scope="gateway:alpha"
                )
                assert {r.memory["id"] for r in scoped_beliefs.records} == {
                    "belief-own",
                    "belief-common",
                }
                scoped_skills = await provider.read_memory_page(
                    session, list_query(["skill"]), owner_scope="gateway:alpha"
                )
                assert scoped_skills.records == ()
                unscoped_beliefs = await provider.read_memory_page(session, list_query(["belief"]))
                assert {r.memory["id"] for r in unscoped_beliefs.records} == {
                    "belief-own",
                    "belief-common",
                    "belief-other",
                    "belief-unclass",
                }
                unscoped_skills = await provider.read_memory_page(session, list_query(["skill"]))
                assert {r.memory["id"] for r in unscoped_skills.records} == {"skill-own"}
        finally:
            await provider.close()


# 11
async def test_legacy_inventory_classification_read_only():
    from memory_server.models import Belief, Decision, Fact

    provider = SQLiteProvider(url="sqlite+aiosqlite:///:memory:")
    await provider.initialize()
    try:
        classes = (
            ("known", "gateway:alpha", "known_identity"),
            ("other", "gateway:beta", "known_identity"),
            ("legacy", None, "legacy_label"),
            ("unclass", None, "unclassified"),
        )
        for label, owner, kind in classes:
            fact = Fact(
                id=f"inv-fact-{label}",
                subject="inventoryneedle",
                predicate="contains",
                object=f"inventoryneedle {label}",
                dedup_key=f"inv-{label}",
                confidence=0.8,
            )
            fact._owner = owner
            fact._creator_kind = kind
            await provider.create_fact(fact)
            decision = Decision(
                id=f"inv-dec-{label}",
                context=f"invctx {label}",
                choice=f"invchoice {label}",
                reason="inventory",
                confidence=0.7,
            )
            decision._owner = owner
            decision._creator_kind = kind
            await provider.create_decision(decision)
            belief = Belief(
                id=f"inv-belief-{label}",
                proposition=f"inventoryneedle belief {label}",
                confidence=0.7,
            )
            belief._owner = owner
            belief._creator_kind = kind
            await provider.create_belief(belief)
        inventory_sql = (
            "SELECT 'facts' AS table_name, creator_kind, owner IS NULL AS owner_null, COUNT(*) AS n "
            "FROM facts GROUP BY creator_kind, owner IS NULL "
            "UNION ALL "
            "SELECT 'decisions', creator_kind, owner IS NULL, COUNT(*) FROM decisions "
            "GROUP BY creator_kind, owner IS NULL "
            "UNION ALL "
            "SELECT 'beliefs', creator_kind, owner IS NULL, COUNT(*) FROM beliefs "
            "GROUP BY creator_kind, owner IS NULL "
            "ORDER BY table_name, creator_kind, owner_null"
        )
        async with provider._session_factory() as session:
            rows = [tuple(row) for row in await session.execute(text(inventory_sql))]
        expected = []
        for table in ("beliefs", "decisions", "facts"):
            expected.extend(
                [
                    (table, "known_identity", 0, 2),
                    (table, "legacy_label", 1, 1),
                    (table, "unclassified", 1, 1),
                ]
            )
        assert rows == expected
        async with provider._session_factory() as session:
            facts = await provider.search_facts_in_session(
                session,
                text="inventoryneedle",
                limit=10,
                include_inactive=False,
                owner_scope="gateway:alpha",
            )
            assert {f.id for f in facts} == {"inv-fact-known", "inv-fact-legacy"}
            query = d.MemoryListQuery(
                limit=10,
                cursor=None,
                memory_types=["belief"],
                lifecycle_states=[],
                min_confidence=None,
                max_confidence=None,
                source=None,
                tags=[],
                authority_level=None,
                epistemic_status=None,
                created_from=None,
                created_to=None,
                updated_from=None,
                updated_to=None,
                valid_at=None,
                risk_tags=[],
            )
            page = await provider.read_memory_page(session, query, owner_scope="gateway:alpha")
            assert {r.memory["id"] for r in page.records} == {
                "inv-belief-known",
                "inv-belief-legacy",
            }
            decisions = await provider.read_memory_page(
                session,
                d.MemoryListQuery(**{**query.model_dump(), "memory_types": ["decision"]}),
                owner_scope="gateway:alpha",
            )
            assert {r.memory["id"] for r in decisions.records} == {
                "inv-dec-known",
                "inv-dec-legacy",
            }
            counts = [
                (await session.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one()
                for table in ("facts", "decisions", "beliefs")
            ]
        assert counts == [4, 4, 4]
    finally:
        await provider.close()


# 12
def test_native_plugin_head_pins_unchanged():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration
    from memory_server.native import schema_v1

    root = Path(__file__).resolve().parents[1]
    assert schema_v1.schema_hash() == ("566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8")
    artifact = root / "plugin-dist" / "memory_server_proxy"
    assert hashlib.sha256((artifact / "schema_v1.json").read_bytes()).hexdigest() == (
        "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d"
    )
    assert hashlib.sha256((artifact / "system_prompt.txt").read_bytes()).hexdigest() == (
        "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539"
    )
    for schema in schema_v1.tool_schemas():
        props = schema["parameters"]["properties"]
        assert "owner" not in props and "all_owners" not in props
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0012"})
    graph = ScriptDirectory.from_config(Config(str(root / "alembic.ini")))
    assert graph.get_heads() == ["0012"]
    belief_service = root / "src/memory_server/application/belief_service.py"
    assert hashlib.sha256(belief_service.read_bytes()).hexdigest() == (
        "504ffe854ffe5741e172d8c09766f76279876aa032b707747ae2f53e5cd716e2"
    )
