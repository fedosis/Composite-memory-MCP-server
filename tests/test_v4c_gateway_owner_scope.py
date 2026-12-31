"""V4C owner-scope coverage: S07/S15/S14/S16/S09/S17/S11 and S10 refusal."""

from __future__ import annotations

import hashlib
import inspect
import json
import re
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import event, text
from storage.models.belief import BeliefORM
from storage.models.decision import DecisionORM
from storage.models.fact import FactORM
from storage.models.relation import ClaimRelationORM
from storage.models.skill import SkillORM

from memory_server.gateway_contracts import dto as d
from memory_server.providers.sqlite_provider import SQLiteProvider
from memory_server.transports.http.errors import HttpError
from tests.gateway.test_admission_dry_run import context as admission_context
from tests.gateway.test_admission_dry_run import post as admission_post
from tests.gateway.test_graph_reads import ent_id, rel_id, relation_auth
from tests.gateway.test_graph_reads import get as graph_get
from tests.gateway.test_http_beliefs import (
    belief_http as belief_http,
)
from tests.gateway.test_http_beliefs import (
    context as belief_context,
)
from tests.gateway.test_http_beliefs import (
    http as belief_http_get,
)
from tests.gateway.test_http_beliefs import (
    ident as belief_ident,
)
from tests.gateway.test_http_beliefs import (
    orm_seed as belief_orm_seed,
)
from tests.gateway.test_http_beliefs import (
    sql as belief_sql,
)
from tests.gateway.test_http_diagnostics import (
    REFLECT,
    S10,
    _seed_diag,
)
from tests.gateway.test_http_diagnostics import (
    _http as diagnostic_http_call,
)
from tests.gateway.test_http_diagnostics import (
    diagnostic_http as diagnostic_http,
)
from tests.gateway.test_http_diagnostics import shell as shell  # noqa: F401
from tests.gateway.test_http_lifecycle import (
    ROOT,
)
from tests.gateway.test_http_lifecycle import (
    edges as lifecycle_edges,
)
from tests.gateway.test_http_lifecycle import (
    lifecycle as lifecycle,
)
from tests.gateway.test_http_lifecycle import (
    payload as lifecycle_payload,
)
from tests.gateway.test_http_lifecycle import (
    post as lifecycle_post,
)
from tests.gateway.test_http_lifecycle import (
    seed as lifecycle_seed,
)
from tests.gateway.test_http_lifecycle import (
    snapshot as lifecycle_snapshot,
)
from tests.gateway.test_http_relations import _s16c_http
from tests.gateway.test_http_relations import s16c as s16c
from tests.gateway.test_http_retrieval import http_request, live_server, read_scope
from tests.gateway.test_http_shell import code, request, rows
from tests.gateway.test_memory_reads import (
    IDS as READ_IDS,
)
from tests.gateway.test_memory_reads import (
    STAMP as READ_STAMP,
)
from tests.gateway.test_memory_reads import (
    reads as reads,
)
from tests.gateway.test_memory_reads import (
    seed as read_seed,
)
from tests.gateway.test_mutation_preview import (
    change as preview_change,
)
from tests.gateway.test_mutation_preview import (
    inspection_http as inspection_http,
)
from tests.gateway.test_mutation_preview import (
    payload as preview_payload,
)
from tests.gateway.test_mutation_preview import (
    preview as preview_request,
)
from tests.gateway.test_mutation_preview import (
    seed as preview_seed,
)

STAMP = datetime(2026, 1, 1, tzinfo=UTC)


async def _seed_memory(
    provider,
    kind,
    ident,
    *,
    owner=None,
    creator_kind="legacy_label",
    version=None,
    confidence=0.8,
    created_at=STAMP,
    lifecycle_state="active",
):
    common = dict(
        id=ident,
        confidence=confidence,
        source="V4C_SOURCE",
        creator="V4C_CREATOR",
        created_at=created_at,
        updated_at=created_at,
        lifecycle_state=lifecycle_state,
        verification_status="candidate",
        version=(1 if kind == "belief" else "1") if version is None else version,
    )
    if kind == "fact":
        row = FactORM(
            **common,
            subject="v4c-subject",
            predicate="relates",
            object="v4c-object-" + ident,
            dedup_key=ident,
            owner=owner,
            creator_kind=creator_kind,
        )
    elif kind == "belief":
        row = BeliefORM(
            **common,
            proposition="V4C proposition " + ident,
            tags=[],
            source_ids=[],
            owner=owner,
            creator_kind=creator_kind,
        )
    elif kind == "decision":
        row = DecisionORM(
            **common,
            context="v4c-context",
            choice="v4c-choice",
            dedup_key=ident,
            rejected_alternatives="[]",
            reason="v4c-reason",
            owner=owner,
            creator_kind=creator_kind,
        )
    elif kind == "skill":
        row = SkillORM(
            **common,
            name="v4c-skill",
            purpose="v4c-purpose",
            steps="[]",
            constraints="[]",
            validation="[]",
            success_rate=0.9,
        )
    else:
        raise AssertionError(kind)
    async with provider._session_factory() as session, session.begin():
        session.add(row)
    return ident


async def _update_owner(state, ident, table, owner, creator_kind):
    await belief_sql(
        state,
        f"UPDATE {table} SET owner=:owner, creator_kind=:kind WHERE id=:id",
        {"owner": owner, "kind": creator_kind, "id": ident},
    )


def _memory_fields():
    return set(d.Memory.model_fields)


def _reset_rate(app):
    app.guard.pre_auth.buckets.clear()
    app.guard.per_token.buckets.clear()


async def test_provider_read_memory_and_visible_ids_contract(tmp_path):
    provider = SQLiteProvider("sqlite+aiosqlite:///" + str(tmp_path / "v4c-provider.sqlite"))
    await provider.initialize()
    try:
        own = await _seed_memory(provider, "fact", "own-fact", owner="gateway:alpha", creator_kind="known_identity")
        common = await _seed_memory(provider, "decision", "common-decision", owner=None, creator_kind="legacy_label")
        other = await _seed_memory(provider, "fact", "other-fact", owner="gateway:beta", creator_kind="known_identity")
        unclassified = await _seed_memory(provider, "belief", "unclass-belief", owner=None, creator_kind="unclassified")
        skill = await _seed_memory(provider, "skill", "skill-row")
        collision = "own-collision"
        await _seed_memory(provider, "fact", collision, owner="gateway:alpha", creator_kind="known_identity")
        await _seed_memory(provider, "belief", collision, owner="gateway:alpha", creator_kind="known_identity")

        async with provider._session_factory() as session:
            for ident in (own, common):
                record = await provider.read_memory(session, ident, owner_scope="gateway:alpha")
                assert record.memory["id"] == ident
                assert "owner" not in record.memory and "creator_kind" not in record.memory
            for ident in (other, unclassified, skill):
                with pytest.raises(HttpError) as caught:
                    await provider.read_memory(session, ident, owner_scope="gateway:alpha")
                assert caught.value.code == "E_NOT_FOUND"
            with pytest.raises(HttpError) as caught:
                await provider.read_memory(session, collision, owner_scope="gateway:alpha")
            assert caught.value.code == "E_VALIDATION"
            with pytest.raises(HttpError) as caught:
                await provider.read_memory(session, skill, "skill", owner_scope="gateway:alpha")
            assert caught.value.code == "E_NOT_FOUND"
            assert (await provider.read_memory(session, skill, "skill")).memory_type == "skill"
            for bad in ("", 1):
                with pytest.raises(ValueError):
                    await provider.read_memory(session, own, owner_scope=bad)
            expected = frozenset({own, common, collision})
            visible = await provider.visible_memory_ids(
                session, (own, common, collision, other, unclassified, skill), "gateway:alpha"
            )
            assert visible == expected
            assert await provider.visible_memory_ids(session, (), "gateway:alpha") == frozenset()
            for bad_owner in ("", 1):
                with pytest.raises(ValueError):
                    await provider.visible_memory_ids(session, (own,), bad_owner)
            for bad_ids in (["own-fact"], tuple(f"id-{i}" for i in range(513)), ("",), ("x" * 1025,)):
                with pytest.raises(ValueError):
                    await provider.visible_memory_ids(session, bad_ids, "gateway:alpha")
    finally:
        await provider.close()


async def test_s07_memory_list_and_point_reads_filter_before_limit(reads):
    r = reads
    provider = r.providers["alpha"]
    own = str(uuid4())
    common = str(uuid4())
    other = str(uuid4())
    unclassified = str(uuid4())
    skill = str(uuid4())
    await read_seed(provider, "fact", ident=own, marker="own", at=READ_STAMP + timedelta(days=2))
    await read_seed(provider, "belief", ident=common, marker="common", at=READ_STAMP + timedelta(days=1))
    await read_seed(provider, "fact", ident=other, marker="other", at=READ_STAMP + timedelta(days=3))
    await read_seed(provider, "decision", ident=unclassified, marker="unclass", at=READ_STAMP + timedelta(days=4))
    await read_seed(provider, "skill", ident=skill, marker="skill", at=READ_STAMP + timedelta(days=5))
    async with provider._session_factory() as session, session.begin():
        await session.execute(
            text("UPDATE facts SET owner=:o, creator_kind='known_identity', confidence=0.99 WHERE id=:id"),
            {"o": "gateway:alpha", "id": own},
        )
        await session.execute(
            text("UPDATE beliefs SET owner=NULL, creator_kind='legacy_label', confidence=0.98 WHERE id=:id"),
            {"id": common},
        )
        await session.execute(
            text("UPDATE facts SET owner=:o, creator_kind='known_identity', confidence=0.99 WHERE id=:id"),
            {"o": "gateway:beta", "id": other},
        )
        await session.execute(
            text("UPDATE decisions SET owner=NULL, creator_kind='unclassified', confidence=0.99 WHERE id=:id"),
            {"id": unclassified},
        )

    expected_visible = {READ_IDS["fact"], READ_IDS["belief"], READ_IDS["decision"], own, common}
    hidden = {other, unclassified, skill, READ_IDS["skill"]}
    found, cursor = [], None
    while True:
        query = {"limit": 1}
        if cursor:
            query["cursor"] = cursor
        _reset_rate(r.app)
        page = await r.call(query=query)
        assert page.status == 200, page.body
        found.extend(item["id"] for item in page.json["items"])
        cursor = page.json["next_cursor"]
        if not cursor:
            break
    assert set(found) == expected_visible and len(found) == len(expected_visible)
    assert not (set(found) & hidden)

    kinds = {
        own: ("fact", 1),
        common: ("belief", 1),
        other: ("fact", 1),
        unclassified: ("decision", None),
        skill: ("skill", None),
        READ_IDS["skill"]: ("skill", None),
    }
    for ident in hidden:
        for path, query in (
            ("memories/" + ident, None),
            ("memories/" + ident + "/receipt", None),
            ("memories/" + ident + "/history", None),
            ("lookup", {"kind": "memory", "id": ident}),
            ("lookup", {"kind": "receipt", "id": ident}),
        ):
            _reset_rate(r.app)
            response = await r.call(path, query=query)
            code(response, "E_NOT_FOUND", 404)
            assert ident not in response.body.decode()
        kind, revision = kinds[ident]
        _reset_rate(r.app)
        reveal = await r.call(
            "memories/" + ident + "/reveal",
            method="POST",
            bearer=r.revealer,
            body=dict(reason="inspection", memory_type=kind, expected_revision=revision),
        )
        code(reveal, "E_NOT_FOUND", 404)
    for ident, kind in ((own, "fact"), (common, "belief")):
        for path, query in (
            ("memories/" + ident, None),
            ("memories/" + ident + "/receipt", None),
            ("memories/" + ident + "/history", None),
            ("lookup", {"kind": "memory", "id": ident}),
            ("lookup", {"kind": "receipt", "id": ident}),
        ):
            _reset_rate(r.app)
            response = await r.call(path, query=query)
            assert response.status == 200, response.body
            assert "owner" not in response.body.decode()
            assert "creator_kind" not in response.body.decode()
        _reset_rate(r.app)
        reveal = await r.call(
            "memories/" + ident + "/reveal",
            method="POST",
            bearer=r.revealer,
            body=dict(reason="inspection", memory_type=kind, expected_revision=1),
        )
        assert reveal.status == 200, reveal.body
        assert set(reveal.json) == _memory_fields()
        assert "owner" not in reveal.body.decode() and "creator_kind" not in reveal.body.decode()


async def test_s15_beliefs_get_scope_and_module_seam(belief_http):
    state = belief_http
    own, common, other, unclass, skill = (belief_ident(i) for i in (1, 2, 3, 4, 5))
    await belief_orm_seed(
        state,
        [
            dict(id=own, proposition="own", version=1),
            dict(id=common, proposition="common", version=1, owner=None, creator_kind="legacy_label"),
            dict(id=other, proposition="other", version=1, owner="gateway:beta", creator_kind="known_identity"),
            dict(id=unclass, proposition="unclass", version=1, owner=None, creator_kind="unclassified"),
        ],
    )
    await belief_sql(
        state,
        "INSERT INTO skills(id,name,version,purpose,steps,constraints,validation,success_rate,"
        "creator,created_at,updated_at,confidence,verification_status,lifecycle_state) "
        "VALUES (:id,'n','1','p','[]','[]','[]',0,'test',:d,:d,0.5,'candidate','active')",
        {"id": skill, "d": "2026-10-30 00:00:00.000000"},
    )
    for ident in (own, common):
        response = await belief_http_get(state, "beliefs/" + ident)
        assert response.status == 200, response.body
        assert response.json["id"] == ident and response.json["revision"] == 1
        assert response.json["source_version"] == 1
        assert response.headers["etag"] == f'"m:belief:{ident}:1"'
    for ident in (other, unclass, skill):
        response = await belief_http_get(state, "beliefs/" + ident)
        code(response, "E_NOT_FOUND", 404)
        assert "etag" not in response.headers
    listing = await belief_http_get(state, "beliefs", query=b"limit=10")
    assert listing.status == 200, listing.body
    ids = {item["id"] for item in listing.json["items"]}
    assert ids == {own, common}

    from memory_server.application import remote_beliefs

    assert inspect.isfunction(remote_beliefs.BeliefsReadHandler._read)
    assert remote_beliefs.BeliefsReadHandler._read.__name__ == "_owned_read"
    assert callable(getattr(remote_beliefs, "_owned_read", None))
    assert remote_beliefs.BeliefsReadHandler._read is remote_beliefs._owned_read


async def test_s14_lifecycle_own_only_root_and_own_propagation(lifecycle):
    h = lifecycle
    await lifecycle_seed(h, ROOT, kind="fact")
    r = await lifecycle_post(h, op="transition", ident=ROOT, kind="fact")
    assert r.status == 200, r.body

    hidden_roots = []
    for index, (owner, kind_name) in enumerate(
        ((None, "legacy_label"), ("gateway:beta", "known_identity"), (None, "unclassified")), start=1
    ):
        ident = f"00000000-0000-0000-0000-00000000002{index}"
        await lifecycle_seed(h, ident, kind="fact")
        async with h.factories["alpha"]() as session, session.begin():
            await session.execute(
                text("UPDATE facts SET owner=:o, creator_kind=:k WHERE id=:id"),
                {"o": owner, "k": kind_name, "id": ident},
            )
        hidden_roots.append(ident)
    for ident in hidden_roots:
        for op in ("transition", "invalidate"):
            for version in (1, 99):
                before = await lifecycle_snapshot(h)
                body = lifecycle_payload(op, kind="fact", expected_version=version)
                response = await lifecycle_post(h, op=op, ident=ident, kind="fact", body=body)
                code(response, "E_NOT_FOUND", 404)
                assert await lifecycle_snapshot(h) == before
    before = await lifecycle_snapshot(h)
    code(await lifecycle_post(h, op="transition", ident=ROOT, kind="skill"), "E_VALIDATION", 422)
    assert await lifecycle_snapshot(h) == before

    own_root = "00000000-0000-0000-0000-000000000031"
    own_child = "00000000-0000-0000-0000-000000000032"
    legacy_child = "00000000-0000-0000-0000-000000000033"
    other_child = "00000000-0000-0000-0000-000000000034"
    unclass_child = "00000000-0000-0000-0000-000000000035"
    for ident in (own_root, own_child, legacy_child, other_child, unclass_child):
        await lifecycle_seed(h, ident, kind="fact")
    async with h.factories["alpha"]() as session, session.begin():
        await session.execute(
            text("UPDATE facts SET owner=NULL, creator_kind='legacy_label' WHERE id=:id"), {"id": legacy_child}
        )
        await session.execute(
            text("UPDATE facts SET owner='gateway:beta', creator_kind='known_identity' WHERE id=:id"),
            {"id": other_child},
        )
        await session.execute(
            text("UPDATE facts SET owner=NULL, creator_kind='unclassified' WHERE id=:id"), {"id": unclass_child}
        )
    await lifecycle_edges(
        h,
        [
            (own_child, own_root, "derived_from"),
            (legacy_child, own_root, "derived_from"),
            (other_child, own_root, "derived_from"),
            (unclass_child, own_root, "derived_from"),
        ],
    )
    before = await lifecycle_snapshot(h)
    hidden_ids = [legacy_child, other_child, unclass_child]
    hidden_before = {
        table: [row for row in before[table] if any(ident in repr(row) for ident in hidden_ids)]
        for table in before
    }
    response = await lifecycle_post(h, op="invalidate", ident=own_root, kind="fact")
    assert response.status == 200, response.body
    assert [item["memory_id"] for item in response.json["propagated"]] == [own_child]
    assert response.json["to_state"] == "discarded"
    after = await lifecycle_snapshot(h)
    for table in after:
        hidden_after = [row for row in after[table] if any(ident in repr(row) for ident in hidden_ids)]
        assert hidden_after == hidden_before[table], table
    own_rows = [row for row in after["facts"] if row["id"] == own_child]
    assert own_rows and own_rows[0]["confidence"] == 0.64 and own_rows[0]["version"] == "2"
    for ident in hidden_ids:
        assert ident not in json.dumps(response.json)


def _body_for_relation(src, tgt, version=1):
    return {
        "source_id": src,
        "target_id": tgt,
        "relation_type": "supports",
        "expected_versions": {src: version, tgt: version},
        "reason": "v4c",
    }


def _delete_body_for(src, tgt, version=1):
    return {
        "expected_versions": {src: version, tgt: version},
        "expected_version": 1,
        "reason": "v4c",
        "confirmation": True,
    }


async def _relation_tables(state):
    tables = (
        "facts",
        "beliefs",
        "decisions",
        "skills",
        "claim_relations",
        "relation_revisions",
        "receipts",
        "outbox_entries",
    )
    return {
        table: await belief_sql(state, f'SELECT * FROM "{table}" ORDER BY rowid')
        for table in tables
    }


async def test_s16_relations_create_delete_own_only(s16c):
    state = s16c
    from memory_server.application.graph_read_service import relation_id

    async with state.deps.leases.acquire(belief_context(state)) as scope:
        provider = scope.application.read_resources().provider
    legacy = str(uuid4())
    other = str(uuid4())
    unclass = str(uuid4())
    skill = str(uuid4())
    await _seed_memory(provider, "fact", legacy, owner=None, creator_kind="legacy_label")
    await _seed_memory(provider, "belief", other, owner="gateway:beta", creator_kind="known_identity")
    await _seed_memory(provider, "fact", unclass, owner=None, creator_kind="unclassified")
    await _seed_memory(provider, "skill", skill)

    own1 = belief_ident(1)
    first = await _s16c_http(state)
    assert first.status == 201, first.body
    deleted = await _s16c_http(state, deleted=True, revision=1)
    assert deleted.status == 200, deleted.body

    columns = await belief_sql(state, "PRAGMA table_info(claim_relations)")
    names = {row[1] for row in columns}
    assert "owner" not in names and "creator_kind" not in names

    before = await _relation_tables(state)
    combos = [
        (own1, legacy),
        (legacy, own1),
        (own1, other),
        (other, own1),
        (own1, unclass),
        (unclass, own1),
        (own1, skill),
        (skill, own1),
        (legacy, other),
    ]
    for source, target in combos:
        create = await request(
            state.app,
            "/api/v1/profiles/alpha/relations",
            method="POST",
            bearer=state.bearer,
            body=_body_for_relation(source, target),
            headers=(("Idempotency-Key", str(uuid4())),),
        )
        code(create, "E_NOT_FOUND", 404)
        delete = await request(
            state.app,
            "/api/v1/profiles/alpha/relations/" + relation_id(source, target, "supports"),
            method="DELETE",
            bearer=state.bearer,
            body=_delete_body_for(source, target),
            headers=(("Idempotency-Key", str(uuid4())),),
        )
        code(delete, "E_NOT_FOUND", 404)
    assert await _relation_tables(state) == before


async def test_s09_relations_reads_owner_filter(tmp_path):
    async with live_server(tmp_path) as (holder, port, _):
        auth = await relation_auth(holder, permissions=("relation.read",))
        async with await read_scope(holder, auth) as scope:
            provider = scope.application.read_resources().provider
            own_fact = str(uuid4())
            own_belief = str(uuid4())
            common_fact = str(uuid4())
            common_decision = str(uuid4())
            other_fact = str(uuid4())
            unclass_belief = str(uuid4())
            skill = str(uuid4())
            await _seed_memory(provider, "fact", own_fact, owner="gateway:alpha", creator_kind="known_identity")
            await _seed_memory(provider, "belief", own_belief, owner="gateway:alpha", creator_kind="known_identity")
            await _seed_memory(provider, "fact", common_fact, owner=None, creator_kind="legacy_label")
            await _seed_memory(provider, "decision", common_decision, owner=None, creator_kind="legacy_label")
            await _seed_memory(provider, "fact", other_fact, owner="gateway:beta", creator_kind="known_identity")
            await _seed_memory(provider, "belief", unclass_belief, owner=None, creator_kind="unclassified")
            await _seed_memory(provider, "skill", skill)
            visible = [
                (own_fact, own_belief, "supports", "2026-10-30 00:00:00.000000"),
                (own_fact, common_fact, "contradicts", "2026-10-30 00:00:01.000000"),
                (common_fact, common_decision, "supports", "2026-10-30 00:00:02.000000"),
            ]
            hidden = [
                (own_fact, other_fact, "supports", "2026-10-30 00:00:10.000000"),
                (other_fact, common_fact, "supports", "2026-10-30 00:00:11.000000"),
                (unclass_belief, own_fact, "supports", "2026-10-30 00:00:12.000000"),
                (skill, own_fact, "supports", "2026-10-30 00:00:13.000000"),
                (own_belief, other_fact, "derives", "2026-10-30 00:00:14.000000"),
            ]
            async with scope.application.read_resources().session_factory() as session, session.begin():
                for source, target, kind, created in visible + hidden:
                    await session.execute(
                        text("INSERT INTO claim_relations VALUES (:s,:t,:r,:d)"),
                        {"s": source, "t": target, "r": kind, "d": created},
                    )
        visible_ids = {rel_id(s, t, k) for s, t, k, _ in visible}
        hidden_ids = {rel_id(s, t, k) for s, t, k, _ in hidden}
        found, cursor = [], None
        while True:
            query = {"limit": 1}
            if cursor:
                query["cursor"] = cursor
            status, body = await graph_get(port, auth, "relations?" + __import__("urllib.parse").parse.urlencode(query))
            assert status == 200, body
            found.extend(item["id"] for item in body["items"])
            cursor = body["next_cursor"]
            if not cursor:
                break
        assert set(found) == visible_ids and len(found) == len(visible_ids)
        assert not (set(found) & hidden_ids)
        visible_id = rel_id(*visible[0][:3])
        hidden_id = rel_id(*hidden[0][:3])
        status, item = await graph_get(port, auth, "relations/" + visible_id)
        assert status == 200 and item["revision"] == 1 and item["id"] == visible_id
        assert "owner" not in json.dumps(item) and "creator_kind" not in json.dumps(item)
        headers = {}
        status, error = await http_request(
            port, "GET", "/api/v1/profiles/alpha/relations/" + hidden_id, headers=auth, response_headers=headers
        )
        assert status == 404 and error["error"]["code"] == "E_NOT_FOUND" and "etag" not in headers
        status, error = await graph_get(port, auth, f"memories/{other_fact}/relations")
        assert (status, error["error"]["code"]) == (404, "E_NOT_FOUND")
        status, incident = await graph_get(port, auth, f"memories/{own_fact}/relations")
        assert status == 200, incident
        ids = {item["id"] for item in incident["items"]}
        assert ids == {rel_id(own_fact, own_belief, "supports"), rel_id(own_fact, common_fact, "contradicts")}
        assert "owner" not in json.dumps(incident) and "creator_kind" not in json.dumps(incident)


async def test_s09_graph_reads_owner_filter_and_capability(tmp_path, monkeypatch):
    from memory_server.providers.graph_provider import SimpleGraph

    async with live_server(tmp_path) as (holder, port, _):
        auth = await relation_auth(holder, permissions=("graph.read",))
        async with await read_scope(holder, auth) as scope:
            provider = scope.application.read_resources().provider
            graph = scope.runtime.dependencies.graph
            own = str(uuid4())
            common = str(uuid4())
            hidden = str(uuid4())
            unclass = str(uuid4())
            missing = str(uuid4())
            await _seed_memory(provider, "fact", own, owner="gateway:alpha", creator_kind="known_identity")
            await _seed_memory(provider, "fact", common, owner=None, creator_kind="legacy_label")
            await _seed_memory(provider, "fact", hidden, owner="gateway:beta", creator_kind="known_identity")
            await _seed_memory(provider, "fact", unclass, owner=None, creator_kind="unclassified")
            await _seed_memory(provider, "fact", missing, owner=None, creator_kind="known_identity")
            graph._suspend_persistence = True
            try:
                for node_id, name, owners in (
                    ("ownsubject", "ownsubject", ["gateway:alpha"]),
                    ("owntarget", "owntarget", ["gateway:alpha"]),
                    ("commonsubject", "commonsubject", ["all"]),
                    ("commontarget", "commontarget", ["all"]),
                    ("hiddensubject", "hiddensubject", ["gateway:beta"]),
                    ("unclasssubject", "unclasssubject", ["~unclassified"]),
                ):
                    if graph.get_node(node_id) is None:
                        graph.add_node(node_id, "entity", name, {"owners": owners})
                if graph.get_node("missingowner") is None:
                    graph.add_node("missingowner", "entity", "missingowner")
                edges = (
                    ("ownsubject", "owntarget", "supports", {"owners": ["gateway:alpha"]}),
                    ("commonsubject", "commontarget", "supports", {"owners": ["all"]}),
                    ("ownsubject", "hiddensubject", "supports", {"owners": ["gateway:alpha"]}),
                    ("hiddensubject", "missingowner", "supports", {"owners": ["gateway:beta"]}),
                    ("commonsubject", "missingowner", "supports", {"owners": ["all"]}),
                    ("ownsubject", "commonsubject", "supports", {}),
                )
                for source, target, rel, attrs in edges:
                    if graph.get_edge(source, target, relation=rel) is None:
                        graph.add_edge(source, target, rel, attrs)
            finally:
                graph._suspend_persistence = False
            # Update fact subjects/objects to match graph node names for witnesses.
            async with scope.application.read_resources().session_factory() as session, session.begin():
                await session.execute(
                    text("UPDATE facts SET subject='ownsubject', object='owntarget', dedup_key=:id WHERE id=:id"),
                    {"id": own},
                )
                await session.execute(
                    text("UPDATE facts SET subject='commonsubject', object='commontarget', dedup_key=:id WHERE id=:id"),
                    {"id": common},
                )

        status, body = await graph_get(port, auth, f"graph/neighborhood?memory_id={own}&depth=2")
        assert status == 200, body
        assert body["graph_consistency"]["projection"] == "unknown"
        text_body = json.dumps(body)
        assert hidden not in text_body and unclass not in text_body and missing not in text_body
        assert "hiddensubject" not in text_body and "unclasssubject" not in text_body
        assert "missingowner" not in text_body
        assert {node["id"] for node in body["nodes"]} >= {own}
        status, entity = await graph_get(port, auth, "graph/entity/" + ent_id(own, "subject"))
        assert status == 200, entity
        assert "hiddensubject" not in json.dumps(entity) and "missingowner" not in json.dumps(entity)
        status, path = await http_request(
            port,
            "POST",
            "/api/v1/profiles/alpha/graph/path",
            body=json.dumps({"source_id": ent_id(own, "subject"), "target_id": ent_id(own, "object")}).encode(),
            headers={**auth, "Content-Type": "application/json"},
        )
        assert status == 200, path
        assert path["paths"] and hidden not in json.dumps(path)
        for root_memory in (hidden, unclass, missing):
            status, error = await graph_get(port, auth, f"graph/neighborhood?memory_id={root_memory}")
            assert (status, error["error"]["code"]) == (404, "E_NOT_FOUND")
            status, error = await graph_get(port, auth, "graph/entity/" + ent_id(root_memory, "subject"))
            assert (status, error["error"]["code"]) == (404, "E_NOT_FOUND")

        calls = []

        def rejecting(*args, **kwargs):
            calls.append(kwargs)
            raise TypeError("owner kw rejected")

        original = graph.read_window
        graph.read_window = rejecting
        try:
            status, error = await graph_get(port, auth, f"graph/neighborhood?memory_id={own}")
            assert (status, error["error"]["code"]) == (503, "E_PROJECTION_UNAVAILABLE")
            assert len(calls) == 1 and "owner_scope" in calls[0]
        finally:
            graph.read_window = original

    direct = SimpleGraph()
    direct.add_node("visible", "entity", "visible", {"owners": ["gateway:alpha"]})
    direct.add_node("common", "entity", "common", {"owners": ["all"]})
    direct.add_node("other", "entity", "other", {"owners": ["gateway:beta"]})
    direct.add_node("missing", "entity", "missing")
    direct.add_edge("visible", "common", "supports", {"owners": ["gateway:alpha"]})
    direct.add_edge("visible", "other", "supports", {"owners": ["gateway:alpha"]})
    direct.add_edge("visible", "missing", "supports", {"owners": ["gateway:alpha"]})
    direct.add_edge("common", "visible", "supports", {})
    now = __import__("time").monotonic()
    window = direct.read_window(
        ("visible",), depth=2, direction="out", soft_deadline=now + 10, hard_deadline=now + 10,
        owner_scope="gateway:alpha",
    )
    assert {node.id for node in window.nodes} == {"visible", "common"}
    assert {(edge.source_id, edge.target_id) for edge in window.edges} == {("visible", "common")}
    unscoped = direct.read_window(
        ("visible",), depth=2, direction="out", soft_deadline=now + 10, hard_deadline=now + 10,
    )
    assert {"visible", "common", "other", "missing"} <= {node.id for node in unscoped.nodes}
    assert ("visible", "missing") in {(edge.source_id, edge.target_id) for edge in unscoped.edges}
    for bad in ("", 1):
        with pytest.raises(ValueError):
            direct.read_window(
                ("visible",), depth=1, direction="out", soft_deadline=now + 10, hard_deadline=now + 10,
                owner_scope=bad,
            )


async def test_s17_preview_scope_and_admission_unchanged(inspection_http):
    from memory_server.application.graph_read_service import relation_id

    state = inspection_http
    await preview_seed(state)
    own_root = "00000000-0000-4000-8000-0000000000f1"
    common_root = "00000000-0000-4000-8000-0000000000f2"
    other_root = "00000000-0000-4000-8000-0000000000f3"
    unclass_root = "00000000-0000-4000-8000-0000000000f4"
    skill_root = "00000000-0000-4000-8000-0000000000f5"
    async with state.deps.leases.acquire(admission_context(state)) as scope:
        provider = scope.application.read_resources().provider
    await _seed_memory(provider, "fact", own_root, owner="gateway:alpha", creator_kind="known_identity")
    await _seed_memory(provider, "fact", common_root, owner=None, creator_kind="legacy_label")
    await _seed_memory(provider, "fact", other_root, owner="gateway:beta", creator_kind="known_identity")
    await _seed_memory(provider, "fact", unclass_root, owner=None, creator_kind="unclassified")
    await _seed_memory(provider, "skill", skill_root)

    admission_before = await admission_post(state, {"text": "S17 admission preview"})
    assert admission_before.status == 200, admission_before.body
    assert set(admission_before.json) == set(d.AdmissionResult.model_fields)
    seeded_root = "00000000-0000-4000-8000-000000000001"
    for ident in (seeded_root, own_root, common_root):
        response = await preview_request(state, ident=ident)
        assert response.status == 200, (ident, response.body)
        assert set(response.json) == set(d.PreviewResult.model_fields)
    for ident in (other_root, unclass_root, skill_root):
        response = await preview_request(state, ident=ident)
        assert response.status == 404 and response.json["error"]["code"] == "E_NOT_FOUND"
    handle = relation_id(own_root, other_root, "supports")
    relation_delete = await preview_request(
        state,
        body=preview_payload("relation_delete", memory_type="fact", relation_id=handle),
        ident=own_root,
    )
    assert relation_delete.status == 404 and relation_delete.json["error"]["code"] == "E_NOT_FOUND"

    own_child = "00000000-0000-4000-8000-000000000101"
    common_child = "00000000-0000-4000-8000-000000000102"
    other_child = "00000000-0000-4000-8000-000000000103"
    unclass_child = "00000000-0000-4000-8000-000000000104"
    root = "00000000-0000-4000-8000-000000000111"
    await _seed_memory(provider, "fact", root, owner="gateway:alpha", creator_kind="known_identity", version="7")
    await _seed_memory(provider, "belief", own_child, owner="gateway:alpha", creator_kind="known_identity", version=2)
    await _seed_memory(provider, "belief", common_child, owner=None, creator_kind="legacy_label", version=3)
    await _seed_memory(provider, "belief", other_child, owner="gateway:beta", creator_kind="known_identity", version=4)
    await _seed_memory(provider, "belief", unclass_child, owner=None, creator_kind="unclassified", version=5)
    await preview_change(state, "DELETE FROM claim_relations")
    async with state.deps.leases.acquire(admission_context(state)) as scope:
        async with scope.application.read_resources().session_factory() as session, session.begin():
            for child in (own_child, common_child, other_child, unclass_child):
                session.add(ClaimRelationORM(source_id=child, target_id=root, relation_type="derived_from"))
    response = await preview_request(state, body=preview_payload("invalidate", memory_type="fact"), ident=root)
    assert response.status == 200, response.body
    assert set(response.json) == set(d.PreviewResult.model_fields)
    assert set(response.json["affected_ids"]) == {root, own_child, common_child}
    assert set(response.json["observed_versions"]) == {root, own_child, common_child}
    assert other_child not in json.dumps(response.json) and unclass_child not in json.dumps(response.json)
    admission_after = await admission_post(state, {"text": "S17 admission preview"})
    assert admission_after.status == 200, admission_after.body
    assert admission_after.json == admission_before.json


async def test_s11_trace_contributions_filtered(tmp_path):
    from memory_server.control.traces import TracesStore  # noqa: F401 - schema reference

    async with live_server(tmp_path) as (holder, port, auth):
        async with await read_scope(holder, auth) as scope:
            provider = scope.application.read_resources().provider
            ids = {name: str(uuid4()) for name in ("own", "common", "other", "unclass", "skill")}
            await _seed_memory(provider, "fact", ids["own"], owner="gateway:alpha", creator_kind="known_identity")
            await _seed_memory(provider, "fact", ids["common"], owner=None, creator_kind="legacy_label")
            await _seed_memory(provider, "fact", ids["other"], owner="gateway:beta", creator_kind="known_identity")
            await _seed_memory(provider, "fact", ids["unclass"], owner=None, creator_kind="unclassified")
            await _seed_memory(provider, "skill", ids["skill"])
        service = holder.app.dependencies.ports["traces.get"]
        holder.app.dependencies.ports["lookup"].traces = service
        store = service._store
        created = datetime.now(UTC)
        expires = created + timedelta(hours=1)
        trace_id = "trace-v4c-filter"
        all_ids = [ids["own"], ids["common"], ids["other"], ids["unclass"], ids["skill"], None]

        def contribution(ident, index):
            return {
                "memory_id": ident,
                "source": ("fts", "semantic", "graph")[index % 3],
                "raw_score": 0.5,
                "normalized_score": 0.4,
                "rank_before_merge": index + 1,
                "rank_after_merge": index + 1,
                "matched_terms": [],
                "relation_path": [],
                "dedup_winner_id": None,
            }

        def seq():
            return [contribution(ident, index) for index, ident in enumerate(all_ids)]

        trace = {
            "id": trace_id,
            "request_id": "req-v4c",
            "profile_id": "alpha",
            "operation": "search",
            "query": None,
            "stages": {stage: seq() for stage in ("fts", "semantic", "graph", "context")},
            "stage_status": {"fts": "ran", "semantic": "ran", "graph": "ran", "context": "ran"},
            "merge": seq(),
            "deduplicated": seq(),
            "final": seq(),
            "created_at": created.isoformat(),
            "expires_at": expires.isoformat(),
            "settings_digest": "a" * 64,
            "code_revision": "b" * 40,
        }
        store.insert(trace, now=created)
        db_path = next(tmp_path.rglob("traces.sqlite3"))
        with sqlite3.connect(db_path) as db:
            stored_before = db.execute("SELECT body_json FROM traces WHERE id=?", (trace_id,)).fetchone()[0]
        status, body = await http_request(
            port, "GET", f"/api/v1/profiles/alpha/retrieval/trace/{trace_id}", headers=auth
        )
        assert status == 200, body
        allowed = {ids["own"], ids["common"], None}
        assert body["id"] == trace_id and body["request_id"] == "req-v4c"
        assert set(body["stages"]) == {"fts", "semantic", "graph", "context"}
        assert body["stage_status"] == trace["stage_status"]
        assert body["settings_digest"] == "a" * 64 and body["code_revision"] == "b" * 40
        for stage, items in body["stages"].items():
            assert [item["memory_id"] for item in items] == [ids["own"], ids["common"], None], stage
        for field in ("merge", "deduplicated", "final"):
            assert [item["memory_id"] for item in body[field]] == [ids["own"], ids["common"], None], field
            assert all(item["memory_id"] in allowed for item in body[field])
        assert ids["other"] not in json.dumps(body)
        assert ids["unclass"] not in json.dumps(body)
        assert ids["skill"] not in json.dumps(body)
        with sqlite3.connect(db_path) as db:
            stored_after = db.execute("SELECT body_json FROM traces WHERE id=?", (trace_id,)).fetchone()[0]
        assert stored_after == stored_before
        status, foreign = await http_request(
            port, "GET", f"/api/v1/profiles/beta/retrieval/trace/{trace_id}", headers=auth
        )
        assert status == 404 and foreign["error"]["code"] == "E_NOT_FOUND"
        status, page = await http_request(port, "GET", "/api/v1/profiles/alpha/retrieval/traces?limit=10", headers=auth)
        assert status == 200, page
        summaries = [item for item in page["items"] if item["id"] == trace_id]
        assert len(summaries) == 1 and set(summaries[0]) == set(d.TraceSummary.model_fields)
        status, lookup = await http_request(
            port, "GET", f"/api/v1/profiles/alpha/lookup?kind=trace&id={trace_id}", headers=auth
        )
        assert status == 200, lookup
        assert lookup["target"] == body


async def test_s10_diagnostics_refused_after_auth_and_validation(diagnostic_http, monkeypatch):
    from tests.gateway.test_http_shell import code as error_code

    shell = diagnostic_http
    scope = await _seed_diag(shell)
    provider = scope.runtime.dependencies.sqlite
    graph_before = scope.runtime.dependencies.graph.to_dict()

    async def snapshot():
        async with provider._session_factory() as session:
            names = (
                await session.execute(text("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"))
            ).scalars()
            return {name: (await session.execute(text(f'SELECT * FROM "{name}"'))).all() for name in names}

    before = await snapshot()
    sql = []
    def listener(c, u, statement, p, x, m):
        sql.append(statement)

    event.listen(provider.engine.sync_engine, "before_cursor_execute", listener)
    sql.clear()
    rows_before = rows(shell)

    for op, suffix in S10:
        permission = "profile.read" if op in {"indexes.status", "overview"} else "audit.read"
        bearer, _ = shell.mint(permissions=(permission,))
        method = "POST" if suffix == "reflect" else "GET"
        body = REFLECT if suffix == "reflect" else b""
        _reset_rate(shell.app)
        missing = await request(shell.app, f"/api/v1/profiles/alpha/{suffix}", method=method, body=body)
        error_code(missing, "E_AUTH_REQUIRED", 401)
        _reset_rate(shell.app)
        invalid = await request(
            shell.app, f"/api/v1/profiles/alpha/{suffix}", method=method, body=body, bearer="invalid-token"
        )
        error_code(invalid, "E_AUTH_REQUIRED", 401)
        wrong, _ = shell.mint(permissions=("audit.read" if permission == "profile.read" else "profile.read",))
        _reset_rate(shell.app)
        error_code(await diagnostic_http_call(shell, suffix, bearer=wrong), "E_PERMISSION_DENIED", 403)
        if suffix == "audit":
            _reset_rate(shell.app)
            error_code(
                await diagnostic_http_call(shell, suffix, bearer=bearer, query=b"cursor=x"), "E_CURSOR_INVALID", 400
            )
        if suffix == "outbox":
            _reset_rate(shell.app)
            error_code(
                await diagnostic_http_call(shell, suffix, bearer=bearer, query=b"cursor=x"), "E_CURSOR_INVALID", 400
            )
        if suffix in ("audit", "outbox", "indexes/status", "overview"):
            _reset_rate(shell.app)
            error_code(
                await diagnostic_http_call(shell, suffix, bearer=bearer, query=b"unknown=1"), "E_VALIDATION", 422
            )
            _reset_rate(shell.app)
            error_code(
                await diagnostic_http_call(shell, suffix, bearer=bearer, body=b"{}"), "E_VALIDATION", 422
            )
        if suffix == "reflect":
            _reset_rate(shell.app)
            media = await request(
                shell.app,
                "/api/v1/profiles/alpha/reflect",
                method="POST",
                bearer=bearer,
                body=b"{}",
                headers=(("Content-Type", "text/plain"),),
            )
            error_code(media, "E_UNSUPPORTED_MEDIA_TYPE", 415)
            _reset_rate(shell.app)
            malformed = await request(
                shell.app,
                "/api/v1/profiles/alpha/reflect",
                method="POST",
                bearer=bearer,
                body=b"{",
                headers=(("Content-Type", "application/json"),),
            )
            error_code(malformed, "E_VALIDATION", 422)
            chunks = iter([b"x" * (shell.config.max_body_bytes // 2)] * 3)

            async def streamed():
                return {"type": "http.request", "body": next(chunks), "more_body": True}

            _reset_rate(shell.app)
            error_code(
                await diagnostic_http_call(shell, suffix, bearer=bearer, receive=streamed),
                "E_REQUEST_TOO_LARGE",
                413,
            )
        _reset_rate(shell.app)
        response = await diagnostic_http_call(
            shell, suffix, bearer=bearer, query=b"limit=1" if op == "outbox.list" else b""
        )
        error_code(response, "E_CAPABILITY_UNAVAILABLE", 503)
        assert set(response.json) == {"error"}

    assert sql == []
    assert rows(shell) == rows_before
    assert await snapshot() == before
    assert scope.runtime.dependencies.graph.to_dict() == graph_before
    assert shell.leases.snapshot()["alpha"].admissions == 0


def test_head_pins_and_no_migration():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from memory_server import profile_migration
    from memory_server.gateway_contracts.catalog import ERROR_HTTP_STATUS
    from memory_server.native import schema_v1

    root = Path(__file__).resolve().parents[1]
    assert profile_migration.ACCEPTED_SQLITE_SCHEMA_REVISIONS == frozenset({"0013"})
    assert ScriptDirectory.from_config(Config(str(root / "alembic.ini"))).get_heads() == ["0013"]
    assert not any((root / "alembic/versions").glob("0014*.py"))
    assert not any((root / "migrations/versions").glob("0014*.py"))
    assert schema_v1.schema_hash() == "566f54db869829a6438f11d5d3ed24b20ace69062c8dea096f9220958da813b8"
    for relative, expected in (
        ("src/memory_server/native/schema_v1.py", "aa8036b4fa3efcff5b55a80ce5115d3fd2b2159f5f3080d8084f4aaf49d9428a"),
        (
            "plugin-dist/memory_server_proxy/schema_v1.json",
            "dec4ba7ccd38063a056c00aa2e1238a7ac14af7e9b8e74a3328c0dcc7354907d",
        ),
        (
            "plugin-dist/memory_server_proxy/system_prompt.txt",
            "af226df26021d99bb98372ef581ad667eb7e4ea66075d20f6da914c721fc4539",
        ),
        ("contracts/common.schema.json", "315b73279e2f485ee65e7000628e2e6a76005864905c9c3f5e818cbf8fcdd535"),
        ("tests/fixtures/runtime_contracts.json", "2ef6273139a33ac232c408a64ed3ee6ce34f07db994a654f9cf8d648da7dd00b"),
    ):
        assert hashlib.sha256((root / relative).read_bytes()).hexdigest() == expected, relative
    assert ERROR_HTTP_STATUS["E_CAPABILITY_UNAVAILABLE"] == 503
    paths = [
        *sorted((root / "src/memory_server/application").glob("gateway_*.py")),
        *sorted((root / "src/memory_server/application").glob("remote_*.py")),
        *sorted((root / "src/memory_server/gateway_contracts").glob("*.py")),
        *sorted((root / "src/memory_server/native").glob("*.py")),
        *sorted((root / "src/memory_server/plugins").rglob("*.py")),
    ]
    digest = hashlib.sha256()
    for path in paths:
        relative = path.relative_to(root)
        digest.update(str(relative).encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    pinned = re.search(
        r'gateway_paths\s*\n\s*\)\s*==\s*"([0-9a-f]{64})"',
        (root / "tests/test_v4b2_graph_ownership.py").read_text(),
    )
    assert pinned is not None
    assert digest.hexdigest() == pinned.group(1)


def test_owner_helper_not_edited_and_direct_namespace_unchanged():
    from memory_server.application.owner_identity import gateway_owner

    root = Path(__file__).resolve().parents[1]
    assert (
        hashlib.sha256((root / "src/memory_server/application/owner_identity.py").read_bytes()).hexdigest()
        == "405ae62f5b265b4fdf2093f4d63428b076c87e68b7dda1e501dde8ba728c5bc9"
    )
    assert gateway_owner("alpha") == "gateway:alpha"
    with pytest.raises(ValueError):
        gateway_owner("gateway:alpha")
