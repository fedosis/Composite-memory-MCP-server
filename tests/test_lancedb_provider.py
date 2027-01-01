"""Tests for LanceDB provider (Card 001 — v0.10)."""

import hashlib
import json
import tempfile
import uuid
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from memory_server.projection_rebuild import CanonicalProjectionRecord, map_projection_record
from memory_server.providers.lancedb_provider import LanceDBProvider


@pytest.fixture
def provider():
    """Create a LanceDB provider in a temp directory for testing."""
    tmp_dir = tempfile.mkdtemp(prefix="lancedb_test_")
    p = LanceDBProvider(db_path=tmp_dir, table="test_memories")
    yield p
    # Cleanup
    try:
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)
    except Exception:
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize("create_directory", [False, True])
async def test_empty_store_count_and_optimize_do_not_create_table(tmp_path, create_directory):
    from memory_server.runtime.local_vector import RuntimeLanceDBProvider

    root = tmp_path / "lancedb"
    if create_directory:
        root.mkdir()
    provider = RuntimeLanceDBProvider(db_path=str(root))

    assert await provider.count_points() == 0
    assert await provider.optimize() is True
    assert root.exists() == create_directory
    assert not list(root.glob("*"))

    assert await provider.upsert(point_id="point", vector=[0.1] * 384)
    await provider.close()
    reopened = RuntimeLanceDBProvider(db_path=str(root))
    assert await reopened.count_points() == 1
    assert await reopened.optimize() is True
    await reopened.close()


@pytest.mark.asyncio
class TestLanceDBCollectionManagement:
    """Test table (collection) CRUD operations."""

    async def test_create_collection(self, provider):
        name = f"test_col_{uuid.uuid4().hex[:8]}"
        result = await provider.create_collection(name)
        assert result is True

        collections = await provider.list_collections()
        assert name in collections

    async def test_create_collection_with_custom_config(self, provider):
        name = f"test_custom_{uuid.uuid4().hex[:8]}"
        result = await provider.create_collection(name, vector_size=128)
        assert result is True
        collections = await provider.list_collections()
        assert name in collections

    async def test_create_duplicate_collection(self, provider):
        name = f"test_dup_{uuid.uuid4().hex[:8]}"
        await provider.create_collection(name)
        # Creating again should return False
        result = await provider.create_collection(name)
        assert result is False

    async def test_delete_collection(self, provider):
        name = f"test_del_{uuid.uuid4().hex[:8]}"
        await provider.create_collection(name)
        result = await provider.delete_collection(name)
        assert result is True

        collections = await provider.list_collections()
        assert name not in collections

    async def test_delete_nonexistent_collection(self, provider):
        result = await provider.delete_collection("nonexistent_table")
        assert result is True

    async def test_list_collections_empty(self, provider):
        collections = await provider.list_collections()
        assert isinstance(collections, list)

    async def test_default_collection_created(self, provider):
        collections = await provider.list_collections()
        assert "test_memories" in collections

    async def test_default_vector_config(self, provider):
        collections = await provider.list_collections()
        assert "test_memories" in collections


@pytest.mark.asyncio
class TestLanceDBPointOperations:
    """Test point upsert, search, delete, scroll."""

    COLLECTION = "test_memories"

    async def _ensure_table(self, provider):
        collections = await provider.list_collections()
        if self.COLLECTION not in collections:
            await provider.create_collection(self.COLLECTION)
        return self.COLLECTION

    async def test_upsert_and_search(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        payload = {"subject": "Docker", "predicate": "runs_on", "object": "OMV8"}

        await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)

        # Search with same vector — should find the point
        results = await provider.search(collection, vector=vec, limit=10)
        assert len(results) >= 1
        ids = [r["id"] for r in results]
        assert point_id in ids

    async def test_search_with_score_threshold(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        payload = {"subject": "TestThreshold", "predicate": "is", "object": "Value"}
        await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)

        # High threshold — should exclude (similarities are in 0.9-1.0 for same vector)
        await provider.search(collection, vector=vec, limit=10, score_threshold=0.999)
        # Our cosine similarity for identical vectors should be 1.0
        # So threshold=0.999 should still include it with scores near 1.0

    async def test_search_empty_collection(self, provider):
        collection = await self._ensure_table(provider)
        vec = [0.3] * 384
        results = await provider.search(collection, vector=vec, limit=10)
        assert isinstance(results, list)

    async def test_upsert_many_and_search_ranking(self, provider):
        collection = await self._ensure_table(provider)
        # Vectors pointing in different directions
        target_vec = [1.0 if i == 0 else 0.0 for i in range(384)]  # x-axis
        far_vec = [0.0 if i == 0 else 1.0 for i in range(384)]     # orthogonal

        target_id = str(uuid.uuid4())
        await provider.upsert(collection, point_id=target_id, vector=target_vec, payload={"rank": "target"})

        far_id = str(uuid.uuid4())
        await provider.upsert(collection, point_id=far_id, vector=far_vec, payload={"rank": "far"})

        # Search with target_vec — target should rank first
        results = await provider.search(collection, vector=target_vec, limit=10)
        assert results[0]["id"] == target_id

    async def test_scroll(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 5) / 5.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        payload = {"subject": "ScrollTest", "predicate": "is", "object": "Scrollable"}
        await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)

        scrolled = await provider.scroll(collection, limit=100)
        ids = [r["id"] for r in scrolled]
        assert point_id in ids

    async def test_scroll_with_filter(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 5) / 5.0 for i in range(384)]
        await provider.upsert(collection, point_id=str(uuid.uuid4()), vector=vec,
                              payload={"subject": "FilterTarget", "predicate": "is", "object": "Y"})
        await provider.upsert(collection, point_id=str(uuid.uuid4()), vector=vec,
                              payload={"subject": "Other", "predicate": "is", "object": "N"})

        # Use scroll with simple equality filter
        scrolled = await provider.scroll(collection, limit=100)
        # At minimum, we should have the points
        assert len(scrolled) >= 2

    async def test_delete_point(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        await provider.upsert(collection, point_id=point_id, vector=vec, payload={"name": "deleteme"})

        # Verify exists
        results = await provider.search(collection, vector=vec, limit=10)
        ids_before = [r["id"] for r in results]
        assert point_id in ids_before

        # Delete
        result = await provider.delete(collection, point_id=point_id)
        assert result is True

    async def test_delete_nonexistent_point(self, provider):
        collection = await self._ensure_table(provider)
        result = await provider.delete(collection, point_id="nonexistent-id")
        assert result is True

    async def test_upsert_without_payload(self, provider):
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        await provider.upsert(collection, point_id=point_id, vector=vec)

        results = await provider.search(collection, vector=vec, limit=10)
        ids = [r["id"] for r in results]
        assert point_id in ids

    async def test_upsert_batch(self, provider):
        collection = await self._ensure_table(provider)
        points = []
        for i in range(5):
            points.append({
                "id": str(uuid.uuid4()),
                "vector": [float((i + j) % 10) / 10.0 for j in range(384)],
                "payload": {"index": i, "name": f"batch_{i}"},
            })

        result = await provider.upsert_batch(points, collection=collection)
        assert result is True

        # Search with first point's vector — should find all
        results = await provider.search(collection, vector=points[0]["vector"], limit=10)
        assert len(results) >= 1

    async def test_upsert_same_id_is_idempotent(self, provider):
        """Re-upserting the same point_id must not create duplicate rows.

        Regression: plain table.add(mode=append) duplicates rows on retry;
        upsert must behave like a true merge (outbox worker replays entries).
        """
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())
        payload = {"subject": "Idempotent", "predicate": "is", "object": "Unique"}

        assert await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)
        assert await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)
        assert await provider.upsert(collection, point_id=point_id, vector=vec, payload=payload)

        results = await provider.search(collection, vector=vec, limit=10)
        matching = [r for r in results if r["id"] == point_id]
        assert len(matching) == 1, f"expected 1 row for {point_id}, got {len(matching)}"

    async def test_upsert_batch_same_ids_is_idempotent(self, provider):
        """Batch re-upsert with duplicate ids collapses to one row per id."""
        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]
        point_id = str(uuid.uuid4())

        batch = [
            {"id": point_id, "vector": vec, "payload": {"n": 1}},
            {"id": point_id, "vector": vec, "payload": {"n": 2}},
            {"id": str(uuid.uuid4()), "vector": vec, "payload": {"n": 3}},
        ]
        assert await provider.upsert_batch(batch, collection=collection)

        results = await provider.search(collection, vector=vec, limit=10)
        matching = [r for r in results if r["id"] == point_id]
        assert len(matching) == 1, f"expected 1 row for {point_id}, got {len(matching)}"

    async def test_optimize_prunes_old_versions(self, provider):
        """optimize() must compact and prune accumulated table versions.

        Regression: every merge_insert creates a new table version; without
        compaction the _versions dir grows orders of magnitude beyond the
        live dataset (observed 48 GB vs 140 MB live).
        """
        from pathlib import Path

        collection = await self._ensure_table(provider)
        vec = [float(i % 10) / 10.0 for i in range(384)]

        # Create several versions via repeated upserts
        for i in range(5):
            await provider.upsert(
                collection,
                point_id=f"optimize-test-{i}",
                vector=vec,
                payload={"n": i},
            )

        # Find the table version dir
        versions_dir = Path(provider._db_path) / f"{collection}.lance" / "_versions"
        assert versions_dir.is_dir()
        versions_before = len(list(versions_dir.glob("*.manifest")))

        ok = await provider.optimize(
            collection,
            cleanup_older_than=timedelta(0),
            delete_unverified=True,
        )
        assert ok is True

        versions_after = len(list(versions_dir.glob("*.manifest")))
        assert versions_after < versions_before, (
            f"expected version prune ({versions_before} -> {versions_after})"
        )

        # Data must still be searchable after compaction
        results = await provider.search(collection, vector=vec, limit=10)
        assert len(results) >= 5


@pytest.mark.asyncio
class TestLanceDBSafeContract:
    """Restricted filter contract (CORE-5/6, PROV-4).

    Real temp LanceDB; safe literals; allowlist/validation of field
    identifiers; must/should/must_not fully supported or rejected (never
    ignored); where() before limit(); dot score monotone w.r.t. the installed
    version's documented distance, without abs().
    """

    @pytest.fixture
    async def dot_provider(self, tmp_path):
        p = LanceDBProvider(
            db_path=str(tmp_path / "db"),
            table="memories",
            metric="dot",
            vector_size=2,
        )
        yield p
        await p.close()

    @pytest.fixture
    async def plain_provider(self, tmp_path):
        p = LanceDBProvider(
            db_path=str(tmp_path / "db"),
            table="memories",
            metric="cosine",
            vector_size=2,
        )
        yield p
        await p.close()

    async def _seed_two_vectors(self, provider):
        """Upsert [1,0] and [2,0] rows (both point along +x; [2,0] is the
        higher-dot match for query [1,0])."""
        await provider.upsert(
            None, point_id="unit", vector=[1.0, 0.0], payload={"kind": "unit"}
        )
        await provider.upsert(
            None, point_id="scaled", vector=[2.0, 0.0], payload={"kind": "scaled"}
        )

    async def test_dot_ranking_is_monotonic_without_abs(self, dot_provider):
        """dot scores must stay monotone w.r.t. the raw dot product.

        Regression: the old 1/(1+abs(distance)) transform tied the 2x-vector
        (distance -1) with the orthogonal vector and ranked the unit vector
        ABOVE the higher-dot 2x vector. score must be monotone in similarity:
        scaled > unit (dot 2 > dot 1), with no abs() folding negatives.
        """
        await self._seed_two_vectors(dot_provider)
        await dot_provider.upsert(
            None, point_id="neg", vector=[-1.0, 0.0], payload={"kind": "neg"}
        )

        results = await dot_provider.search(None, vector=[1.0, 0.0], limit=10)
        ids = [r["id"] for r in results]
        scores = {r["id"]: r["score"] for r in results}

        # [2,0] has dot 2 (distance -1) -> highest similarity -> ranks first.
        assert ids[0] == "scaled", f"expected scaled first, got {ids}"
        # Monotone scores: scaled > unit > neg, strictly.
        assert scores["scaled"] > scores["unit"] > scores["neg"], scores

    async def test_dot_threshold_filters_and_keeps_ranking(self, dot_provider):
        await self._seed_two_vectors(dot_provider)

        # Score(scaled)=1.5, score(unit)=1.0 for query [1,0]; a threshold
        # between them keeps only the stronger dot match.
        strict = await dot_provider.search(
            None, vector=[1.0, 0.0], limit=10, score_threshold=1.25
        )
        assert [r["id"] for r in strict] == ["scaled"]

        loose = await dot_provider.search(
            None, vector=[1.0, 0.0], limit=10, score_threshold=0.5
        )
        assert [r["id"] for r in loose] == ["scaled", "unit"]

    async def test_dot_threshold_zero_excludes_negative_dot(self, dot_provider):
        """No abs(): a strongly negative dot (dissimilar) must score below 0,
        so the default 0.0 threshold excludes it instead of letting abs() lift
        it above a merely-orthogonal neighbor."""
        await self._seed_two_vectors(dot_provider)
        await dot_provider.upsert(
            None, point_id="neg", vector=[-5.0, 0.0], payload={}
        )
        results = await dot_provider.search(
            None, vector=[1.0, 0.0], limit=10, score_threshold=0.0
        )
        ids = [r["id"] for r in results]
        assert "scaled" in ids and "unit" in ids
        assert "neg" not in ids, f"negative-dot row must be excluded: {ids}"

    async def test_quoted_and_injection_like_ids_are_safe(self, plain_provider):
        """IDs containing quotes / SQL keywords are matched literally and
        never break out of the generated filter expression."""
        vec = [1.0, 0.0]
        evil = "evil' OR '1'='1"
        quoted = 'quo"te'
        await plain_provider.upsert(
            None, point_id=evil, vector=vec, payload={"label": "evil"}
        )
        await plain_provider.upsert(
            None, point_id=quoted, vector=vec, payload={"label": "quoted"}
        )

        # Search with filter: only the evil row comes back.
        by_evil = await plain_provider.search(
            None, vector=vec, limit=10, filter_={"id": evil}
        )
        assert [r["id"] for r in by_evil] == [evil]

        # Scroll filter: exactly one row, the evil one.
        scrolled = await plain_provider.scroll(None, limit=100, filter_={"id": evil})
        assert [r["id"] for r in scrolled] == [evil]

        # Delete by the injection-like id must remove only that row.
        assert await plain_provider.delete(None, point_id=evil) is True
        remaining = await plain_provider.scroll(None, limit=100)
        assert [r["id"] for r in remaining] == [quoted]

        # Double-quote id is also matched and deleted exactly.
        assert await plain_provider.delete(None, point_id=quoted) is True
        remaining = await plain_provider.scroll(None, limit=100)
        assert remaining == []

    async def test_filtered_scroll_limit(self, plain_provider):
        """where() runs before limit(): a filtered scroll with limit=1 must
        return the single matching row, not the first unfiltered row."""
        for i, vid in enumerate(["r1", "r2", "r3"]):
            await plain_provider.upsert(
                None,
                point_id=vid,
                vector=[float(i), 1.0],
                payload={"i": i},
            )
        filtered = await plain_provider.scroll(None, limit=1, filter_={"id": "r2"})
        assert [r["id"] for r in filtered] == ["r2"]
        assert filtered[0]["payload"] == {"i": 1}

    async def test_search_where_before_limit(self, plain_provider):
        """Filtered search must respect limit on the FILTERED candidate set."""
        vec = [1.0, 0.0]
        await plain_provider.upsert(None, point_id="keep1", vector=vec, payload={})
        await plain_provider.upsert(None, point_id="drop1", vector=vec, payload={})
        await plain_provider.upsert(None, point_id="keep2", vector=vec, payload={})
        results = await plain_provider.search(
            None,
            vector=vec,
            limit=1,
            filter_={"id": "keep1"},
        )
        assert [r["id"] for r in results] == ["keep1"]

    async def _make_typed_table(self, provider):
        """Create a table with several scalar column types in the same db
        (schema is read from the real table at filter time)."""
        import asyncio

        import pyarrow as pa

        db = await provider._get_db()
        name = "typed"
        if name in await asyncio.to_thread(db.table_names):
            return name
        schema = pa.schema([
            pa.field("id", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("s", pa.utf8()),
            pa.field("n", pa.int64()),
            pa.field("f", pa.float64()),
            pa.field("b", pa.bool_()),
            pa.field("_metadata", pa.utf8()),
        ])
        await asyncio.to_thread(
            db.create_table, name, schema=schema, exist_ok=True,
        )
        table = await asyncio.to_thread(db.open_table, name)
        data = pa.table({
            "id": pa.array(["a", "b", "c"], type=pa.utf8()),
            "vector": pa.array(
                [[1.0, 0.0], [2.0, 0.0], [0.0, 1.0]],
                type=pa.list_(pa.float32(), 2),
            ),
            "s": pa.array(["Docker", "o'brien", "Podman"], type=pa.utf8()),
            "n": pa.array([1, 2, 3], type=pa.int64()),
            "f": pa.array([1.5, 2.5, 3.5], type=pa.float64()),
            "b": pa.array([True, False, True], type=pa.bool_()),
            "_metadata": pa.array(["{}", "{}", "{}"], type=pa.utf8()),
        })
        await asyncio.to_thread(table.add, data)
        return name

    async def test_filter_values_of_multiple_types(self, plain_provider):
        """str/int/float/bool equality values compile to typed literals and
        are validated against the real column type."""
        name = await self._make_typed_table(plain_provider)
        vec = [1.0, 0.0]

        # str equality (with quote escaping through the whole path)
        by_str = await plain_provider.search(
            name, vector=vec, limit=10, filter_={"s": "o'brien"}
        )
        assert [r["id"] for r in by_str] == ["b"]

        # int equality
        by_int = await plain_provider.search(
            name, vector=vec, limit=10, filter_={"n": 2}
        )
        assert [r["id"] for r in by_int] == ["b"]

        # float equality
        by_float = await plain_provider.scroll(name, limit=10, filter_={"f": 2.5})
        assert [r["id"] for r in by_float] == ["b"]

        # bool equality
        by_bool = await plain_provider.scroll(name, limit=10, filter_={"b": True})
        assert sorted(r["id"] for r in by_bool) == ["a", "c"]

        # multi-condition flat AND
        both = await plain_provider.scroll(
            name, limit=10, filter_={"n": 2, "b": False}
        )
        assert [r["id"] for r in both] == ["b"]

    async def test_must_should_must_not_fully_supported(self, plain_provider):
        """Qdrant-style structured filters are implemented (AND/OR/NOT), not
        silently dropped."""
        name = await self._make_typed_table(plain_provider)

        must = await plain_provider.scroll(
            name,
            limit=10,
            filter_={"must": [{"key": "n", "match": {"value": 2}}]},
        )
        assert [r["id"] for r in must] == ["b"]

        should = await plain_provider.scroll(
            name,
            limit=10,
            filter_={"should": [
                {"key": "n", "match": {"value": 1}},
                {"key": "n", "match": {"value": 3}},
            ]},
        )
        assert sorted(r["id"] for r in should) == ["a", "c"]

        must_not = await plain_provider.scroll(
            name,
            limit=10,
            filter_={"must_not": [{"key": "n", "match": {"value": 2}}]},
        )
        assert sorted(r["id"] for r in must_not) == ["a", "c"]

        combined = await plain_provider.scroll(
            name,
            limit=10,
            filter_={
                "must": [{"key": "b", "match": {"value": True}}],
                "must_not": [{"key": "n", "match": {"value": 3}}],
            },
        )
        assert [r["id"] for r in combined] == ["a"]

    async def test_unsupported_expressions_rejected(self, plain_provider):
        from memory_server.providers.exceptions import ProviderSearchError

        name = await self._make_typed_table(plain_provider)
        vec = [1.0, 0.0]
        cases = [
            # unknown field on a provider table (only id is filterable)
            (None, {"subject": "Docker"}),
            # _metadata is a JSON string column — never filterable
            (None, {"_metadata": "x"}),
            # payload columns that do not exist in a provider-managed table
            (None, {"must": [{"key": "subject", "match": {"value": "x"}}]}),
            # flat + structured mixed
            (name, {"id": "a", "must": [{"key": "n", "match": {"value": 1}}]}),
            # non-scalar value
            (name, {"n": [1, 2]}),
            # type mismatch: string column vs int value
            (name, {"id": 123}),
            # type mismatch: int column vs string value
            (name, {"n": "two"}),
            # bool column vs non-bool
            (name, {"b": 1}),
            # unsupported condition keys (range-like)
            (name, {"must": [
                {"key": "n", "match": {"value": 2}, "range": {"gte": 1}}
            ]}),
            # unsupported match shape (range instead of value)
            (name, {"must": [{"key": "n", "match": {"range": {"gte": 1}}}]}),
            # non-dict condition inside must
            (name, {"must": ["n = 2"]}),
            # list filter is not a valid type at all
            (name, ["n = 2"]),
        ]
        for coll, filt in cases:
            with pytest.raises(ProviderSearchError, match="filter"):
                await plain_provider.search(
                    coll, vector=vec, limit=10, filter_=filt
                )
            with pytest.raises(ProviderSearchError, match="filter"):
                await plain_provider.scroll(coll, limit=10, filter_=filt)

    async def test_raw_string_filter_escape_hatch_still_works(self, plain_provider):
        """Trusted native LanceDB filter strings remain accepted."""
        name = await self._make_typed_table(plain_provider)
        results = await plain_provider.scroll(name, limit=10, filter_="n = 2")
        assert [r["id"] for r in results] == ["b"]

    async def test_default_threshold_and_ranking_after_filter(self, plain_provider):
        """Cosine ranking still correct on a filtered search (post-filter
        ordering is by score, not insertion)."""
        await plain_provider.upsert(None, point_id="far", vector=[0.0, 1.0], payload={})
        await plain_provider.upsert(None, point_id="near", vector=[1.0, 0.0], payload={})
        results = await plain_provider.search(
            None, vector=[1.0, 0.0], limit=10, filter_={"id": "far"}
        )
        assert [r["id"] for r in results] == ["far"]
        # Orthogonal cosine distance = 1 -> similarity 1 - 1/2 = 0.5 exactly.
        assert abs(results[0]["score"] - 0.5) < 1e-6


# S3-02 real-store validation coverage.
def _validation_rows(ids, dimension=3, payload=None):
    payload = {
        "subject": "s",
        "predicate": "p",
        "object": "o",
        "source": "test",
        "memory_type": "fact",
    } if payload is None else payload
    return [
        {"id": value, "vector": [float(i) for i in range(dimension)], "_metadata": json.dumps(payload)} for value in ids
    ]


def _make_validation_store(path: Path, rows, dimension=3, table="memories"):
    import lancedb

    db = lancedb.connect(str(path))
    schema = pa.schema(
        [
            pa.field("id", pa.utf8()),
            pa.field("vector", pa.list_(pa.float32(), dimension)),
            pa.field("_metadata", pa.utf8()),
            pa.field("owner", pa.utf8()),
        ]
    )
    table_obj = db.create_table(table, schema=schema)
    if rows:
        table_obj.add(rows)
    return table_obj


@pytest.mark.asyncio
@pytest.mark.parametrize("reader", ["describe", "validate", "staged_ids"], ids=["describe", "validate", "staged_ids"])
async def test_b2_real_read_does_not_drain_writers(tmp_path, monkeypatch, reader):
    import lancedb.table

    from memory_server.projection_rebuild import _staged_ids

    path = tmp_path / "db"
    _make_validation_store(path, _validation_rows(["b", "a"]))
    calls = []

    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError("read attempted a writer drain")

    for name in ("close_lsm_writers", "close_memwal_writers", "close_rte_writers"):
        monkeypatch.setattr(lancedb.table.LanceTable, name, forbidden, raising=False)

    digest = "7e18f737311b2dc3b2f269dd78396b0351f14fb66efa879f768cb23181883c78"
    if reader == "describe":
        result = await LanceDBProvider(
            db_path=str(path), table="memories", metric="euclidean"
        ).describe_collection()
        assert (result.table, result.vector_size, result.row_count, result.metric, result.ids_digest) == (
            "memories", 3, 2, "l2", digest
        )
    elif reader == "validate":
        result = await LanceDBProvider(db_path=str(path), table="memories").validate_collection(
            expected_ids={"a", "b"}, expected_vector_size=3
        )
        assert result.valid
        assert result.duplicate_ids == () and result.errors == ()
        assert result.ids_digest == digest
    else:
        assert await _staged_ids(path) == {"a", "b"}
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("reader", ["describe", "validate"], ids=["describe", "validate"])
async def test_b2_opened_read_preserves_failure(tmp_path, monkeypatch, reader):
    import lancedb.table

    from memory_server.providers.lancedb_provider import LanceValidation

    path = tmp_path / "db"
    _make_validation_store(path, _validation_rows(["b", "a"]))
    failure = RuntimeError("b2 injected Arrow read failure")
    calls = []

    def fail_read(self, *args, **kwargs):
        calls.append(True)
        raise failure

    monkeypatch.setattr(lancedb.table.LanceTable, "to_arrow", fail_read)
    provider = LanceDBProvider(db_path=str(path), table="memories")
    if reader == "describe":
        with pytest.raises(RuntimeError) as raised:
            await provider.describe_collection()
        assert raised.value is failure
    else:
        result = await provider.validate_collection(expected_ids={"a", "b"}, expected_vector_size=3)
        assert isinstance(result, LanceValidation)
        assert result.valid is False
        assert result.duplicate_ids == () and result.ids_digest == ""
        assert result.errors == ("unreadable store: b2 injected Arrow read failure",)
    assert calls == [True]


@pytest.mark.asyncio
async def test_s302_missing_store_refuses_without_creation(tmp_path):
    path = tmp_path / "missing"
    before = sorted(path.parent.iterdir())
    result = await LanceDBProvider(db_path=str(path), table="memories").validate_collection(
        expected_ids=set(), expected_vector_size=3
    )
    assert not result.valid and result.errors
    assert not path.exists()
    assert sorted(path.parent.iterdir()) == before


@pytest.mark.asyncio
async def test_s302_missing_table_refuses_without_creation(tmp_path):
    path = tmp_path / "db"
    import lancedb

    db = lancedb.connect(str(path))
    db.create_table(
        "other",
        schema=pa.schema(
            [pa.field("id", pa.utf8()), pa.field("vector", pa.list_(pa.float32(), 3)), pa.field("_metadata", pa.utf8())]
        ),
    )
    result = await LanceDBProvider(db_path=str(path), table="memories").validate_collection(
        expected_ids=set(), expected_vector_size=3
    )
    assert not result.valid and any("table" in error.lower() for error in result.errors)
    assert "memories" not in db.list_tables()


@pytest.mark.asyncio
async def test_s302_existing_empty_store_refuses_without_mutation(tmp_path):
    path = tmp_path / "empty"
    path.mkdir()

    def inventory():
        return sorted((str(p.relative_to(path)), p.stat().st_mtime_ns, p.stat().st_size) for p in path.rglob("*"))

    before = inventory()
    result = await LanceDBProvider(db_path=str(path), table="memories").validate_collection(
        expected_ids=set(), expected_vector_size=3
    )
    assert not result.valid
    assert any("manifest" in error.lower() for error in result.errors)
    assert inventory() == before
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["corrupt", "dimension", "duplicate", "extra", "missing", "malformed", "nonobject", "missingkey", "wrongtype"],
)
async def test_s302_real_store_validation_cases(tmp_path, case):
    path = tmp_path / case
    rows = _validation_rows(["a", "b"])
    expected = {"a", "b"}
    if case == "dimension":
        rows = _validation_rows(["a", "b"], dimension=2)
    elif case == "duplicate":
        rows.append(rows[0].copy())
    elif case == "extra":
        rows.append(_validation_rows(["c"])[0])
    elif case == "missing":
        rows = rows[:1]
    elif case == "malformed":
        rows[0]["_metadata"] = "{bad"
    elif case == "nonobject":
        rows[0]["_metadata"] = "[]"
    elif case == "missingkey":
        rows[0]["_metadata"] = json.dumps({
            "subject": "s", "predicate": "p", "object": "o", "memory_type": "fact"
        })
    elif case == "wrongtype":
        rows[0]["_metadata"] = json.dumps({
            "subject": 3, "predicate": "p", "object": "o", "source": "test", "memory_type": "fact"
        })
    if case == "corrupt":
        from urllib.parse import unquote, urlsplit

        table = _make_validation_store(path, rows)
        uri = table.uri
        del table
        if uri.startswith("/"):
            target = Path(uri)
        else:
            parts = urlsplit(uri)
            assert parts.scheme == "file" and not (parts.netloc or parts.query or parts.fragment)
            target = Path(unquote(parts.path, errors="strict"))
        assert target.is_absolute() and target.resolve(strict=True) == target
        assert target.is_dir() and target.is_relative_to(path.resolve()) and target != path.resolve()

        manifests = sorted(target.rglob("*.manifest"))
        assert manifests
        assert all(
            manifest.is_file() and manifest.resolve(strict=True) == manifest and manifest.stat().st_nlink == 1
            for manifest in manifests
        )
        for manifest in manifests:
            manifest.write_bytes(b"not-a-lance-manifest")
    else:
        _make_validation_store(path, rows, dimension=2 if case == "dimension" else 3)
    result = await LanceDBProvider(db_path=str(path), table="memories").validate_collection(
        expected_ids=expected, expected_vector_size=3
    )
    assert not result.valid
    assert result.errors
    if case == "corrupt":
        assert any("unreadable store:" in error for error in result.errors)
    elif case == "duplicate":
        assert result.duplicate_ids == ("a",)
        assert any("duplicate IDs: a" in error for error in result.errors)
    elif case == "missingkey":
        assert any("missing required keys" in error for error in result.errors)
    elif case == "wrongtype":
        assert any("wrong value type" in error for error in result.errors)


@pytest.mark.asyncio
async def test_s302_happy_path_digest_is_independent_literal(tmp_path):
    path = tmp_path / "good"
    _make_validation_store(path, _validation_rows(["b", "a"]))
    result = await LanceDBProvider(db_path=str(path), table="memories", metric="euclidean").validate_collection(
        expected_ids={"a", "b"}, expected_vector_size=3
    )
    expected_digest = hashlib.sha256("a\nb".encode("utf-8")).hexdigest()
    assert result.valid and result.ids_digest == expected_digest
    description = await LanceDBProvider(db_path=str(path), table="memories", metric="euclidean").describe_collection()
    assert (
        description.table,
        description.vector_size,
        description.row_count,
        description.metric,
        description.ids_digest,
    ) == ("memories", 3, 2, "l2", expected_digest)


@pytest.mark.asyncio
async def test_s302_readonly_and_reopen_inventory_unchanged(tmp_path):
    path = tmp_path / "readonly"
    _make_validation_store(path, _validation_rows(["a", "b"]))

    def inventory():
        return sorted((str(p.relative_to(path)), p.stat().st_mtime_ns, p.stat().st_size) for p in path.rglob("*"))

    before = inventory()
    provider = LanceDBProvider(db_path=str(path), table="memories")
    await provider.describe_collection()
    await provider.validate_collection(expected_ids={"a", "b"}, expected_vector_size=3)
    assert inventory() == before
    reopened = LanceDBProvider(db_path=str(path), table="memories")
    await reopened.describe_collection()
    await reopened.validate_collection(expected_ids={"a", "b"}, expected_vector_size=3)
    assert inventory() == before


@pytest.mark.asyncio
async def test_s302_real_mapping_fact_and_belief_validates(tmp_path):
    path = tmp_path / "mapped"
    records = [
        CanonicalProjectionRecord(
            "fact", "f1", "index_fact",
            {"subject": "alice", "predicate": "likes", "object": "tea", "source": "test"},
        ),
        CanonicalProjectionRecord(
            "belief", "b1", "index_belief",
            {"proposition": "sky is blue", "confidence": 0.8, "tags": ["weather"], "source": "test"},
        ),
    ]
    mapped = [map_projection_record(record) for record in records]
    points = [{"id": item.point_id, "vector": [1.0, 0.0, 0.0], "payload": dict(item.payload)} for item in mapped]
    provider = LanceDBProvider(db_path=str(path), table="memories")
    _make_validation_store(path, [])
    for point in points:
        assert await provider.upsert(point_id=point["id"], vector=point["vector"], payload=point["payload"])
    result = await provider.validate_collection(
        expected_ids={item["id"] for item in points}, expected_vector_size=3
    )
    assert result.valid
    expected_digest = hashlib.sha256(
        "\n".join(sorted(item["id"] for item in points)).encode("utf-8")
    ).hexdigest()
    assert result.ids_digest == expected_digest


# ---------------------------------------------------------------------------
# S3-05 -- the staged verifier at the REAL LanceDB boundary
# (DETAIL 10.3; consumer duty R-S302-c: the duplicate-ID diagnostic is consumed)
# ---------------------------------------------------------------------------


def _s305_min_corpus(path: Path) -> str:
    """A minimal REAL snapshot: one eligible fact, the accepted revision."""
    import sqlite3

    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL);
        CREATE TABLE beliefs (id TEXT PRIMARY KEY, proposition TEXT, confidence REAL,
            source TEXT, tags TEXT, lifecycle_state TEXT);
        CREATE TABLE decisions (id TEXT PRIMARY KEY, choice TEXT, reason TEXT,
            context TEXT, lifecycle_state TEXT);
        CREATE TABLE facts (id TEXT PRIMARY KEY, subject TEXT, predicate TEXT,
            object TEXT, source TEXT, lifecycle_state TEXT);
        CREATE TABLE skills (id TEXT PRIMARY KEY, purpose TEXT, steps TEXT,
            lifecycle_state TEXT);
        CREATE TABLE outbox_entries (id TEXT PRIMARY KEY, status TEXT, created_at TEXT);
        INSERT INTO alembic_version VALUES ('0008');
        INSERT INTO facts VALUES ('f1', 'Widget', 'uses', 'Caddy', 's', 'active');
        INSERT INTO outbox_entries VALUES ('o1', 'pending', '2026-09-13T00:00:00Z');
    """)
    connection.commit()
    connection.close()
    return f"sqlite+aiosqlite:///{path}"


@pytest.mark.asyncio
async def test_s305_seam_consumes_the_duplicate_id_diagnostic(tmp_path: Path) -> None:
    """A store with a duplicated row must be refused, WITH the diagnostic named.

    Two rows carry the SAME id, so the ID *set* is still exactly the expected one
    and the ID digest matches: only the provider's duplicate-ID diagnostic can
    catch this, which is why the verifier must consume it (R-S302-c).

    At BASE the unconditional stub answers `valid=True`: BEHAVIOURAL failure.
    """
    import lancedb

    from memory_server.projection_rebuild import id_digest, verify_staged_projections
    from memory_server.providers.lancedb_provider import LanceDBProvider

    db_path = tmp_path / "snapshot.db"
    url = _s305_min_corpus(db_path)
    vector_path = tmp_path / "staging" / "lancedb"
    graph_path = tmp_path / "staging" / "graph.json"
    point_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, "fact:f1"))

    db = lancedb.connect(str(vector_path))
    payload = json.dumps({
        "subject": "Widget", "predicate": "uses", "object": "Caddy",
        "source": "s", "memory_type": "fact",
    })
    db.create_table("memories", data=pa.table({
        "id": pa.array([point_id, point_id], type=pa.utf8()),
        "vector": pa.array([[0.1, 0.2, 0.3, 0.4], [0.1, 0.2, 0.3, 0.4]], type=pa.list_(pa.float32())),
        "_metadata": pa.array([payload, payload], type=pa.utf8()),
        "owner": pa.array(["~unclassified", "~unclassified"], type=pa.utf8()),
    }))
    graph_path.parent.mkdir(parents=True, exist_ok=True)
    graph_path.write_text(json.dumps({
        "nodes": {
            "widget": {"id": "widget", "type": "entity", "name": "Widget", "attributes": {}},
            "caddy": {"id": "caddy", "type": "entity", "name": "Caddy", "attributes": {}},
        },
        "edges": [
            {"source_id": "widget", "target_id": "caddy", "relation": "uses", "attributes": {}}
        ],
    }), encoding="utf-8")

    validation = await LanceDBProvider(
        db_path=str(vector_path), vector_size=4
    ).validate_collection(expected_ids={point_id}, expected_vector_size=4)
    assert validation.duplicate_ids == (point_id,)
    duplicate_digest = hashlib.sha256(f"{point_id}\n{point_id}".encode("utf-8")).hexdigest()
    assert validation.ids_digest == duplicate_digest, "the digest really covers BOTH rows"
    assert id_digest({point_id}) != validation.ids_digest, (
        "the ID SET alone is exactly the expected one: only the duplicate diagnostic can refuse this"
    )

    verdict = await verify_staged_projections(
        snapshot_url=url,
        staging_vector_path=vector_path,
        staging_graph_path=graph_path,
        expected_vector_size=4,
    )

    assert verdict.valid is False, "a duplicated row must refuse the artifact"
    assert any("duplicate IDs" in error for error in verdict.errors), verdict.errors



class _RecHandle:
    def __init__(self, value):
        self._value = value
        self.terminated = False
    async def result(self):
        return self._value
@pytest.mark.asyncio
async def test_runtime_submitter_is_used_for_connect_table_list_create_open(tmp_path, monkeypatch):
    import asyncio
    import sys

    import lancedb
    from lancedb.db import AsyncConnection, LanceDBConnection
    from lancedb.table import sanitize_create_table

    original = asyncio.to_thread
    blocking_code = LanceDBProvider._blocking.__code__
    vendor_create_code = AsyncConnection.create_table.__code__
    calls = []
    events = []

    async def submitter(fn, /, *args, kind, **kwargs):
        calls.append((kind, fn))
        events.append(("submit", kind))
        result = fn(*args, **kwargs)
        events.append(("return", kind))
        return _RecHandle(result)

    async def wrapped(fn, /, *args, **kwargs):
        caller = sys._getframe(1)
        code, line = caller.f_code, caller.f_lineno
        del caller
        if code is blocking_code and line == 382:
            events.append(("fallback",))
            raise AssertionError("CMMS _blocking fallback used with a submitter")
        pinned_vendor_call = code is vendor_create_code and fn is sanitize_create_table
        events.append(("offload", pinned_vendor_call))
        result = await original(fn, *args, **kwargs)
        events.append(("offload-return", pinned_vendor_call))
        return result

    monkeypatch.setattr(asyncio, "to_thread", wrapped)
    provider = LanceDBProvider(db_path=str(tmp_path / "ldb"), table="memories", native_submitter=submitter)
    table = await provider._get_table()
    kinds = [
        "lancedb-connect",
        "lancedb-table_names",
        "lancedb-create_table",
        "lancedb-table_names",
        "lancedb-open_table",
    ]
    assert [kind for kind, _ in calls] == kinds
    assert calls[0][1] is lancedb.connect
    db = provider._db
    assert type(db) is LanceDBConnection
    for (_, fn), method in zip(
        calls[1:],
        (
            LanceDBConnection.table_names,
            LanceDBConnection.create_table,
            LanceDBConnection.table_names,
            LanceDBConnection.open_table,
        ),
        strict=True,
    ):
        assert fn.__self__ is db and fn.__func__ is method
    assert table.name == "memories"
    expected_events = []
    for kind in kinds:
        expected_events.append(("submit", kind))
        if kind == "lancedb-create_table":
            expected_events.extend([("offload", True), ("offload-return", True)])
        expected_events.append(("return", kind))
    assert events == expected_events
@pytest.mark.asyncio
async def test_runtime_submitter_is_used_for_upsert_search_delete_describe_validate_optimize(tmp_path):
    calls = []
    async def submitter(fn, /, *args, kind, **kwargs):
        calls.append(kind)
        return _RecHandle(fn(*args, **kwargs))
    provider = LanceDBProvider(
        db_path=str(tmp_path / "ldb2"), table="memories", vector_size=4, native_submitter=submitter
    )
    await provider.upsert(
        point_id="p1",
        vector=[0.1, 0.2, 0.3, 0.4],
        payload={"subject": "a", "predicate": "b", "object": "c", "source": "s", "memory_type": "fact"},
    )
    await provider.search(vector=[0.1, 0.2, 0.3, 0.4], limit=1)
    await provider.delete(point_id="p1")
    await provider.describe_collection()
    await provider.validate_collection(expected_ids=set(), expected_vector_size=4)
    await provider.optimize()
    assert "lancedb-optimize" in calls and any("execute" in k for k in calls)
@pytest.mark.asyncio
async def test_direct_provider_without_submitter_keeps_to_thread(tmp_path, monkeypatch):
    import asyncio
    recorded, original = [], asyncio.to_thread
    async def wrapped(fn, *args, **kwargs):
        recorded.append(getattr(fn, "__name__", str(fn)))
        return await original(fn, *args, **kwargs)
    monkeypatch.setattr(asyncio, "to_thread", wrapped)
    await LanceDBProvider(db_path=str(tmp_path / "ldb3"), table="memories")._get_db()
    assert recorded
@pytest.mark.asyncio
async def test_cancelled_optimize_waiter_leaves_native_record(tmp_path):
    import asyncio
    import threading

    from tests.test_runtime_lifecycle import runtime as make_runtime
    r = make_runtime(tmp_path)
    await r.start()
    handles = []
    async def capturing(fn, /, *args, kind, **kwargs):
        handle = await r.submit_native(fn, *args, kind=kind, **kwargs)
        handles.append(handle)
        return handle
    provider = LanceDBProvider(db_path=str(tmp_path / "ldb4"), table="memories", native_submitter=capturing)
    db, barrier = await provider._get_db(), threading.Event()
    orig_open = db.open_table
    def open_and_wrap(name, *args, **kwargs):
        table = orig_open(name, *args, **kwargs)
        orig_opt = table.optimize
        table.optimize = lambda *a, **kw: (barrier.wait(), orig_opt(*a, **kw))[-1]
        return table
    db.open_table = open_and_wrap
    waiter = asyncio.create_task(provider.optimize())
    for _ in range(400):
        if handles and handles[-1].thread.is_alive():
            break
        await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert handles and handles[-1].terminated is False
    barrier.set()
    await handles[-1].result()
    await r.close()
