"""Qdrant vector database provider.

Wraps the QdrantClient for both in-memory (testing) and HTTP (production) modes.
Default vector config: 384 dimensions, cosine distance (all-MiniLM-L6-v2 compatible).
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from qdrant_client import QdrantClient as _QdrantClient
from qdrant_client.http import models as qmodels
from qdrant_client.http.exceptions import ApiException

from memory_server.providers.exceptions import (
    ProviderSearchError,
    ProviderWriteError,
)

if TYPE_CHECKING:  # pragma: no cover - annotation-only import
    from memory_server.settings import Settings

logger = logging.getLogger(__name__)

DEFAULT_COLLECTION = "memories"
DEFAULT_VECTOR_SIZE = 384
DEFAULT_DISTANCE = qmodels.Distance.COSINE
_OWNER_INDEX_METADATA = {"owner_payload_index": "keyword"}


def _is_not_found(exc: Exception) -> bool:
    """True for a missing-collection/point backend error (404 / ValueError)."""
    if isinstance(exc, ApiException):  # UnexpectedResponse subclasses it
        return exc.status_code == 404
    return isinstance(exc, ValueError) and "not found" in str(exc).lower()


def _is_conflict(exc: Exception) -> bool:
    """True for an already-exists backend error (409 / ValueError)."""
    if isinstance(exc, ApiException):
        return exc.status_code == 409
    return isinstance(exc, ValueError) and "already exists" in str(exc).lower()


def _normalize_distance(distance: str) -> qmodels.Distance:
    """Convert string distance to Qdrant Distance enum."""
    mapping = {
        "cosine": qmodels.Distance.COSINE,
        "dot": qmodels.Distance.DOT,
        "euclid": qmodels.Distance.EUCLID,
        "manhattan": qmodels.Distance.MANHATTAN,
    }
    return mapping.get(distance.lower(), qmodels.Distance.COSINE)


class QdrantProvider:
    """Provider wrapping QdrantClient for vector storage and search.

    Args:
        location: ":memory:" for local (in-memory) mode, or host URL for remote.
        port: Qdrant gRPC/REST port (default 6333).
        prefer_grpc: Use gRPC if available (default False).
        collection: Default collection name (default "memories").
        vector_size: Default vector dimensionality (default 384).
        distance: Distance metric (default "cosine").
        api_key: Optional API key for cloud Qdrant.
        settings: Explicit create-time configuration (C04) with the attribute
            names read below; the runtime factory passes its frozen snapshot,
            which is then used verbatim and no ambient settings are resolved.
            Omitted (or None) ⇒ the legacy ``get_settings()`` resolution runs
            exactly as before.
    """

    def __init__(
        self,
        location: str | None = None,
        port: int | None = None,
        prefer_grpc: bool | None = None,
        collection: str | None = None,
        vector_size: int | None = None,
        distance: str | None = None,
        api_key: str | None = None,
        *,
        settings: Settings | None = None,
    ) -> None:
        # None → resolve from Settings (defaults equal the previous module
        # constants; explicit args still win). api_key stays env-only.
        from memory_server.settings import get_settings

        settings = settings if settings is not None else get_settings()
        location = location if location is not None else settings.qdrant_location
        port = port if port is not None else settings.qdrant_port
        prefer_grpc = (
            prefer_grpc if prefer_grpc is not None else settings.qdrant_prefer_grpc
        )
        collection = (
            collection if collection is not None else settings.vector_collection
        )
        vector_size = (
            vector_size if vector_size is not None else settings.vector_size
        )
        distance = distance if distance is not None else settings.vector_metric
        self._collection = collection
        self._vector_size = vector_size
        self._distance = _normalize_distance(distance)
        self._api_key = api_key

        if location == ":memory:":
            self._client = _QdrantClient(location=location, prefer_grpc=False)
        else:
            self._client = _QdrantClient(
                host=location,
                port=port,
                prefer_grpc=prefer_grpc,
                api_key=api_key,
            )

        # Auto-create default collection
        self._ensure_collection(collection)

    def _ensure_collection(self, name: str) -> bool:
        """Create collection if it doesn't exist (sync helper).

        Deliberately degrades to warning+False: this feeds only __init__
        (construction-time auto-create), not a public operation — a down
        backend at boot must not crash server startup (server.py constructs
        without try).
        """
        created = False
        try:
            collections = self._client.get_collections()
            existing = {c.name for c in collections.collections}
            if name not in existing:
                self._client.create_collection(
                    collection_name=name,
                    vectors_config=qmodels.VectorParams(
                        size=self._vector_size,
                        distance=self._distance,
                    ),
                )
                created = True
                self._client.create_payload_index(
                    collection_name=name,
                    field_name="owner",
                    field_schema=qmodels.PayloadSchemaType.KEYWORD,
                )
                self._client.update_collection(
                    collection_name=name,
                    metadata=dict(_OWNER_INDEX_METADATA),
                )
                logger.info(
                    "Created collection '%s' (size=%d, distance=%s)",
                    name,
                    self._vector_size,
                    self._distance,
                )
            return True
        except Exception as exc:
            if created:
                try:
                    self._client.delete_collection(collection_name=name)
                except Exception:
                    pass
            logger.warning("Failed to ensure collection '%s': %s", name, exc)
            return False

    async def _run(self, func, *args, **kwargs):
        """Run a blocking Qdrant call in a thread."""
        return await asyncio.to_thread(func, *args, **kwargs)

    # ------------------------------------------------------------------
    # Collection management
    # ------------------------------------------------------------------

    async def create_collection(
        self,
        name: str,
        vector_size: int | None = None,
        distance: str | None = None,
    ) -> bool:
        """Create a new collection.

        Args:
            name: Collection name.
            vector_size: Vector dimensionality (default: provider default).
            distance: Distance metric (default: provider default).

        Returns:
            True if created, False if already exists or error.
        """
        created = False
        try:
            collections = await self._run(self._client.get_collections)
            existing = {c.name for c in collections.collections}
            if name in existing:
                return False

            await self._run(
                self._client.create_collection,
                collection_name=name,
                vectors_config=qmodels.VectorParams(
                    size=vector_size or self._vector_size,
                    distance=_normalize_distance(distance) if distance else self._distance,
                ),
            )
            created = True
            await self._run(
                self._client.create_payload_index,
                collection_name=name,
                field_name="owner",
                field_schema=qmodels.PayloadSchemaType.KEYWORD,
            )
            await self._run(
                self._client.update_collection,
                collection_name=name,
                metadata=dict(_OWNER_INDEX_METADATA),
            )
            return True
        except Exception as exc:
            if created:
                try:
                    await self._run(self._client.delete_collection, collection_name=name)
                except Exception:
                    pass
            if _is_conflict(exc):
                logger.info("Collection '%s' already exists", name)
                return False
            logger.error("Failed to create collection '%s': %s", name, exc)
            raise ProviderWriteError(
                f"qdrant create_collection failed: {exc}"
            ) from exc

    async def supports_owner_filter(self, collection: str | None = None) -> bool:
        """True iff the collection exposes the owner schema/metadata marker."""
        name = collection or self._collection
        try:
            info = await self._run(self._client.get_collection, collection_name=name)
        except Exception:
            return False
        try:
            schema = getattr(info, "payload_schema", None)
            if isinstance(schema, dict) and "owner" in schema:
                return True
            config = getattr(info, "config", None)
            metadata = getattr(config, "metadata", None)
            return bool(
                isinstance(metadata, dict)
                and metadata.get("owner_payload_index") == "keyword"
            )
        except Exception:
            return False

    async def delete_collection(self, name: str) -> bool:
        """Delete a collection.

        Returns:
            True if deleted, False if not found or error.
        """
        try:
            await self._run(self._client.delete_collection, collection_name=name)
            return True
        except Exception as exc:
            if _is_not_found(exc):
                logger.info("Collection '%s' not found — nothing to delete", name)
                return True
            logger.warning("Failed to delete collection '%s': %s", name, exc)
            raise ProviderWriteError(
                f"qdrant delete_collection failed: {exc}"
            ) from exc

    async def list_collections(self) -> list[str]:
        """List all collection names."""
        try:
            collections = await self._run(self._client.get_collections)
            return [c.name for c in collections.collections]
        except Exception as exc:
            logger.error("Failed to list collections: %s", exc)
            raise ProviderSearchError(
                f"qdrant list_collections failed: {exc}"
            ) from exc

    async def count_points(self, collection: str | None = None) -> int:
        """Return the number of indexed vector points in a collection."""
        try:
            result = await self._run(
                self._client.count,
                collection_name=collection or self._collection,
                exact=True,
            )
            return int(result.count)
        except Exception as exc:
            logger.error("Failed to count points: %s", exc)
            raise ProviderSearchError(
                f"qdrant count_points failed: {exc}"
            ) from exc

    # ------------------------------------------------------------------
    # Point operations
    # ------------------------------------------------------------------

    async def upsert(
        self,
        collection: str | None = None,
        point_id: str | int = "",
        vector: list[float] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> bool:
        """Upsert a single point with vector and optional payload.

        Args:
            collection: Collection name (default: provider default).
            point_id: Unique point ID (generated if empty).
            vector: Embedding vector.
            payload: Optional metadata payload.

        Returns:
            True on success.
        """
        col = collection or self._collection
        pid = point_id or str(uuid4())
        points = [
            qmodels.PointStruct(
                id=pid,
                vector=vector or [],
                payload=payload or {},
            )
        ]
        try:
            await self._run(self._client.upsert, collection_name=col, points=points)
            return True
        except Exception as exc:
            logger.error("Failed to upsert point %s in '%s': %s", pid, col, "E_VECTOR_BACKEND")
            raise ProviderWriteError("qdrant upsert failed: E_VECTOR_BACKEND") from exc

    async def upsert_batch(
        self,
        points: list[dict[str, Any]],
        collection: str | None = None,
    ) -> bool:
        """Upsert multiple points at once.

        Each dict should have keys: id (str|int), vector (list[float]), payload (dict, optional).

        Args:
            points: List of point dicts.
            collection: Collection name (default: provider default).

        Returns:
            True on success.
        """
        col = collection or self._collection
        point_structs = [
            qmodels.PointStruct(
                id=p.get("id", str(uuid4())),
                vector=p.get("vector", []),
                payload=p.get("payload", {}),
            )
            for p in points
        ]
        try:
            await self._run(
                self._client.upsert, collection_name=col, points=point_structs
            )
            return True
        except Exception as exc:
            logger.error("Failed to batch upsert in '%s': %s", col, "E_VECTOR_BACKEND")
            raise ProviderWriteError("qdrant upsert_batch failed: E_VECTOR_BACKEND") from exc

    async def search(
        self,
        collection: str | None = None,
        vector: list[float] | None = None,
        limit: int = 10,
        score_threshold: float | None = None,
        filter_: dict | None = None,
    ) -> list[dict[str, Any]]:
        """Search for nearest neighbors.

        Args:
            collection: Collection name (default: provider default).
            vector: Query vector.
            limit: Max results (default 10).
            score_threshold: Minimum similarity score (optional).
            filter_: Qdrant filter dict (optional).

        Returns:
            List of result dicts with keys: id, score, payload.
        """
        col = collection or self._collection
        if not vector:
            return []

        try:
            qfilter = qmodels.Filter(**filter_) if filter_ else None
            resp = await self._run(
                self._client.query_points,
                collection_name=col,
                query=vector,
                limit=limit,
                score_threshold=score_threshold,
                query_filter=qfilter,
                with_payload=True,
                with_vectors=False,
            )
            parsed = []
            for h in resp.points:
                payload = dict(h.payload or {})
                payload.pop("owner", None)
                parsed.append({"id": str(h.id), "score": h.score, "payload": payload})
            return parsed
        except Exception as exc:
            if _is_not_found(exc):
                return []  # missing collection → empty result (kept degradation)
            logger.error("Search failed in '%s': %s", col, exc)
            raise ProviderSearchError(f"qdrant search failed: {exc}") from exc

    async def scroll(
        self,
        collection: str | None = None,
        limit: int = 100,
        filter_: dict | None = None,
    ) -> list[dict[str, Any]]:
        """Scroll through all points in a collection.

        Args:
            collection: Collection name (default: provider default).
            limit: Max points to return (default 100).
            filter_: Qdrant filter dict (optional).

        Returns:
            List of point dicts with keys: id, payload.
        """
        col = collection or self._collection
        try:
            qfilter = qmodels.Filter(**filter_) if filter_ else None
            records, _ = await self._run(
                self._client.scroll,
                collection_name=col,
                limit=limit,
                scroll_filter=qfilter,
                with_vectors=False,
            )
            parsed = []
            for r in records:
                payload = dict(r.payload or {})
                payload.pop("owner", None)
                parsed.append({"id": str(r.id), "payload": payload})
            return parsed
        except Exception as exc:
            if _is_not_found(exc):
                return []  # missing collection → empty result (kept degradation)
            logger.error("Scroll failed in '%s': %s", col, exc)
            raise ProviderSearchError(f"qdrant scroll failed: {exc}") from exc

    async def delete(
        self,
        collection: str | None = None,
        point_id: str | int = "",
    ) -> bool:
        """Delete a point by ID.

        Args:
            collection: Collection name (default: provider default).
            point_id: Point ID to delete.

        Returns:
            True if deleted, False if not found or error.
        """
        col = collection or self._collection
        try:
            await self._run(
                self._client.delete,
                collection_name=col,
                points_selector=qmodels.PointIdsList(
                    points=[point_id],
                ),
            )
            return True
        except Exception as exc:
            if _is_not_found(exc):
                logger.info("Point %s not found in '%s' — nothing to delete", point_id, col)
                return True
            logger.warning("Failed to delete point %s in '%s': %s", point_id, col, exc)
            raise ProviderWriteError(f"qdrant delete failed: {exc}") from exc

    async def close(self) -> None:
        """Close the underlying Qdrant client."""
        try:
            self._client.close()
        except Exception:
            pass
