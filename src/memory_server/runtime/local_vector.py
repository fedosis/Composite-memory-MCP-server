"""Lazy LanceDB operations for runtime-managed local storage."""

from pathlib import Path
from typing import Any

from memory_server.providers.lancedb_provider import LanceDBProvider


class RuntimeLanceDBProvider(LanceDBProvider):
    """Avoid opening an empty local store for count and maintenance probes."""

    def _is_empty_local_store(self) -> bool:
        path = Path(self._db_path)
        if self._db is not None or not path.is_absolute():
            return False
        try:
            return next(path.iterdir(), None) is None
        except FileNotFoundError:
            return not path.is_symlink()
        except OSError:
            return False

    async def count_points(self, collection: str | None = None) -> int:
        if self._is_empty_local_store():
            return 0
        return await super().count_points(collection)

    async def optimize(
        self,
        collection: str | None = None,
        cleanup_older_than: Any | None = None,
        delete_unverified: bool = False,
    ) -> bool:
        if self._is_empty_local_store():
            return True
        return await super().optimize(collection, cleanup_older_than, delete_unverified)
