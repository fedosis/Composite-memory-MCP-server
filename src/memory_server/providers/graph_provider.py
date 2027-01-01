"""Pure-Python in-memory graph engine for entity relation storage.

No external dependencies — uses Python dicts + sets.
Designed for fast testing and simple persistence via JSON dump/load.

Persistence protocol (PR-11 / PROV-5 / PROV-6 / MIG-6):

Snapshots are shared between processes (the gateway process and the
``scripts/reindex_graph.py`` process both read-modify-write the same
``graph.json``).  To keep concurrent writers from clobbering each other
every persisted mutation is a *transaction*:

    acquire inter-process lock on ``<snapshot>.lock``
    -> reload the current on-disk state (fresh base)
    -> replay this instance's pending mutation journal onto the fresh base
    -> write a UNIQUE temp file (never a shared ``.tmp`` name)
    -> atomically replace the snapshot
    -> refresh this instance's in-memory state to the merged result
    -> release the lock

A lock held only around ``replace`` would not help: the in-memory snapshot
of a long-lived gateway is stale by the time it mutates, and writing that
stale whole-memory state would revert the other process's changes.  The
journal keeps the *delta* of local mutations, and the delta is applied to
the fresh on-disk state under the lock, so deletions on disk never
resurrect and a reindexed generation is never published from a stale copy.
``load_snapshot`` also takes the lock so a reader never races a writer.

The lock is an advisory ``fcntl.flock`` on POSIX (``msvcrt`` fallback on
Windows) — stdlib only, so the package gains no new dependency.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import os
import stat
import threading
import time
import uuid
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from typing import Any, Callable, Iterator, Literal, Optional

logger = logging.getLogger(__name__)

try:  # POSIX
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - Windows
    _fcntl = None

# How long a writer/reader waits for the inter-process snapshot lock before
# giving up (writes are skipped with an error log; a crash releases flock).
GRAPH_LOCK_TIMEOUT = float(os.environ.get("MEMORY_GRAPH_LOCK_TIMEOUT", "30"))
# Bound validation's read/memory exposure, not the product's graph size: 256 MiB
# leaves substantial headroom over the observed ~14 MiB production snapshot while
# keeping malformed or hostile inputs from becoming an unbounded read.
_MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024


class GraphBudgetExceeded(Exception):  # noqa: N818 - frozen public contract name
    """Raised when bounded graph traversal exceeds a cumulative budget."""

    def __init__(self, dimension: str, limit: int, attempted: int) -> None:
        self.dimension = dimension
        self.limit = limit
        self.attempted = attempted
        super().__init__("graph budget exceeded")


@dataclass
class _TraversalBudget:
    max_nodes: int
    max_edges: int
    max_pairs: int
    max_depth: int
    nodes: int = 0
    edges: int = 0
    pairs: int = 0


_TRAVERSAL_BUDGET: ContextVar[_TraversalBudget | None] = ContextVar("memory_graph_traversal_budget", default=None)


@contextmanager
def _bounded_traversal(max_nodes: int, max_edges: int, max_pairs: int, max_depth: int) -> Iterator[_TraversalBudget]:
    budget = _TraversalBudget(max_nodes, max_edges, max_pairs, max_depth)
    token = _TRAVERSAL_BUDGET.set(budget)
    try:
        yield budget
    finally:
        _TRAVERSAL_BUDGET.reset(token)


def _charge(dimension: str, amount: int = 1) -> None:
    budget = _TRAVERSAL_BUDGET.get()
    if budget is None:
        return
    current = getattr(budget, dimension) + amount
    limit = getattr(budget, f"max_{dimension}")
    if current > limit:
        raise GraphBudgetExceeded(dimension, limit, current)
    setattr(budget, dimension, current)


def _remaining(dimension: str) -> int | None:
    budget = _TRAVERSAL_BUDGET.get()
    if budget is None:
        return None
    return getattr(budget, f"max_{dimension}") - getattr(budget, dimension)


def _charge_pair() -> None:
    _charge("pairs")


OWNER_ATTRIBUTE = "owners"
ALL_OWNERS_TOKEN = "all"
UNCLASSIFIED_OWNER = "~unclassified"
OWNER_FILTER_RAW_SCAN_LIMIT = 100_000


def _owner_list_valid(value: Any) -> bool:
    return (
        type(value) is list
        and bool(value)
        and all(type(token) is str and bool(token) for token in value)
    )


def _owner_list(attributes: Any) -> list[str] | None:
    if not isinstance(attributes, dict) or not _owner_list_valid(attributes.get(OWNER_ATTRIBUTE)):
        return None
    return list(attributes[OWNER_ATTRIBUTE])


def owner_visible(attributes: Any, owner_scope: str | None) -> bool:
    """True iff owner_scope is None or attributes['owners'] holds all/scope."""
    if owner_scope is None:
        return True
    owners = _owner_list(attributes)
    if owners is None:
        return False
    return ALL_OWNERS_TOKEN in owners or owner_scope in owners


def owner_merge(attributes: dict[str, Any], token: str) -> list[str]:
    """Return sorted-unique owners union; malformed/missing current owners -> []."""
    owners = set(_owner_list(attributes) or ())
    if type(token) is str and token:
        owners.add(token)
    return sorted(owners)


def public_attributes(attributes: Any) -> dict[str, Any]:
    """Shallow-copy caller-visible attributes with internal owners removed."""
    if not isinstance(attributes, dict):
        return {} if attributes is None else attributes
    return {key: value for key, value in attributes.items() if key != OWNER_ATTRIBUTE}


def graph_has_owner_metadata(graph: "SimpleGraph") -> bool:
    """True iff any node or edge already carries a well-formed owners list."""
    if any(_owner_list(node.attributes) is not None for node in graph._nodes.values()):
        return True
    return any(
        _owner_list(edge.attributes) is not None
        for targets in graph._edges.values()
        for group in targets.values()
        for edge in group
    )


def _node_visible(graph: "SimpleGraph", node_id: str, owner_scope: str | None) -> bool:
    if owner_scope is None:
        return True
    node = graph._nodes.get(node_id)
    return node is not None and owner_visible(node.attributes, owner_scope)


def _edge_visible(graph: "SimpleGraph", edge: "GraphEdge", owner_scope: str | None) -> bool:
    if owner_scope is None:
        return True
    if not isinstance(edge, GraphEdge) or not owner_visible(edge.attributes, owner_scope):
        return False
    return _node_visible(graph, edge.source_id, owner_scope) and _node_visible(
        graph, edge.target_id, owner_scope
    )


def _charge_raw(dimension: str, raw: int) -> None:
    if raw > OWNER_FILTER_RAW_SCAN_LIMIT:
        raise GraphBudgetExceeded(dimension, OWNER_FILTER_RAW_SCAN_LIMIT, raw)


@dataclass
class GraphNode:
    """A node in the knowledge graph representing an entity."""

    id: str
    type: str
    name: str
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass
class GraphEdge:
    """A directed edge connecting two nodes in the knowledge graph."""

    source_id: str
    target_id: str
    relation: str
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class GraphValidation:
    """Result of validating a graph snapshot without opening a graph."""

    valid: bool
    node_count: int = 0
    edge_count: int = 0
    node_digest: str = ""
    edge_digest: str = ""
    error: str | None = None


@dataclass(frozen=True)
class ReadNode:
    id: str
    type: str
    name: str


@dataclass(frozen=True)
class ReadEdge:
    source_id: str
    target_id: str


@dataclass(frozen=True)
class ReadWork:
    nodes: int
    edges: int
    pairs: int
    bucket_probes: int


@dataclass(frozen=True)
class ReadWindow:
    nodes: tuple[ReadNode, ...]
    edges: tuple[ReadEdge, ...]
    work: ReadWork
    exhausted: bool
    soft_stopped: bool
    depth_frontier: tuple[str, ...]


class GraphReadDeadlineExceeded(TimeoutError):  # noqa: N818 - frozen S09 ABI
    """The hard graph-read deadline was reached before an inspect step."""


# ---------------------------------------------------------------------------


def _snapshot_lock_path(snapshot_path: Path) -> Path:
    """Return the advisory lock file path for a snapshot file."""
    return snapshot_path.with_name(snapshot_path.name + ".lock")


def _projection_failure():
    from memory_server.runtime.runtime_manager import (
        E_RUNTIME_RESOURCE_IDENTITY_CHANGED,
        RuntimeManagerError,
    )

    return RuntimeManagerError(E_RUNTIME_RESOURCE_IDENTITY_CHANGED)


def _identity(info):
    kind = "regular_file" if stat.S_ISREG(info.st_mode) else "directory" if stat.S_ISDIR(info.st_mode) else "special"
    return (kind, info.st_dev, info.st_ino, info.st_mode, info.st_nlink)


def _chains(paths):
    from memory_server.paths import inspect_component_chain_nofollow

    return {p: inspect_component_chain_nofollow(p, anchor=Path("/"))[:-1] for p in paths}


class _PinnedParent:
    def __init__(self, fd):
        self.fd = fd

    def fileno(self):
        return self.fd

    def __index__(self):
        return self.fd

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


def _pin_parent(snapshot_path):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    fd = os.open("/", flags)
    try:
        for name in snapshot_path.parent.parts[1:]:
            child = os.open(name, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        return _PinnedParent(fd)
    except BaseException:
        os.close(fd)
        raise


def _close_publication(receipt):
    for resource in (receipt.snapshot, receipt.lock):
        try:
            resource.close()
        except Exception:
            pass
    try:
        receipt.parent_fd.close()
    except OSError:
        pass


class PublicationProof:
    pass


@dataclass(frozen=True, eq=False)
class _PublicationReceipt:
    scope: Any
    before: dict
    after: dict
    chains: dict
    staged: tuple
    lock_identity: tuple
    lock_created: bool
    snapshot: Any
    lock: Any
    parent_fd: int
    proof: PublicationProof
    pid: int
    thread: int
    issued_at: float
    expires_at: float
    journal: tuple
    nodes: Any
    edges: Any


_PROJECTION_CALL = ContextVar("graph_projection_call", default=None)
_SNAPSHOT_WRITER = ContextVar("graph_snapshot_writer", default=None)


@contextmanager
def _managed_reader_lock(lock_path, binding):
    parent_fd = None
    fh = None
    try:
        if _fcntl is None:
            raise _projection_failure()
        evidence, chains, _ = binding.state
        if _chains(evidence) != chains:
            raise _projection_failure()
        parent_fd = _pin_parent(lock_path)
        if _identity(os.stat(lock_path.name, dir_fd=parent_fd, follow_symlinks=False)) != evidence[lock_path]:
            raise _projection_failure()
        fh = os.fdopen(os.open(lock_path.name, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent_fd), "r+b")
        expected = evidence[lock_path]
        if expected[0] != "regular_file" or expected[4] != 1 or _identity(os.fstat(fh.fileno())) != expected:
            raise _projection_failure()
        with _held_flock(fh):
            if _identity(os.stat(lock_path.name, dir_fd=parent_fd, follow_symlinks=False)) != expected:
                raise _projection_failure()
            yield None
    except Exception:
        raise _projection_failure() from None
    finally:
        if fh is not None:
            fh.close()
        if parent_fd is not None:
            parent_fd.close()


@contextmanager
def _held_flock(fh):
    deadline = time.monotonic() + GRAPH_LOCK_TIMEOUT
    while True:
        try:
            _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise _projection_failure() from None
            time.sleep(0.01)
    try:
        yield
    finally:
        _fcntl.flock(fh.fileno(), _fcntl.LOCK_UN)


class _SnapshotPublication:
    def __init__(self, graph, snapshot_path, scope):
        self.graph, self.path, self.scope = graph, snapshot_path, scope
        self.parent_fd = None
        self.lock = self.snapshot = None
        self.receipt = None
        self.tmp = None
        self.created = False

    @contextmanager
    def entered(self):
        scope = self.scope
        binding = scope.binding
        try:
            if (
                _fcntl is None
                or scope.abandoned
                or scope.sealed
                or binding.graph is not self.graph
                or binding.pid != os.getpid()
                or self.path != binding.path
                or _PROJECTION_CALL.get() is not scope
            ):
                raise _projection_failure()
            with self.graph._thread_lock:
                self.before = dict(scope.records[-1].after if scope.records else scope.before)
                if _chains(self.before) != scope.chains or self.graph._projection_evidence() != self.before:
                    raise _projection_failure()
                self.parent_fd = _pin_parent(self.path)
                lock_before = self.before[binding.lock_path]
                flags = os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC
                if lock_before[0] == "absent":
                    lock_create_flags = os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
                    flags = lock_create_flags
                    self.created = True
                self.lock = os.fdopen(os.open(binding.lock_path.name, flags, 0o600, dir_fd=self.parent_fd), "r+b")
                self.lock_identity = _identity(os.fstat(self.lock.fileno()))
                if (
                    self.lock_identity[0] != "regular_file"
                    or self.lock_identity[4] != 1
                    or (not self.created and self.lock_identity != lock_before)
                ):
                    raise _projection_failure()
                with _held_flock(self.lock):
                    self._check_lock()
                    expected = dict(self.before)
                    expected[binding.lock_path] = self.lock_identity
                    if self.graph._projection_evidence() != expected:
                        raise _projection_failure()
                    token = _SNAPSHOT_WRITER.set(self)
                    try:
                        yield self
                    finally:
                        _SNAPSHOT_WRITER.reset(token)
        except Exception:
            raise _projection_failure() from None
        finally:
            if self.receipt is None:
                if self.tmp is not None and self.parent_fd is not None:
                    try:
                        os.unlink(self.tmp, dir_fd=self.parent_fd)
                    except OSError:
                        pass
                for resource in (self.snapshot, self.lock):
                    if resource is not None:
                        resource.close()
                if self.parent_fd is not None:
                    self.parent_fd.close()

    def _check_lock(self):
        binding = self.scope.binding
        if (
            _identity(os.stat(binding.lock_path.name, dir_fd=self.parent_fd, follow_symlinks=False))
            != self.lock_identity
            or _identity(os.fstat(self.lock.fileno())) != self.lock_identity
            or _chains(self.before) != self.scope.chains
        ):
            raise _projection_failure()

    def read(self):
        if self.before[self.path][0] == "absent":
            return None
        fd = os.open(self.path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=self.parent_fd)
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            if _identity(os.fstat(fh.fileno())) != self.before[self.path]:
                raise _projection_failure()
            return self.graph._build_state_from(json.load(fh))

    def write(self):
        self.tmp = f".{self.path.name}.{uuid.uuid4().hex}.tmp"
        fd = os.open(
            self.tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=self.parent_fd
        )
        self.snapshot = os.fdopen(fd, "w+", encoding="utf-8")
        self.nodes, self.edges = self.graph._nodes, self.graph._edges
        json.dump(self.graph.to_dict(), self.snapshot, ensure_ascii=False, indent=2)
        self.snapshot.flush()
        os.fsync(self.snapshot.fileno())
        self.staged = _identity(os.fstat(self.snapshot.fileno()))
        os.replace(self.tmp, self.path.name, src_dir_fd=self.parent_fd, dst_dir_fd=self.parent_fd)
        self.tmp = None
        os.fsync(self.parent_fd)
        if (
            _identity(os.stat(self.path.name, dir_fd=self.parent_fd, follow_symlinks=False)) != self.staged
            or _identity(os.fstat(self.snapshot.fileno())) != self.staged
        ):
            raise _projection_failure()
        self._check_lock()
        self._mint()
        return True

    def _mint(self):
        probe = os.open(
            self.scope.binding.lock_path.name, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=self.parent_fd
        )
        try:
            try:
                _fcntl.flock(probe, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                _fcntl.flock(probe, _fcntl.LOCK_UN)
                raise _projection_failure()
        finally:
            os.close(probe)
        after = dict(self.before)
        after[self.path] = self.staged
        after[self.scope.binding.lock_path] = self.lock_identity
        now = time.monotonic()
        self.receipt = _PublicationReceipt(
            self.scope,
            self.before,
            after,
            self.scope.chains,
            self.staged,
            self.lock_identity,
            self.created,
            self.snapshot,
            self.lock,
            self.parent_fd,
            PublicationProof(),
            os.getpid(),
            threading.get_ident(),
            now,
            now + 30.0,
            self.journal,
            self.nodes,
            self.edges,
        )
        self.scope.records.append(self.receipt)


@contextmanager
def _file_lock(lock_path: Path, timeout: float = GRAPH_LOCK_TIMEOUT, *, managed=None) -> Iterator[None]:
    """Acquire an exclusive advisory lock on *lock_path*.

    Blocking-with-timeout: if the lock cannot be acquired within *timeout*
    seconds a ``TimeoutError`` is raised (callers treat that as a failed
    write / skipped load, never as an unlocked write).  The OS releases the
    lock automatically if the process dies, so a crashed writer can never
    deadlock later writers.
    """
    if managed is not None:
        with _managed_reader_lock(lock_path, managed):
            yield None
        return
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_path, "a+b")  # noqa: PTH123 - file must be created next to snapshot
    try:
        if _fcntl is not None:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"timed out waiting for graph lock {lock_path}") from None
                    time.sleep(0.05)
            try:
                yield
            finally:
                _fcntl.flock(fh.fileno(), _fcntl.LOCK_UN)
        else:  # pragma: no cover - Windows fallback
            import msvcrt

            fh.seek(0, os.SEEK_END)
            if fh.tell() == 0:
                fh.write(b"\0")
                fh.flush()
            fh.seek(0)
            deadline = time.monotonic() + timeout
            while True:
                try:
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"timed out waiting for graph lock {lock_path}") from None
                    time.sleep(0.05)
            try:
                yield
            finally:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
    finally:
        fh.close()


def _cleanup_stale_tmp(snapshot_path: Path) -> None:
    """Remove leftover temp files for *snapshot_path*.

    MUST be called while holding the inter-process lock: any ``.tmp`` file
    for this snapshot that exists then is a leftover from a crashed writer
    (a live writer holds the lock), so removing it is safe.  Both the
    current unique-name scheme (``.<name>.*.tmp``) and the pre-PR-11 fixed
    name (``graph.json.tmp``) are cleaned up.
    """
    try:
        for leftover in snapshot_path.parent.glob(f".{snapshot_path.name}.*.tmp"):
            try:
                leftover.unlink(missing_ok=True)
            except OSError:
                pass
        legacy = snapshot_path.with_name(snapshot_path.name + ".tmp")
        try:
            legacy.unlink(missing_ok=True)
        except OSError:
            pass
    except OSError:
        pass


class _MalformedSnapshotError(ValueError):
    """Raised when an on-disk snapshot cannot be parsed/validated."""


class SimpleGraph:
    """Pure-Python in-memory graph engine.

    Stores nodes and edges in dicts and adjacency sets.
    Supports JSON serialization for persistence.
    """

    def __init__(self, snapshot_path: str | Path | None = None) -> None:
        self._nodes: dict[str, GraphNode] = {}
        self._edges: dict[str, dict[str, list[GraphEdge]]] = {}  # source -> target -> [edges]
        self._snapshot_path = Path(snapshot_path) if snapshot_path else None
        self._suspend_persistence = False
        # Pending local mutations not yet on disk (see module docstring).  The
        # journal is only maintained for snapshot-backed graphs; memory-only
        # graphs never persist so they never need one.
        self._journal: list[tuple[Any, ...]] = []
        # Set when from_dict() replaces the whole state: the next persist is a
        # full publish of the in-memory state, not a journal rebase.
        self._full_publish_pending = False
        # Serializes transactions on this instance within one process; the
        # file lock serializes across processes.
        self._thread_lock = threading.Lock()
        self._projection_binding = None

    @contextmanager
    def suspend_persistence(self) -> Iterator[None]:
        """Temporarily suspend snapshot writes (batch mutation support).

        Transactional: on ANY exception inside the with-block the in-memory
        ``_nodes``/``_edges`` AND the pending-mutation journal are restored
        to the state captured on entry and the exception is re-raised, so a
        failed batch never leaves partial mutations behind (Card 3b, SPEC
        scope 2). A deep copy is required — ``add_edge`` appends into
        nested lists, so a shallow dict copy would not restore them. Pair
        with ``save_snapshot()``.
        """
        snapshot_nodes = copy.deepcopy(self._nodes)
        snapshot_edges = copy.deepcopy(self._edges)
        snapshot_journal = list(self._journal)
        snapshot_publish = self._full_publish_pending
        self._suspend_persistence = True
        try:
            yield
        except Exception:
            self._nodes.clear()
            self._nodes.update(snapshot_nodes)
            self._edges.clear()
            self._edges.update(snapshot_edges)
            self._journal = snapshot_journal
            self._full_publish_pending = snapshot_publish
            raise
        finally:
            self._suspend_persistence = False

    # --- Node operations ---

    def add_node(
        self,
        id: str,
        type: str,
        name: str,
        attributes: dict[str, Any] | None = None,
    ) -> GraphNode:
        """Add a node to the graph.

        Args:
            id: Unique node identifier.
            type: Node type (e.g., "server", "project", "service").
            name: Human-readable node name.
            attributes: Optional dict of additional attributes.

        Returns:
            The created GraphNode.

        Raises:
            ValueError: If a node with the same id already exists.
        """
        if id in self._nodes:
            raise ValueError(f"Node '{id}' already exists")
        node = GraphNode(id=id, type=type, name=name, attributes=attributes or {})
        self._nodes[id] = node
        if self._snapshot_path is not None:
            self._journal.append(("add_node", id, type, name, node.attributes))
        self._persist_if_needed()
        return node

    def supports_owner_filter(self) -> bool:
        """True iff graph is empty or every node and edge has valid owners."""
        if not self._nodes and not any(self._edges.values()):
            return True
        if any(_owner_list(node.attributes) is None for node in self._nodes.values()):
            return False
        return all(
            _owner_list(edge.attributes) is not None
            for targets in self._edges.values()
            for group in targets.values()
            for edge in group
        )

    def merge_node_owners(self, node_id: str, owner: str) -> None:
        node = self._nodes.get(node_id)
        if node is None:
            raise KeyError(f"Node '{node_id}' not found")
        node.attributes[OWNER_ATTRIBUTE] = owner_merge(node.attributes, owner)
        if self._snapshot_path is not None:
            self._journal.append(("merge_node_owners", node_id, owner))
        self._persist_if_needed()

    def merge_edge_owners(self, source_id: str, target_id: str, relation: str, owner: str) -> None:
        matched = [
            edge
            for edge in self._edges.get(source_id, {}).get(target_id, ())
            if edge.relation == relation
        ]
        if not matched:
            raise KeyError(f"Edge {source_id}->{target_id} ({relation}) not found")
        for edge in matched:
            edge.attributes[OWNER_ATTRIBUTE] = owner_merge(edge.attributes, owner)
        if self._snapshot_path is not None:
            self._journal.append(
                ("merge_edge_owners", source_id, target_id, relation, owner)
            )
        self._persist_if_needed()

    def get_node(self, id: str) -> Optional[GraphNode]:
        """Get a node by id.

        Args:
            id: Node identifier.

        Returns:
            GraphNode if found, None otherwise.
        """
        return self._nodes.get(id)

    def delete_node(self, id: str) -> None:
        """Delete a node and all its edges.

        Args:
            id: Node identifier.

        Raises:
            KeyError: If the node doesn't exist.
        """
        if id not in self._nodes:
            raise KeyError(f"Node '{id}' not found")
        # Remove all edges involving this node
        self._edges.pop(id, None)
        for source in list(self._edges.keys()):
            self._edges[source].pop(id, None)
            if not self._edges[source]:
                del self._edges[source]
        del self._nodes[id]
        if self._snapshot_path is not None:
            self._journal.append(("delete_node", id))
        self._persist_if_needed()

    def get_all_nodes(
        self,
        *,
        scan_limit: int | None = None,
        partial: bool = False,
        owner_scope: str | None = None,
    ) -> list[GraphNode]:
        """Get all nodes in the graph.

        Returns:
            List of all GraphNode objects.
        """
        if owner_scope is not None:
            raw = 0
            visible_nodes: list[GraphNode] = []
            for node in self._nodes.values():
                raw += 1
                _charge_raw("nodes", raw)
                if not owner_visible(node.attributes, owner_scope):
                    continue
                visible_nodes.append(node)
            if partial:
                remaining = _remaining("nodes")
                limit = scan_limit if scan_limit is not None else remaining
                if limit is None:
                    raise ValueError("partial graph scan requires a node budget")
                nodes: list[GraphNode] = []
                for node in islice(visible_nodes, max(0, limit)):
                    _charge("nodes")
                    nodes.append(node)
                return nodes
            if scan_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
                if scan_limit is not None and len(visible_nodes) > scan_limit:
                    budget = _TRAVERSAL_BUDGET.get()
                    used = budget.nodes if budget is not None else 0
                    limit = budget.max_nodes if budget is not None else scan_limit
                    raise GraphBudgetExceeded("nodes", limit, used + len(visible_nodes))
                nodes = []
                for node in visible_nodes:
                    if scan_limit is not None and len(nodes) >= scan_limit:
                        budget = _TRAVERSAL_BUDGET.get()
                        limit = budget.max_nodes if budget is not None else scan_limit
                        used = budget.nodes if budget is not None else len(nodes)
                        raise GraphBudgetExceeded("nodes", limit, used + 1)
                    _charge("nodes")
                    nodes.append(node)
                return nodes
            return list(visible_nodes)
        if partial:
            remaining = _remaining("nodes")
            limit = scan_limit if scan_limit is not None else remaining
            if limit is None:
                raise ValueError("partial graph scan requires a node budget")
            nodes: list[GraphNode] = []
            for node in islice(self._nodes.values(), max(0, limit)):
                _charge("nodes")
                nodes.append(node)
            return nodes
        if scan_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
            if scan_limit is not None and len(self._nodes) > scan_limit:
                budget = _TRAVERSAL_BUDGET.get()
                used = budget.nodes if budget is not None else 0
                limit = budget.max_nodes if budget is not None else scan_limit
                raise GraphBudgetExceeded("nodes", limit, used + len(self._nodes))
            nodes: list[GraphNode] = []
            for node in self._nodes.values():
                if scan_limit is not None and len(nodes) >= scan_limit:
                    budget = _TRAVERSAL_BUDGET.get()
                    limit = budget.max_nodes if budget is not None else scan_limit
                    used = budget.nodes if budget is not None else len(nodes)
                    raise GraphBudgetExceeded("nodes", limit, used + 1)
                _charge("nodes")
                nodes.append(node)
            return nodes
        return list(self._nodes.values())

    def read_window(
        self,
        roots: tuple[str, ...],
        *,
        depth: int,
        direction: Literal["out", "both"],
        soft_deadline: float,
        hard_deadline: float,
        max_nodes: int = 500,
        max_edges: int = 1000,
        max_pairs: int = 100,
        max_depth: int = 4,
        clock: Callable[[], float] = time.monotonic,
        owner_scope: str | None = None,
    ) -> ReadWindow:
        """Collect a bounded immutable topology window without copying raw data."""
        if (
            type(roots) is not tuple
            or not 1 <= len(roots) <= 6
            or any(
                type(root) is not str or not root or len(root) > 8192 or len(root.encode("utf-8")) > 8192
                for root in roots
            )
            or direction not in {"out", "both"}
            or type(depth) is not int
            or type(max_depth) is not int
            or not 1 <= depth <= max_depth <= 4
            or any(
                type(value) is not int or not 0 <= value <= ceiling
                for value, ceiling in ((max_nodes, 500), (max_edges, 1000), (max_pairs, 100))
            )
            or not callable(clock)
            or (owner_scope is not None and (type(owner_scope) is not str or not owner_scope))
        ):
            raise ValueError("invalid graph read window")

        nodes: list[ReadNode] = []
        edges: list[ReadEdge] = []
        edge_pairs: set[tuple[str, str]] = set()
        frontier: list[str] = []
        queued: deque[tuple[str, int]] = deque()
        seen: set[str] = set()
        soft_stopped = False
        bucket_probes = 0

        def checkpoint() -> bool:
            nonlocal soft_stopped
            now = clock()
            if now >= hard_deadline:
                raise GraphReadDeadlineExceeded
            if now >= soft_deadline:
                soft_stopped = True
                return False
            return True

        def admit_node(node_id: str, level: int) -> bool:
            if node_id in seen:
                return True
            if not checkpoint():
                return False
            _charge("nodes")
            node = self._nodes.get(node_id)
            seen.add(node_id)
            if (
                not isinstance(node, GraphNode)
                or type(node.id) is not str
                or node.id != node_id
                or type(node.type) is not str
                or type(node.name) is not str
                or not node.id
                or not node.type
                or not node.name
                or len(node.name) > 8192
            ):
                return True
            try:
                if len(node.name.encode("utf-8")) > 8192:
                    return True
            except UnicodeError:
                return True
            if owner_scope is not None and not owner_visible(node.attributes, owner_scope):
                return True
            nodes.append(ReadNode(node.id, node.type, node.name))
            queued.append((node.id, level))
            return True

        with _bounded_traversal(max_nodes, max_edges, max_pairs, max_depth) as budget:
            if len(roots) == 2:
                if checkpoint():
                    _charge_pair()
                else:
                    return ReadWindow((), (), ReadWork(0, 0, 0, 0), False, True, ())
            for root in roots:
                if not admit_node(root, 0):
                    break
            while queued and not soft_stopped:
                current, level = queued.popleft()
                if level >= depth:
                    frontier.append(current)
                    continue

                targets = self._edges.get(current)
                if targets is not None:
                    if not checkpoint():
                        break
                    _charge("edges")
                    bucket_probes += 1
                    for target_id, entries in targets.items():
                        for entry in entries:
                            if not checkpoint():
                                break
                            _charge("edges")
                            if (
                                isinstance(entry, GraphEdge)
                                and entry.source_id == current
                                and entry.target_id == target_id
                                and type(target_id) is str
                                and target_id
                                and (owner_scope is None or _edge_visible(self, entry, owner_scope))
                            ):
                                pair = (current, target_id)
                                if pair not in edge_pairs:
                                    edge_pairs.add(pair)
                                    edges.append(ReadEdge(*pair))
                                if not admit_node(target_id, level + 1):
                                    break
                        if soft_stopped:
                            break
                if direction == "both" and not soft_stopped:
                    for source_id, targets in self._edges.items():
                        if not checkpoint():
                            break
                        _charge("edges")
                        bucket_probes += 1
                        if source_id == current or current not in targets:
                            continue
                        for entry in targets[current]:
                            if not checkpoint():
                                break
                            _charge("edges")
                            if (
                                isinstance(entry, GraphEdge)
                                and entry.source_id == source_id
                                and entry.target_id == current
                                and type(source_id) is str
                                and source_id
                                and (owner_scope is None or _edge_visible(self, entry, owner_scope))
                            ):
                                pair = (source_id, current)
                                if pair not in edge_pairs:
                                    edge_pairs.add(pair)
                                    edges.append(ReadEdge(*pair))
                                if not admit_node(source_id, level + 1):
                                    break
                        if soft_stopped:
                            break
            return ReadWindow(
                tuple(nodes),
                tuple(edges),
                ReadWork(budget.nodes, budget.edges, budget.pairs, bucket_probes),
                not soft_stopped and not queued and not frontier,
                soft_stopped,
                tuple(frontier),
            )

    # --- Edge operations ---

    def add_edge(
        self,
        source_id: str,
        target_id: str,
        relation: str,
        attributes: dict[str, Any] | None = None,
    ) -> GraphEdge:
        """Add a directed edge between two nodes.

        Args:
            source_id: Source node id.
            target_id: Target node id.
            relation: Relation type (e.g., "hosts", "uses", "connects_to").
            attributes: Optional dict of edge attributes.

        Returns:
            The created GraphEdge.

        Raises:
            KeyError: If source or target node doesn't exist.
        """
        if source_id not in self._nodes:
            raise KeyError(f"Source node '{source_id}' not found")
        if target_id not in self._nodes:
            raise KeyError(f"Target node '{target_id}' not found")

        owned = attributes or {}
        if graph_has_owner_metadata(self) and not _owner_list_valid(owned.get(OWNER_ATTRIBUTE)):
            owned = {**owned, OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]}
        edge = GraphEdge(
            source_id=source_id,
            target_id=target_id,
            relation=relation,
            attributes=owned,
        )

        if source_id not in self._edges:
            self._edges[source_id] = {}
        if target_id not in self._edges[source_id]:
            self._edges[source_id][target_id] = []
        self._edges[source_id][target_id].append(edge)
        if self._snapshot_path is not None:
            self._journal.append(("add_edge", source_id, target_id, relation, edge.attributes))
        self._persist_if_needed()

        return edge

    def get_edge(
        self,
        source_id: str,
        target_id: str,
        relation: str | None = None,
    ) -> Optional[GraphEdge]:
        """Get the first edge between two nodes, optionally filtered by relation.

        Args:
            source_id: Source node id.
            target_id: Target node id.
            relation: Optional relation filter. When provided, only edges with
                this relation are considered.

        Returns:
            First matching GraphEdge if any exist, None otherwise.
        """
        if source_id in self._edges and target_id in self._edges[source_id]:
            for edge in self._edges[source_id][target_id]:
                if relation is None or edge.relation == relation:
                    return edge
        return None

    def delete_edge(self, source_id: str, target_id: str) -> None:
        """Delete all edges between two nodes.

        Args:
            source_id: Source node id.
            target_id: Target node id.

        Raises:
            KeyError: If no edges exist between these nodes.
        """
        if source_id not in self._edges or target_id not in self._edges[source_id]:
            raise KeyError(f"Edge from '{source_id}' to '{target_id}' not found")
        del self._edges[source_id][target_id]
        if not self._edges[source_id]:
            del self._edges[source_id]
        if self._snapshot_path is not None:
            self._journal.append(("delete_edge", source_id, target_id))
        self._persist_if_needed()

    class StrictRelationProjectionError(Exception):
        CODES = frozenset(
            {
                "RELATION_PAYLOAD_INVALID",
                "RELATION_INVARIANT_FAILED",
                "RELATION_GRAPH_UNAVAILABLE",
                "RELATION_PROJECTION_LIMIT",
                "RELATION_PROJECTION_TIMEOUT",
                "RELATION_PERSISTENCE_FAILED",
                "RELATION_SNAPSHOT_INVALID",
                "RELATION_READBACK_FAILED",
            }
        )

        def __init__(self, code="Relation projection failed"):
            super().__init__(code if type(code) is str and code in self.CODES else "Relation projection failed")

    _RELATION_BYTES = 16777216

    def _relation_deadline(self, deadline):
        if time.monotonic() >= deadline:
            raise self.StrictRelationProjectionError("RELATION_PROJECTION_TIMEOUT")

    def _relation_arguments(self, s, t, k, live, sk, tk, deadline):
        import math

        if (
            any(type(v) is not str or not 1 <= len(v) <= 1024 for v in (s, t, k))
            or k not in ("supports", "contradicts", "derives")
            or type(live) is not bool
            or type(sk) is not str
            or sk not in ("fact", "belief")
            or type(tk) is not str
            or tk not in ("fact", "belief")
            or (s == t and sk != tk)
            or type(deadline) not in (float, int)
            or not math.isfinite(deadline)
        ):
            raise self.StrictRelationProjectionError("RELATION_PAYLOAD_INVALID")
        if (
            any(v.startswith(("rel_", "ent_", "proj_")) for v in (s, t))
            or len(json.dumps([s, t, k], ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > 1024
        ):
            raise self.StrictRelationProjectionError("RELATION_PAYLOAD_INVALID")
        self._relation_deadline(deadline)
        if self._projection_binding is None or self._snapshot_path is None or _PROJECTION_CALL.get() is None:
            raise self.StrictRelationProjectionError("RELATION_GRAPH_UNAVAILABLE")

    def _relation_chunks(self, value, depth=0):
        import math

        error = self.StrictRelationProjectionError
        if depth > 64:
            raise error("RELATION_PROJECTION_LIMIT")
        if type(value) is str:
            if len(value) > self._RELATION_BYTES:
                raise error("RELATION_PROJECTION_LIMIT")
            yield b'"'
            for i in range(0, len(value), 4096):
                yield json.dumps(value[i : i + 4096], ensure_ascii=False)[1:-1].encode("utf-8")
            yield b'"'
        elif value is None or type(value) is bool or type(value) is int or type(value) is float:
            if type(value) is int and value.bit_length() > 4096:
                raise error("RELATION_PROJECTION_LIMIT")
            if type(value) is float and not math.isfinite(value):
                raise error("RELATION_SNAPSHOT_INVALID")
            yield json.dumps(value, allow_nan=False).encode("ascii")
        elif type(value) in (list, dict):
            if len(value) > self._RELATION_BYTES:
                raise error("RELATION_PROJECTION_LIMIT")
            mapping = type(value) is dict
            yield b"{" if mapping else b"["
            for i, item in enumerate(value):
                if i:
                    yield b","
                if mapping:
                    if type(item) is not str:
                        raise error("RELATION_SNAPSHOT_INVALID")
                    yield from self._relation_chunks(item, depth + 1)
                    yield b":"
                    item = value[item]
                yield from self._relation_chunks(item, depth + 1)
            yield b"}" if mapping else b"]"
        else:
            raise error("RELATION_SNAPSHOT_INVALID")

    def _relation_size(self, value):
        total = 0
        for chunk in self._relation_chunks(value):
            total += len(chunk)
            if total > self._RELATION_BYTES:
                raise self.StrictRelationProjectionError("RELATION_PROJECTION_LIMIT")
        return total

    def _relation_preflight(self, s, t):
        error = self.StrictRelationProjectionError
        if self._suspend_persistence or self._full_publish_pending or self._journal:
            raise error("RELATION_GRAPH_UNAVAILABLE")
        if len(self._nodes) > 10000 or len(self._edges) > 10000 or len(self._edges.get(s, {}).get(t, ())) > 16:
            raise error("RELATION_PROJECTION_LIMIT")
        count = size = pairs = 0
        for node in self._nodes.values():
            size += self._relation_size(vars(node))
            if size > self._RELATION_BYTES:
                raise error("RELATION_PROJECTION_LIMIT")
        for targets in self._edges.values():
            pairs += len(targets)
            if pairs > 20000:
                raise error("RELATION_PROJECTION_LIMIT")
            for bucket in targets.values():
                count += len(bucket)
                if count > 20000:
                    raise error("RELATION_PROJECTION_LIMIT")
                for edge in bucket:
                    size += self._relation_size(vars(edge))
                    if size > self._RELATION_BYTES:
                        raise error("RELATION_PROJECTION_LIMIT")
        if len(self._edges.get(s, {}).get(t, ())) > 16:
            raise error("RELATION_PROJECTION_LIMIT")
        self._relation_size(self.to_dict())

    def _relation_raw(self, raw, s, t):
        error = self.StrictRelationProjectionError
        if (
            type(raw) is not dict
            or set(raw) != {"nodes", "edges"}
            or type(raw["nodes"]) is not dict
            or type(raw["edges"]) is not list
        ):
            raise error("RELATION_SNAPSHOT_INVALID")
        if len(raw["nodes"]) > 10000 or len(raw["edges"]) > 20000:
            raise error("RELATION_PROJECTION_LIMIT")
        pair = 0
        for edge in raw["edges"]:
            if type(edge) is not dict:
                raise error("RELATION_SNAPSHOT_INVALID")
            if (edge.get("source_id"), edge.get("target_id")) == (s, t):
                pair += 1
                if pair > 16:
                    raise error("RELATION_PROJECTION_LIMIT")
        self._relation_size(raw)
        return raw

    @staticmethod
    def _apply_claim_relation(graph, op):
        _, s, t, k, live, sk, tk = op
        error = SimpleGraph.StrictRelationProjectionError
        for ident, kind in ((s, sk), (t, tk)):
            node = graph._nodes.get(ident)
            if node is not None and node.type != kind:
                raise error("RELATION_INVARIANT_FAILED")
        bucket = graph._edges.get(s, {}).get(t, ())
        if len(bucket) > 16:
            raise error("RELATION_PROJECTION_LIMIT")
        stamp = graph_has_owner_metadata(graph)
        missing = {ident: kind for ident, kind in ((s, sk), (t, tk)) if ident not in graph._nodes}
        retained = [edge for edge in bucket if edge.relation != k]
        count = (
            sum(len(b) for targets in graph._edges.values() for b in targets.values())
            - len(bucket)
            + len(retained)
            + int(live)
        )
        if len(graph._nodes) + (len(missing) if live else 0) > 10000 or count > 20000 or len(retained) + int(live) > 16:
            raise error("RELATION_PROJECTION_LIMIT")
        if live:
            for ident, kind in missing.items():
                node_attributes = {OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]} if stamp else {}
                graph._nodes[ident] = GraphNode(ident, kind, "[MASKED]", node_attributes)
            edge_attributes = (
                {"canonical": True, OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]}
                if stamp
                else {"canonical": True}
            )
            retained.append(GraphEdge(s, t, k, edge_attributes))
        if retained:
            graph._edges.setdefault(s, {})[t] = retained
        elif s in graph._edges:
            graph._edges[s].pop(t, None)
            if not graph._edges[s]:
                graph._edges.pop(s)

    def reconcile_claim_relation(
        self,
        source_id: str,
        target_id: str,
        relation_type: str,
        *,
        live: bool,
        source_kind: str,
        target_kind: str,
        deadline: float,
    ) -> None:
        error = self.StrictRelationProjectionError
        try:
            self._relation_arguments(source_id, target_id, relation_type, live, source_kind, target_kind, deadline)
            op = ("reconcile_claim_relation", source_id, target_id, relation_type, live, source_kind, target_kind)
            self._persist_relation_snapshot_strict(op, deadline=deadline)
            self._relation_deadline(deadline)
        except Exception as exc:
            raise error(exc.args[0] if type(exc) is error else None) from None

    def verify_claim_relation(
        self,
        source_id: str,
        target_id: str,
        relation_type: str,
        *,
        live: bool,
        source_kind: str,
        target_kind: str,
        deadline: float,
    ) -> None:
        error = self.StrictRelationProjectionError
        try:
            self._relation_arguments(source_id, target_id, relation_type, live, source_kind, target_kind, deadline)
            binding = self._projection_binding
            failure = None
            with self._thread_lock, _managed_reader_lock(binding.lock_path, binding):
                try:
                    self._relation_deadline(deadline)
                    self._relation_preflight(source_id, target_id)
                    parent = _pin_parent(binding.path)
                    try:
                        raw = self._read_relation_snapshot_strict(
                            parent, binding.path, binding.state[0][binding.path], source_id, target_id
                        )
                    finally:
                        parent.close()
                    if raw != self.to_dict():
                        raise error("RELATION_READBACK_FAILED")
                    self._verify_relation_tuple(
                        raw, source_id, target_id, relation_type, live, source_kind, target_kind
                    )
                except Exception as exc:
                    failure = error(exc.args[0] if type(exc) is error else None)
            if failure:
                raise failure
            self._relation_deadline(deadline)
        except Exception as exc:
            raise error(exc.args[0] if type(exc) is error else None) from None

    def _verify_relation_tuple(self, raw, s, t, k, live, sk, tk):
        matches = [e for e in raw["edges"] if (e["source_id"], e["target_id"], e["relation"]) == (s, t, k)]
        if len(matches) != int(live):
            raise self.StrictRelationProjectionError("RELATION_READBACK_FAILED")
        if live:
            edge_attributes = matches[0]["attributes"]
            if edge_attributes not in (
                {"canonical": True},
                {"canonical": True, OWNER_ATTRIBUTE: [UNCLASSIFIED_OWNER]},
            ):
                raise self.StrictRelationProjectionError("RELATION_READBACK_FAILED")
        for ident, kind in ((s, sk), (t, tk)):
            node = raw["nodes"].get(ident)
            if (live and node is None) or (node is not None and node["type"] != kind):
                raise self.StrictRelationProjectionError("RELATION_INVARIANT_FAILED")

    # --- Neighbor traversal ---

    def get_neighbors(
        self,
        node_id: str,
        relation: str | None = None,
        *,
        edge_limit: int | None = None,
        partial: bool = False,
        owner_scope: str | None = None,
    ) -> list[tuple[GraphNode, GraphEdge]]:
        """Get all neighbors of a node, optionally filtered by relation.

        Args:
            node_id: Node id to find neighbors for.
            relation: Optional relation type filter.

        Returns:
            List of (neighbor_node, edge) tuples.
        """
        if owner_scope is not None:
            if node_id not in self._nodes or not _node_visible(self, node_id, owner_scope):
                return []
            if edge_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
                return self._get_neighbors_bounded(
                    node_id, relation, edge_limit, partial=partial, owner_scope=owner_scope
                )
            neighbors: list[tuple[GraphNode, GraphEdge]] = []
            raw = 0
            if node_id in self._edges:
                for target_id, edges in self._edges[node_id].items():
                    for edge in edges:
                        raw += 1
                        _charge_raw("edges", raw)
                        if relation is not None and edge.relation != relation:
                            continue
                        if not _edge_visible(self, edge, owner_scope):
                            continue
                        target_node = self._nodes.get(target_id)
                        if target_node is not None:
                            neighbors.append((target_node, edge))
            for source_id, targets in self._edges.items():
                if source_id == node_id:
                    continue
                if node_id in targets:
                    for edge in targets[node_id]:
                        raw += 1
                        _charge_raw("edges", raw)
                        if relation is not None and edge.relation != relation:
                            continue
                        if not _edge_visible(self, edge, owner_scope):
                            continue
                        source_node = self._nodes.get(source_id)
                        if source_node is not None:
                            neighbors.append((source_node, edge))
            return neighbors
        if edge_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
            return self._get_neighbors_bounded(node_id, relation, edge_limit, partial=partial)
        if node_id not in self._nodes:
            return []

        neighbors: list[tuple[GraphNode, GraphEdge]] = []
        if node_id in self._edges:
            for target_id, edges in self._edges[node_id].items():
                for edge in edges:
                    if relation is None or edge.relation == relation:
                        target_node = self._nodes.get(target_id)
                        if target_node is not None:
                            neighbors.append((target_node, edge))

        # Also check for incoming edges (reverse direction)
        for source_id, targets in self._edges.items():
            if source_id == node_id:
                continue
            if node_id in targets:
                for edge in targets[node_id]:
                    if relation is None or edge.relation == relation:
                        source_node = self._nodes.get(source_id)
                        if source_node is not None:
                            neighbors.append((source_node, edge))

        return neighbors

    def _get_neighbors_bounded(
        self,
        node_id: str,
        relation: str | None,
        edge_limit: int | None,
        *,
        partial: bool = False,
        owner_scope: str | None = None,
    ) -> list[tuple[GraphNode, GraphEdge]]:
        if partial:
            return self._get_neighbors_partial(node_id, relation, edge_limit, owner_scope=owner_scope)
        if node_id not in self._nodes:
            return []
        neighbors: list[tuple[GraphNode, GraphEdge]] = []
        inspected = 0
        raw = 0

        def inspect(edge: GraphEdge, neighbor_id: str) -> None:
            nonlocal inspected, raw
            if owner_scope is not None:
                raw += 1
                _charge_raw("edges", raw)
                if not isinstance(edge, GraphEdge):
                    return
                neighbor_node = self._nodes.get(neighbor_id)
                if not _edge_visible(self, edge, owner_scope):
                    return
                if neighbor_node is None or not owner_visible(neighbor_node.attributes, owner_scope):
                    return
                inspected += 1
                if edge_limit is not None and inspected > edge_limit:
                    budget = _TRAVERSAL_BUDGET.get()
                    used = budget.edges if budget is not None else inspected - 1
                    limit = budget.max_edges if budget is not None else edge_limit
                    raise GraphBudgetExceeded("edges", limit, used + 1)
                _charge("edges")
                if relation is not None and edge.relation != relation:
                    return
                neighbors.append((neighbor_node, edge))
                return
            inspected += 1
            if edge_limit is not None and inspected > edge_limit:
                budget = _TRAVERSAL_BUDGET.get()
                used = budget.edges if budget is not None else inspected - 1
                limit = budget.max_edges if budget is not None else edge_limit
                raise GraphBudgetExceeded("edges", limit, used + 1)
            _charge("edges")
            if not isinstance(edge, GraphEdge):
                return
            if relation is not None and edge.relation != relation:
                return
            neighbor_node = self._nodes.get(neighbor_id)
            if neighbor_node is not None:
                neighbors.append((neighbor_node, edge))

        if node_id in self._edges:
            for target_id, edges in self._edges[node_id].items():
                for edge in edges:
                    inspect(edge, target_id)
        for source_id, targets in self._edges.items():
            if source_id == node_id:
                continue
            if node_id in targets:
                for edge in targets[node_id]:
                    inspect(edge, source_id)
        return neighbors

    def _get_neighbors_partial(
        self,
        node_id: str,
        relation: str | None,
        edge_limit: int | None,
        *,
        owner_scope: str | None = None,
    ) -> list[tuple[GraphNode, GraphEdge]]:
        if owner_scope is not None:
            if node_id not in self._nodes or not _node_visible(self, node_id, owner_scope):
                return []
            neighbors: list[tuple[GraphNode, GraphEdge]] = []
            inspected = 0
            raw = 0

            def visible_charged(items):
                nonlocal inspected
                iterator = iter(items)
                while (edge_limit is None or inspected < edge_limit) and _remaining("edges") != 0:
                    try:
                        item = next(iterator)
                    except StopIteration:
                        return
                    _charge("edges")
                    inspected += 1
                    yield item

            outgoing: list[tuple[str, list[GraphEdge]]] = []
            for target_id, edges in self._edges.get(node_id, {}).items():
                raw += 1
                _charge_raw("edges", raw)
                visible_edges: list[GraphEdge] = []
                for edge in edges:
                    raw += 1
                    _charge_raw("edges", raw)
                    if isinstance(edge, GraphEdge) and _edge_visible(self, edge, owner_scope):
                        visible_edges.append(edge)
                if visible_edges:
                    outgoing.append((target_id, visible_edges))
            incoming: list[tuple[str, list[GraphEdge]]] = []
            for source_id, targets in self._edges.items():
                if source_id == node_id:
                    continue
                if node_id in targets:
                    raw += 1
                    _charge_raw("edges", raw)
                    visible_edges = []
                    for edge in targets[node_id]:
                        raw += 1
                        _charge_raw("edges", raw)
                        if isinstance(edge, GraphEdge) and _edge_visible(self, edge, owner_scope):
                            visible_edges.append(edge)
                    if visible_edges:
                        incoming.append((source_id, visible_edges))
            for target_id, edges in visible_charged(outgoing):
                for edge in visible_charged(edges):
                    if relation is None or edge.relation == relation:
                        neighbors.append((self._nodes[target_id], edge))
                    if (edge_limit is not None and inspected >= edge_limit) or _remaining("edges") == 0:
                        return neighbors
            for source_id, targets in visible_charged(incoming):
                for edge in visible_charged(targets):
                    if relation is None or edge.relation == relation:
                        neighbors.append((self._nodes[source_id], edge))
                    if (edge_limit is not None and inspected >= edge_limit) or _remaining("edges") == 0:
                        return neighbors
            return neighbors
        if node_id not in self._nodes:
            return []
        neighbors: list[tuple[GraphNode, GraphEdge]] = []
        inspected = 0

        def charged(items):
            nonlocal inspected
            iterator = iter(items)
            while (edge_limit is None or inspected < edge_limit) and _remaining("edges") != 0:
                try:
                    item = next(iterator)
                except StopIteration:
                    return
                _charge("edges")
                inspected += 1
                yield item

        def inspect(edge: GraphEdge, neighbor_id: str) -> None:
            if not isinstance(edge, GraphEdge):
                return
            if relation is not None and edge.relation != relation:
                return
            neighbor_node = self._nodes.get(neighbor_id)
            if neighbor_node is not None:
                neighbors.append((neighbor_node, edge))

        for target_id, edges in charged(self._edges.get(node_id, {}).items()):
            for edge in charged(edges):
                inspect(edge, target_id)
                if (edge_limit is not None and inspected >= edge_limit) or _remaining("edges") == 0:
                    return neighbors

        for source_id, targets in charged(self._edges.items()):
            if source_id == node_id:
                continue
            if node_id in targets:
                for edge in charged(targets[node_id]):
                    inspect(edge, source_id)
                    if (edge_limit is not None and inspected >= edge_limit) or _remaining("edges") == 0:
                        return neighbors
        return neighbors

    # --- Pathfinding ---

    def find_path(
        self,
        source_id: str,
        target_id: str,
        max_depth: int = 4,
        *,
        node_limit: int | None = None,
        owner_scope: str | None = None,
    ) -> list[list[GraphNode]]:
        """Find all simple paths between two nodes up to max_depth.

        Uses BFS over (current node, path-so-far) states, so paths are
        returned shortest-first. The visited set is PER PATH (the current
        path's own nodes), never shared across frontier branches: a shared
        ``visited`` set silently drops alternative routes in diamond-shaped
        graphs (Astra audit, PROV-6). Because each branch only follows nodes
        not already on its own path, every returned path is a simple path
        and cyclic graphs cannot loop forever.

        Args:
            source_id: Starting node id.
            target_id: Target node id.
            max_depth: Maximum path length in edges (default 4).

        Returns:
            List of simple paths, where each path is a list of GraphNode
            objects ordered from source to target.
        """
        if owner_scope is not None:
            if source_id not in self._nodes or target_id not in self._nodes:
                return []
            if not _node_visible(self, source_id, owner_scope) or not _node_visible(
                self, target_id, owner_scope
            ):
                return []
            if node_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
                return self._find_path_bounded(
                    source_id, target_id, max_depth, node_limit, owner_scope=owner_scope
                )
            if source_id == target_id:
                return [[self._nodes[source_id]]]
            queue: deque[tuple[str, tuple[str, ...]]] = deque([(source_id, (source_id,))])
            paths: list[list[GraphNode]] = []
            raw = 0
            while queue:
                current, path = queue.popleft()
                if len(path) - 1 >= max_depth:
                    continue
                for target_id_candidate, entries in self._edges.get(current, {}).items():
                    if target_id_candidate in path:
                        continue
                    visible_edge = False
                    for edge in entries:
                        raw += 1
                        _charge_raw("edges", raw)
                        if _edge_visible(self, edge, owner_scope):
                            visible_edge = True
                    if not visible_edge:
                        continue
                    if target_id_candidate not in self._nodes or not _node_visible(
                        self, target_id_candidate, owner_scope
                    ):
                        continue
                    new_path = path + (target_id_candidate,)
                    if target_id_candidate == target_id:
                        paths.append([self._nodes[nid] for nid in new_path])
                    elif len(new_path) - 1 < max_depth:
                        queue.append((target_id_candidate, new_path))
            return paths
        if node_limit is not None or _TRAVERSAL_BUDGET.get() is not None:
            return self._find_path_bounded(source_id, target_id, max_depth, node_limit)

        if source_id not in self._nodes or target_id not in self._nodes:
            return []

        if source_id == target_id:
            return [[self._nodes[source_id]]]

        # BFS over (node, simple-path-so-far) states.
        queue: deque[tuple[str, tuple[str, ...]]] = deque([(source_id, (source_id,))])
        paths: list[list[GraphNode]] = []

        while queue:
            current, path = queue.popleft()
            if len(path) - 1 >= max_depth:
                continue

            for target_id_candidate in self._edges.get(current, ()):
                # Per-path visited: a node already on THIS path would make a
                # cycle; it is allowed on other paths (diamond alternatives).
                if target_id_candidate in path:
                    continue
                new_path = path + (target_id_candidate,)
                if target_id_candidate == target_id:
                    paths.append([self._nodes[nid] for nid in new_path])
                elif len(new_path) - 1 < max_depth:
                    queue.append((target_id_candidate, new_path))

        return paths

    def _find_path_bounded(
        self,
        source_id: str,
        target_id: str,
        max_depth: int,
        node_limit: int | None,
        *,
        owner_scope: str | None = None,
    ) -> list[list[GraphNode]]:
        if owner_scope is not None:
            if source_id not in self._nodes or target_id not in self._nodes:
                return []
            if not _node_visible(self, source_id, owner_scope) or not _node_visible(
                self, target_id, owner_scope
            ):
                return []
            budget = _TRAVERSAL_BUDGET.get()
            if budget is None:
                with _bounded_traversal(node_limit, 1000, 100, max_depth):
                    return self._find_path_bounded(
                        source_id, target_id, max_depth, node_limit, owner_scope=owner_scope
                    )

            local_nodes = 0
            raw = 0

            def charge_node() -> None:
                nonlocal local_nodes
                if node_limit is not None and local_nodes >= node_limit:
                    raise GraphBudgetExceeded("nodes", budget.max_nodes, budget.nodes + 1)
                local_nodes += 1
                _charge("nodes")

            charge_node()
            if source_id == target_id:
                return [[self._nodes[source_id]]]
            queue: deque[tuple[str, tuple[str, ...]]] = deque([(source_id, (source_id,))])
            paths: list[list[GraphNode]] = []
            while queue:
                current, path = queue.popleft()
                depth = len(path) - 1
                for candidate, entries in self._edges.get(current, {}).items():
                    eligible = (
                        candidate not in path
                        and candidate in self._nodes
                        and _node_visible(self, candidate, owner_scope)
                    )
                    charged_node = False
                    for _edge in entries:
                        raw += 1
                        _charge_raw("edges", raw)
                        if not eligible or not _edge_visible(self, _edge, owner_scope):
                            continue
                        if not charged_node:
                            charge_node()
                            charged_node = True
                        _charge("edges")
                        if depth >= max_depth:
                            raise GraphBudgetExceeded("depth", max_depth, max_depth + 1)
                    if not charged_node:
                        continue
                    new_path = path + (candidate,)
                    if candidate == target_id:
                        paths.append([self._nodes[nid] for nid in new_path])
                    else:
                        queue.append((candidate, new_path))
            return paths
        if source_id not in self._nodes or target_id not in self._nodes:
            return []
        budget = _TRAVERSAL_BUDGET.get()
        if budget is None:
            with _bounded_traversal(node_limit, 1000, 100, max_depth):
                return self._find_path_bounded(source_id, target_id, max_depth, node_limit)

        local_nodes = 0

        def charge_node() -> None:
            nonlocal local_nodes
            if node_limit is not None and local_nodes >= node_limit:
                raise GraphBudgetExceeded("nodes", budget.max_nodes, budget.nodes + 1)
            local_nodes += 1
            _charge("nodes")

        charge_node()
        if source_id == target_id:
            return [[self._nodes[source_id]]]
        queue: deque[tuple[str, tuple[str, ...]]] = deque([(source_id, (source_id,))])
        paths: list[list[GraphNode]] = []
        while queue:
            current, path = queue.popleft()
            depth = len(path) - 1
            for candidate, entries in self._edges.get(current, {}).items():
                eligible = candidate not in path and candidate in self._nodes
                charged_node = False
                for _edge in entries:
                    if eligible and not charged_node:
                        charge_node()
                        charged_node = True
                    _charge("edges")
                    if eligible and depth >= max_depth:
                        raise GraphBudgetExceeded("depth", max_depth, max_depth + 1)
                if not charged_node:
                    continue
                new_path = path + (candidate,)
                if candidate == target_id:
                    paths.append([self._nodes[nid] for nid in new_path])
                else:
                    queue.append((candidate, new_path))
        return paths

    # --- Search ---

    def search_by_type(self, type: str) -> list[GraphNode]:
        """Find all nodes of a given type.

        Args:
            type: Node type to filter by.

        Returns:
            List of matching GraphNode objects.
        """
        return [n for n in self._nodes.values() if n.type == type]

    def search_by_relation(self, relation: str, *, owner_scope: str | None = None) -> list[GraphEdge]:
        """Find all edges with a given relation.

        Args:
            relation: Relation type to filter by.

        Returns:
            List of matching GraphEdge objects.
        """
        edges: list[GraphEdge] = []
        if owner_scope is not None:
            raw = 0
            for targets in self._edges.values():
                for edge_list in targets.values():
                    for edge in edge_list:
                        raw += 1
                        _charge_raw("edges", raw)
                        if edge.relation == relation and _edge_visible(self, edge, owner_scope):
                            edges.append(edge)
            return edges
        for targets in self._edges.values():
            for edge_list in targets.values():
                for edge in edge_list:
                    if edge.relation == relation:
                        edges.append(edge)
        return edges

    # --- Serialization ---

    def to_dict(self) -> dict[str, Any]:
        """Serialize graph to a JSON-compatible dict.

        Returns:
            Dict with "nodes" and "edges" keys.
        """
        return {
            "nodes": {
                nid: {
                    "id": n.id,
                    "type": n.type,
                    "name": n.name,
                    "attributes": n.attributes,
                }
                for nid, n in self._nodes.items()
            },
            "edges": [
                {
                    "source_id": e.source_id,
                    "target_id": e.target_id,
                    "relation": e.relation,
                    "attributes": e.attributes,
                }
                for targets in self._edges.values()
                for edge_list in targets.values()
                for e in edge_list
            ],
        }

    def from_dict(self, data: dict[str, Any]) -> None:
        """Load graph state from a dict (inverse of to_dict).

        VALIDATES THE FULL SNAPSHOT FIRST and only then replaces the current
        state: a malformed snapshot (bad shape, dangling edge, duplicate id,
        ...) raises ``ValueError`` and leaves the existing graph untouched
        (PR-11 / PROV-5). On a snapshot-backed graph the replacement is
        published to disk as one locked, atomic full-state write.

        Args:
            data: Dict with "nodes" and "edges" keys.

        Raises:
            ValueError: If *data* is not a valid full graph snapshot.
        """
        nodes, edges = self._build_state_from(data)
        self._swap_state(nodes, edges)
        self._journal = []
        self._full_publish_pending = self._snapshot_path is not None
        if self._snapshot_path is not None:
            # Full-state publish under the inter-process lock.
            self._persist_snapshot()

    def load_snapshot(self, path: str | Path | None = None) -> None:
        """Load graph state from a JSON snapshot file if it exists.

        Reads under the inter-process lock so a concurrent writer can never
        be observed mid-transaction.  A missing file, unparseable JSON, or a
        structurally invalid snapshot is logged and leaves the current
        in-memory state untouched (never partially loaded, PR-11 / PROV-5).
        """
        snapshot_path = Path(path) if path is not None else self._snapshot_path
        if snapshot_path is None:
            return
        if not snapshot_path.exists():
            return
        if self._same_projection_path(snapshot_path):
            return self._managed_read(self._projection_binding.path)
        lock_path = _snapshot_lock_path(snapshot_path)
        try:
            with _file_lock(lock_path):
                try:
                    text = snapshot_path.read_text(encoding="utf-8")
                except OSError as exc:
                    logger.warning("Failed to read graph snapshot %s: %s", snapshot_path, exc)
                    return
                try:
                    data = json.loads(text)
                except Exception:
                    logger.exception("Failed to load graph snapshot from %s", snapshot_path)
                    return
        except TimeoutError:
            logger.exception("Timed out waiting for graph lock %s", lock_path)
            return
        except OSError as exc:
            # Lock file could not be created (e.g. read-only data dir) —
            # fall back to an unlocked read. Writes are atomic (unique tmp +
            # os.replace), so a reader can never observe torn JSON.
            logger.warning("Could not lock %s (%s); reading snapshot without lock", lock_path, exc)
            try:
                text = snapshot_path.read_text(encoding="utf-8")
                data = json.loads(text)
            except Exception:
                logger.exception("Failed to load graph snapshot from %s", snapshot_path)
                return

        try:
            nodes, edges = self._build_state_from(data)
        except ValueError:
            logger.exception(
                "Refusing to load malformed graph snapshot %s — current graph unchanged",
                snapshot_path,
            )
            return
        self._swap_state(nodes, edges)
        self._journal = []
        self._full_publish_pending = False

    def save_snapshot(self, path: str | Path | None = None) -> None:
        """Write the graph state to a JSON snapshot file.

        Without *path* this flushes pending mutations through the locked
        rebase transaction (see module docstring).  With an explicit *path*
        the current in-memory state is exported to that file atomically.
        """
        snapshot_path = Path(path) if path is not None else self._snapshot_path
        if snapshot_path is None:
            return
        if path is None:
            self._persist_snapshot()
        else:
            self._export_snapshot(snapshot_path)

    def _persist_if_needed(self) -> None:
        if self._suspend_persistence:
            return
        self._persist_snapshot()

    def _same_projection_path(self, snapshot_path):
        binding = self._projection_binding
        return binding is not None and Path(os.path.abspath(snapshot_path)) == binding.path

    def _projection_evidence(self):
        from memory_server.runtime.runtime_manager import _evidence

        return _evidence(tuple(self._projection_binding.state[0]))

    def _managed_read(self, snapshot_path):
        try:
            binding = self._projection_binding
            with _file_lock(_snapshot_lock_path(snapshot_path), managed=binding):
                parent = _pin_parent(snapshot_path)
                try:
                    fd = os.open(
                        snapshot_path.name,
                        os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                        dir_fd=parent,
                    )
                    with os.fdopen(fd, "r", encoding="utf-8") as fh:
                        if _identity(os.fstat(fh.fileno())) != binding.state[0][snapshot_path]:
                            raise _projection_failure()
                        nodes, edges = self._build_state_from(json.load(fh))
                finally:
                    parent.close()
            self._swap_state(nodes, edges)
        except Exception:
            raise _projection_failure() from None

    def _snapshot_publication(self, snapshot_path, *, call_scope):
        return _SnapshotPublication(self, snapshot_path, call_scope).entered()

    def _managed_persist(self, snapshot_path, *, export=False):
        binding = self._projection_binding
        snapshot_path = binding.path
        scope = _PROJECTION_CALL.get()
        direct = scope is None
        token = None
        if direct:
            if threading.get_ident() != binding.loop_thread:
                raise _projection_failure()
            scope = binding.manager._prepare_projection_call(binding, native=False)
            token = _PROJECTION_CALL.set(scope)
        try:
            with self._snapshot_publication(snapshot_path, call_scope=scope) as publication:
                publication.journal = tuple(self._journal)
                if not export and not self._full_publish_pending:
                    fresh = publication.read()
                    merged = SimpleGraph()
                    if fresh is not None:
                        merged._nodes, merged._edges = fresh
                    for op in publication.journal:
                        self._replay_op(merged, op)
                    self._nodes, self._edges = merged._nodes, merged._edges
                self._write_snapshot(snapshot_path)
            if direct:
                receipt = scope.records[-1]
                binding.manager.refresh_projection_identity(
                    binding.descriptor, receipt=receipt, proof=scope.proof or receipt.proof
                )
        except BaseException:
            if direct:
                binding.manager._abort_projection_call(scope)
            raise
        finally:
            if token is not None:
                _PROJECTION_CALL.reset(token)

    def _persist_snapshot(self) -> None:
        """Flush this graph to its snapshot path (locked transaction).

        Modes:
        * ``_full_publish_pending`` (set by ``from_dict``): publish the
          in-memory state as-is under the lock (whole-state replacement).
        * pending journal: lock -> reload fresh on-disk state -> replay the
          journal onto it -> write unique tmp -> atomic replace -> refresh
          in-memory state to the merged result.
        * nothing pending: nothing to write; resync memory from disk so a
          bare ``save_snapshot()`` can never publish a stale generation.
        """
        snapshot_path = self._snapshot_path
        if snapshot_path is None:
            return

        if self._projection_binding is not None:
            if self._full_publish_pending or self._journal:
                return self._managed_persist(snapshot_path)
            if snapshot_path.exists():
                return self._managed_read(snapshot_path)
            return

        if self._full_publish_pending:
            self._full_publish_pending = False
            try:
                with self._thread_lock:
                    with _file_lock(_snapshot_lock_path(snapshot_path)):
                        _cleanup_stale_tmp(snapshot_path)
                        self._write_snapshot(snapshot_path)
            except Exception:
                logger.error("Failed to publish graph snapshot to %s: %s", snapshot_path, "E_GRAPH_BACKEND")
            return

        if not self._journal:
            self._resync_from_disk(snapshot_path)
            return

        try:
            with self._thread_lock:
                with _file_lock(_snapshot_lock_path(snapshot_path)):
                    if snapshot_path.exists():
                        try:
                            fresh = self._read_state_file(snapshot_path)
                        except _MalformedSnapshotError:
                            # Never clobber a corrupt file with a rebase that
                            # silently drops its content.
                            logger.error(
                                "Refusing to overwrite malformed snapshot %s — "
                                "keeping file and pending mutations for retry: %s",
                                snapshot_path,
                                "E_GRAPH_BACKEND",
                            )
                            return
                    else:
                        fresh = None

                    # Merge fresh disk state with this instance's journal.
                    merged = SimpleGraph()
                    if fresh is not None:
                        merged._nodes, merged._edges = fresh
                    for op in self._journal:
                        self._replay_op(merged, op)

                    # Refresh memory to the merged truth BEFORE writing so a
                    # failure still leaves memory == disk + pending journal.
                    self._nodes, self._edges = merged._nodes, merged._edges
                    _cleanup_stale_tmp(snapshot_path)
                    # Treat only an explicit False (failed write) as failure:
                    # subclasses that override _write_snapshot for counting may
                    # return None after a successful super() call.
                    if self._write_snapshot(snapshot_path) is not False:
                        self._journal = []
        except Exception:
            logger.error("Failed to persist graph snapshot to %s: %s", snapshot_path, "E_GRAPH_BACKEND")

    def _resync_from_disk(self, snapshot_path: Path) -> None:
        """Refresh in-memory state from disk when nothing local is pending."""
        if not snapshot_path.exists():
            return
        if self._projection_binding is not None:
            return self._managed_read(snapshot_path)
        try:
            with _file_lock(_snapshot_lock_path(snapshot_path)):
                try:
                    data = json.loads(snapshot_path.read_text(encoding="utf-8"))
                except Exception:
                    return
                nodes, edges = self._build_state_from(data)
            self._swap_state(nodes, edges)
            self._journal = []
        except Exception:
            logger.error("Failed to resync graph state from %s: %s", snapshot_path, "E_GRAPH_BACKEND")

    def _export_snapshot(self, snapshot_path: Path) -> None:
        """Atomic export of the current in-memory state to *snapshot_path*."""
        if self._same_projection_path(snapshot_path):
            return self._managed_persist(snapshot_path, export=True)
        try:
            with self._thread_lock:
                with _file_lock(_snapshot_lock_path(snapshot_path)):
                    _cleanup_stale_tmp(snapshot_path)
                    self._write_snapshot(snapshot_path)
        except Exception:
            logger.exception("Failed to export graph snapshot to %s", snapshot_path)

    @classmethod
    def validate_snapshot(cls, path: Path) -> GraphValidation:
        """Validate a snapshot with bounded, no-follow, read-only I/O."""
        snapshot_path = Path(path).absolute()
        try:
            for parent in reversed(snapshot_path.parents):
                if parent.is_symlink():
                    raise ValueError(f"{snapshot_path}: symlink parent is not allowed")
            file_info = snapshot_path.lstat()
            if file_info.st_size > _MAX_SNAPSHOT_BYTES:
                raise ValueError(f"{snapshot_path}: exceeds maximum snapshot size of {_MAX_SNAPSHOT_BYTES} bytes")
            if not snapshot_path.is_file():
                raise ValueError(f"{snapshot_path}: snapshot is not a regular file")
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            with os.fdopen(os.open(snapshot_path, flags), "rb") as stream:
                raw = stream.read(_MAX_SNAPSHOT_BYTES + 1)
            if len(raw) > _MAX_SNAPSHOT_BYTES:
                raise ValueError(f"{snapshot_path}: exceeds maximum snapshot size of {_MAX_SNAPSHOT_BYTES} bytes")
            data = json.loads(raw.decode("utf-8"))
            nodes, edges = cls._build_state_from(data)
            node_parts = [
                json.dumps(
                    {"id": node.id, "type": node.type, "name": node.name, "attributes": node.attributes},
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")
                for node in sorted(nodes.values(), key=lambda item: item.id)
            ]
            edge_values = [edge for targets in edges.values() for edge_list in targets.values() for edge in edge_list]
            edge_parts = [
                json.dumps(
                    {
                        "source_id": edge.source_id,
                        "target_id": edge.target_id,
                        "relation": edge.relation,
                        "attributes": edge.attributes,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")
                for edge in sorted(
                    edge_values,
                    key=lambda item: (
                        item.source_id,
                        item.target_id,
                        item.relation,
                        json.dumps(item.attributes, sort_keys=True),
                    ),
                )
            ]
            return GraphValidation(
                valid=True,
                node_count=len(nodes),
                edge_count=len(edge_values),
                node_digest=hashlib.sha256(b"".join(node_parts)).hexdigest(),
                edge_digest=hashlib.sha256(b"".join(edge_parts)).hexdigest(),
            )
        except Exception as exc:
            return GraphValidation(valid=False, error=str(exc))

    def _read_state_file(self, snapshot_path: Path) -> tuple[dict, dict]:
        """Read and fully validate a snapshot file.

        Returns:
            (nodes, edges) built from the file.

        Raises:
            _MalformedSnapshotError: if the file is missing, unparseable, or not
                a valid full graph state.
        """
        try:
            text = snapshot_path.read_text(encoding="utf-8")
            data = json.loads(text)
            return self._build_state_from(data)
        except _MalformedSnapshotError:
            raise
        except Exception as exc:
            raise _MalformedSnapshotError(f"{snapshot_path}: E_GRAPH_BACKEND") from exc

    @staticmethod
    def _build_state_from(data: Any) -> tuple[dict[str, GraphNode], dict[str, dict[str, list[GraphEdge]]]]:
        """Validate *data* and build fresh node/edge structures from it.

        This is the single validation path for ``from_dict``, snapshot
        loads, and journal rebase reads: the whole snapshot is checked
        BEFORE anything touches the live graph, so a malformed snapshot can
        never leave (or replace) a partially loaded state.

        Raises:
            ValueError: on any structural problem.
        """
        if not isinstance(data, dict):
            raise ValueError(f"graph snapshot must be a dict, got {type(data).__name__}")
        nodes_raw = data.get("nodes", {}) or {}
        if not isinstance(nodes_raw, dict):
            raise ValueError(f"'nodes' must be a dict, got {type(nodes_raw).__name__}")
        edges_raw = data.get("edges", []) or []
        if not isinstance(edges_raw, list):
            raise ValueError(f"'edges' must be a list, got {type(edges_raw).__name__}")

        nodes: dict[str, GraphNode] = {}
        for key, ndata in nodes_raw.items():
            if not isinstance(key, str):
                raise ValueError(f"node key {key!r}: expected string, got {type(key).__name__}")
            if not isinstance(ndata, dict):
                raise ValueError(f"node {key!r}: expected dict, got {type(ndata).__name__}")
            nid = ndata.get("id", key)
            if not isinstance(nid, str) or not nid:
                raise ValueError(f"node {key!r}: invalid id {nid!r}")
            if nid in nodes:
                raise ValueError(f"duplicate node id {nid!r}")
            ntype = ndata.get("type", "")
            name = ndata.get("name", "")
            if not isinstance(ntype, str) or not isinstance(name, str):
                raise ValueError(f"node {key!r}: type/name must be strings")
            attributes = ndata.get("attributes", {})
            if attributes is None:
                attributes = {}
            if not isinstance(attributes, dict):
                raise ValueError(f"node {key!r}: attributes must be a dict")
            nodes[nid] = GraphNode(id=nid, type=ntype, name=name, attributes=attributes)

        edges: dict[str, dict[str, list[GraphEdge]]] = {}
        for i, edata in enumerate(edges_raw):
            if not isinstance(edata, dict):
                raise ValueError(f"edge {i}: expected dict, got {type(edata).__name__}")
            source_id = edata.get("source_id")
            target_id = edata.get("target_id")
            if not isinstance(source_id, str) or not source_id:
                raise ValueError(f"edge {i}: source_id must be a non-empty string")
            if not isinstance(target_id, str) or not target_id:
                raise ValueError(f"edge {i}: target_id must be a non-empty string")
            if source_id not in nodes:
                raise ValueError(f"edge {i}: source node {source_id!r} not present in nodes")
            if target_id not in nodes:
                raise ValueError(f"edge {i}: target node {target_id!r} not present in nodes")
            relation = edata.get("relation", "")
            if not isinstance(relation, str):
                raise ValueError(f"edge {i}: relation must be a string")
            attributes = edata.get("attributes", {})
            if attributes is None:
                attributes = {}
            if not isinstance(attributes, dict):
                raise ValueError(f"edge {i}: attributes must be a dict")
            edges.setdefault(source_id, {}).setdefault(target_id, []).append(
                GraphEdge(
                    source_id=source_id,
                    target_id=target_id,
                    relation=relation,
                    attributes=attributes,
                )
            )
        return nodes, edges

    def _swap_state(self, nodes: dict[str, GraphNode], edges: dict[str, dict[str, list[GraphEdge]]]) -> None:
        """Replace the in-memory graph state wholesale (post-validation)."""
        self._nodes = nodes
        self._edges = edges

    def _replay_op(self, graph: "SimpleGraph", op: tuple[Any, ...]) -> None:
        """Re-apply one pending journal op onto *graph* (tolerant replay).

        Replay applies the mutation's INTENT onto the fresh on-disk state.
        Idempotent/tolerant on purpose: producers guard with
        ``get_node``/``get_edge`` against their own stale memory, so a
        concurrently-created node/edge already satisfying the op is kept,
        and an op whose endpoint vanished concurrently is dropped with a
        warning instead of failing the whole transaction.
        """
        kind = op[0]
        if kind == "add_node":
            _, nid, ntype, name, attributes = op
            if graph._nodes.get(nid) is None:
                graph._nodes[nid] = GraphNode(id=nid, type=ntype, name=name, attributes=attributes or {})
            # else: a concurrent writer already created this node — keep it.
        elif kind == "delete_node":
            _, nid = op
            if nid in graph._nodes:
                graph.delete_node(nid)
        elif kind == "add_edge":
            _, source_id, target_id, relation, attributes = op
            if source_id not in graph._nodes or target_id not in graph._nodes:
                logger.warning(
                    "Dropping pending edge %s->%s (%s): endpoint deleted concurrently",
                    source_id,
                    target_id,
                    relation,
                )
                return
            if graph.get_edge(source_id, target_id, relation=relation) is None:
                graph.add_edge(
                    source_id=source_id,
                    target_id=target_id,
                    relation=relation,
                    attributes=attributes or {},
                )
        elif kind == "delete_edge":
            _, source_id, target_id = op
            if source_id in graph._edges and target_id in graph._edges[source_id]:
                graph.delete_edge(source_id, target_id)
        elif kind == "reconcile_claim_relation":
            self._apply_claim_relation(graph, op)
        elif kind == "merge_node_owners":
            _, node_id, owner = op
            node = graph._nodes.get(node_id)
            if node is None:
                logger.warning("Dropping pending node owner merge: %s removed concurrently", node_id)
            else:
                node.attributes[OWNER_ATTRIBUTE] = owner_merge(node.attributes, owner)
        elif kind == "merge_edge_owners":
            _, source_id, target_id, relation, owner = op
            matched = [
                edge
                for edge in graph._edges.get(source_id, {}).get(target_id, ())
                if edge.relation == relation
            ]
            if not matched:
                logger.warning(
                    "Dropping pending edge owner merge %s->%s (%s): edge removed concurrently",
                    source_id,
                    target_id,
                    relation,
                )
            for edge in matched:
                edge.attributes[OWNER_ATTRIBUTE] = owner_merge(edge.attributes, owner)

    def _write_snapshot(self, snapshot_path: Path) -> bool:
        """Atomically write the current state to *snapshot_path*.

        The caller MUST hold the inter-process lock for *snapshot_path*
        (transactions and exports acquire it; this method never does, so
        flock is not re-entered on a second fd of the same file).  Writes to
        a UNIQUE temp file and then atomically replaces the snapshot, so a
        crash can never leave a torn ``graph.json``.

        Returns:
            True on success, False on failure (failure is logged, never
            raised — persistence is best-effort for producers).
        """
        if self._same_projection_path(snapshot_path):
            publication = _SNAPSHOT_WRITER.get()
            if publication is None or publication.graph is not self:
                raise _projection_failure()
            return publication.write()
        try:
            payload = json.dumps(self.to_dict(), ensure_ascii=False, indent=2)
            snapshot_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = snapshot_path.with_name(f".{snapshot_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
            try:
                tmp_path.write_text(payload, encoding="utf-8")
                os.replace(tmp_path, snapshot_path)
            finally:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
            return True
        except Exception:
            logger.error("Failed to persist graph snapshot to %s: %s", snapshot_path, "E_GRAPH_BACKEND")
            return False

    def _read_relation_snapshot_strict(self, parent, path, expected, s, t):
        error = self.StrictRelationProjectionError
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or _identity(info) != expected:
                raise error("RELATION_SNAPSHOT_INVALID")
            if info.st_size > self._RELATION_BYTES:
                raise error("RELATION_PROJECTION_LIMIT")
            data = stream.read(self._RELATION_BYTES + 1)
        if len(data) > self._RELATION_BYTES:
            raise error("RELATION_PROJECTION_LIMIT")
        try:
            raw = json.loads(data)
        except (ValueError, UnicodeError, RecursionError):
            raise error("RELATION_SNAPSHOT_INVALID") from None
        return self._relation_raw(raw, s, t)

    def _persist_relation_snapshot_strict(self, op: tuple, *, deadline: float) -> None:
        error = self.StrictRelationProjectionError
        _, s, t, k, live, sk, tk = op
        self._relation_deadline(deadline)
        self._relation_preflight(s, t)
        failure = None
        with self._snapshot_publication(self._snapshot_path, call_scope=_PROJECTION_CALL.get()) as publication:
            try:
                self._relation_deadline(deadline)
                self._relation_preflight(s, t)
                if publication.before[publication.path][0] == "absent":
                    if self._nodes or self._edges:
                        raise error("RELATION_SNAPSHOT_INVALID")
                    raw = {"nodes": {}, "edges": []}
                else:
                    raw = self._read_relation_snapshot_strict(
                        publication.parent_fd, publication.path, publication.before[publication.path], s, t
                    )
                staging = SimpleGraph()
                try:
                    staging._nodes, staging._edges = self._build_state_from(raw)
                except ValueError:
                    raise error("RELATION_SNAPSHOT_INVALID") from None
                # Ruling 002: no mutation may start late; once started, settle atomically.
                self._relation_deadline(deadline)
                self._replay_op(staging, op)
                state = staging.to_dict()
                self._relation_raw(state, s, t)
                self._verify_relation_tuple(state, s, t, k, live, sk, tk)
                if self._write_relation_snapshot_strict(publication, state, deadline=deadline) is not True:
                    raise error("RELATION_PERSISTENCE_FAILED")
                self._nodes, self._edges = staging._nodes, staging._edges
                publication.nodes, publication.edges = self._nodes, self._edges
                publication.journal = ()
                publication._check_lock()
                publication._mint()
            except Exception as exc:
                # The frozen P context sanitizes exceptions itself. Preserve only a
                # closed typed code outside it; never carry the original exception.
                failure = error(exc.args[0] if type(exc) is error else None)
        if failure:
            raise failure from None

    def _write_relation_snapshot_strict(self, publication, state, *, deadline: float) -> bool:
        error = self.StrictRelationProjectionError
        self._relation_size(state)
        publication.tmp = f".{publication.path.name}.{uuid.uuid4().hex}.tmp"
        fd = os.open(
            publication.tmp,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
            dir_fd=publication.parent_fd,
        )
        publication.snapshot = os.fdopen(fd, "w+b")
        total = 0
        for chunk in self._relation_chunks(state):
            total += len(chunk)
            if total > self._RELATION_BYTES:
                raise error("RELATION_PROJECTION_LIMIT")
            publication.snapshot.write(chunk)
        publication.snapshot.flush()
        os.fsync(publication.snapshot.fileno())
        publication.staged = _identity(os.fstat(publication.snapshot.fileno()))
        os.replace(
            publication.tmp, publication.path.name, src_dir_fd=publication.parent_fd, dst_dir_fd=publication.parent_fd
        )
        publication.tmp = None
        os.fsync(publication.parent_fd)
        # Full logical readback under the same managed writer lock, before mint.
        observed = self._read_relation_snapshot_strict(
            publication.parent_fd, publication.path, publication.staged, "", ""
        )
        if observed != state:
            raise error("RELATION_READBACK_FAILED")
        return True
