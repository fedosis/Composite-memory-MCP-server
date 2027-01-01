"""Shared V1 no-ID wire witness. The capsule, not pytest discovery, selects the node."""

import asyncio
import contextvars
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator
from mcp import ClientSession, StdioServerParameters, types
from mcp.client.stdio import stdio_client
from sqlalchemy import event
from sqlalchemy.engine import Engine

from tests.test_mcp_contract_parity import (
    EXPECTED_TOOLS,
    HAPPY_CASES,
    INVALID_CASES,
    _env,
    _seed_graph,
    _session,
)

_ARCHIVE = Path(__file__).resolve().parents[1]
_REFUSAL = (
    "CMMS_CLIENT_ID_REQUIRED: configure memory-server serve --client-id <id> "
    "(1–64 lowercase ASCII letters/digits, dot, underscore or hyphen; "
    "start with a letter/digit; all is reserved)."
)
_EXPECTED = {"isError": True, "content": [{"type": "text", "text": _REFUSAL}]}
_SYMBOLS = {
    name: ("ping" if name == "ping" else name + "_tool") for name in EXPECTED_TOOLS
}
_PATHS = ("/scratch", "/python", "/base", "/candidate")
_EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
_IDS = tuple(f"ba510000-0000-4000-8000-{i:012d}" for i in range(1, 6))


def _require(condition, detail):
    if not condition:
        raise RuntimeError(f"V1 witness prerequisite/diagnostic: {detail}")


def _json(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _digest(value):
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _write(path, value):
    path.write_text(_json(value) + "\n", encoding="utf-8")


def _dump(model):
    return model.model_dump(mode="json", by_alias=True, exclude_unset=True)


def _q(name):
    return '"' + name.replace('"', '""') + '"'


def _readback(root):
    db = root / "data/memory.db"
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        catalog = [
            list(row) for row in conn.execute(
                "select type,name,tbl_name,sql from sqlite_schema order by type,name"
            )
        ]
        tables = sorted(
            row["name"] for row in conn.execute("pragma main.table_list")
            if row["type"] == "table" and not row["name"].startswith("sqlite_")
        )
        _require(
            {"facts", "beliefs", "decisions", "receipts", "claim_relations", "outbox_entries"}
            <= set(tables),
            tables,
        )
        rows = {
            table: sorted(
                (dict(row) for row in conn.execute(f"select * from {_q(table)}")),
                key=_json,
            )
            for table in tables
        }
        schema = {
            "catalog": catalog,
            "columns": {
                table: [list(row) for row in conn.execute(f"pragma table_xinfo({_q(table)})")]
                for table in tables
            },
        }
        return {"schema": schema, "schema_sha256": _digest(schema), "rows": rows}


def _artifact_strings(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _artifact_strings(child)
    elif isinstance(value, list):
        for child in value:
            yield from _artifact_strings(child)
    elif isinstance(value, str):
        yield value


async def _seed(root, report):
    from memory_server.models import Belief, Fact
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.storage_lock import RuntimeStorageLock

    _seed_graph(root)
    graph_file = root / "data/graph.json"
    graph_bytes = graph_file.read_bytes()
    point_cases = {
        arguments["entity_id"] for _, name, arguments in HAPPY_CASES
        if name == "graph_search" and "entity_id" in arguments
    }
    # Bind the parity point target to a string actually present in its saved
    # artifact; never infer an ID from the human-readable graph label.
    [graph_id] = sorted(set(_artifact_strings(json.loads(graph_bytes))) & point_cases)

    env = _env(root)
    provider = SQLiteProvider(env["MEMORY_SERVER_DB_URL"])
    try:
        await provider.initialize()
        for i, subject in enumerate(("v1-endpoint-a", "v1-endpoint-b", "v1-invalidate")):
            await provider.create_fact(Fact(
                id=_IDS[i], subject=subject, predicate="uses", object="v1orchid fixture",
                lifecycle_state="active", version=1, created_at=_EPOCH, updated_at=_EPOCH,
            ))
        for i, creator in enumerate(("direct:desk-a", "v1-other-label"), start=3):
            await provider.create_belief(Belief(
                id=_IDS[i], proposition=f"V1 endpoint belief {i}", creator=creator,
                lifecycle_state="active", created_at=_EPOCH, updated_at=_EPOCH,
                last_reinforced_at=_EPOCH,
            ))
    finally:
        await provider.close()

    baseline = _readback(root)
    facts = {row["id"]: row for row in baseline["rows"]["facts"]}
    beliefs = {row["id"]: row for row in baseline["rows"]["beliefs"]}
    _require(set(facts) == set(_IDS[:3]) and set(beliefs) == set(_IDS[3:]), "seed IDs")
    _require(
        all(row["lifecycle_state"] == "active" for row in (*facts.values(), *beliefs.values())),
        "seed lifecycle",
    )
    _require(not baseline["rows"]["outbox_entries"], "seed must have no background jobs")
    db = root / "data/memory.db"
    # Close all SQLite handles before cloning; never copy WAL/SHM sidecars.
    with closing(sqlite3.connect(db)) as conn:
        _require(conn.execute("pragma wal_checkpoint(TRUNCATE)").fetchone()[0] == 0, "seed checkpoint")
    _require(not any(Path(str(db) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")),
             "seed has live sidecars")
    _require(not (root / "data/.cmms-storage.lock").exists(), "seed acquired a runtime lock")
    _require(callable(RuntimeStorageLock.acquire), "held-store control binding")
    version = str(facts[_IDS[2]]["version"])
    _write(report / "seed.json", {
        "role": "seed/direct-provider", "facts": list(facts), "beliefs": list(beliefs),
        "invalidate_version": version, "graph_id": graph_id,
        "graph_sha256": hashlib.sha256(graph_bytes).hexdigest(),
        "sqlite": sqlite3.sqlite_version, "before": baseline,
        "origins": {"parity_happy": HAPPY_CASES, "parity_invalid": INVALID_CASES},
    })
    return {
        "ping": {},
        "search": {"query": "v1orchid", "limit": 2},
        "get_context": {"task": "v1orchid", "max_results": 2},
        "remember": {"subject": "v1-red", "predicate": "uses", "object": "v1orchid fixture"},
        "learn": {"text": "Widget uses Caddy.", "extract_beliefs": False},
        "semantic_search": {"query": "v1orchid", "top_k": 2},
        "graph_search": {"entity_id": graph_id},
        "add_relation": {"source_id": _IDS[0], "target_id": _IDS[1], "relation_type": "supports"},
        "invalidate": {
            "memory_id": _IDS[2], "memory_type": "fact", "reason": "v1 fixture",
            "expected_version": version,
        },
        "route": {"query": "v1orchid", "top_k": 2},
        "audit": {"audit_type": "full"},
        "metrics": {},
        "set_belief": {"proposition": "V1 synthetic proposition", "sources": "[]", "tags": "[]"},
        "get_belief": {"creator": "direct:desk-a", "limit": 10},
        "resolve_conflict": {
            "belief_a_id": _IDS[3], "belief_b_id": _IDS[4], "resolution": "keep_a",
            "auto_resolve": False,
        },
        "reflect": {"mode": "overview", "limit": 2},
        "tag": {"action": "resolve", "name": "v1-missing-tag"},
        "conflicts": {"action": "list"},
    }


def _clone(seed, root):
    (root / "data").mkdir(parents=True)
    (root / "stdio").mkdir()
    for name in ("memory.db", "graph.json"):
        shutil.copyfile(seed / "data" / name, root / "data" / name)
    for name in ("home", "hermes", "tmp", "cache"):
        (root / name).mkdir()


def _observe_cli():
    from contextlib import contextmanager

    from storage.outbox import OutboxRepository
    from storage.repositories import FactRepository, ReceiptRepository

    from memory_server.cli import app
    from memory_server.runtime.runtime import CMMSRuntime
    from memory_server.services.ingestion_service import MemoryIngestionService
    from memory_server.transports import mcp_stdio as product

    here = Path.cwd()
    root = here.parent
    _require(root.is_relative_to(Path("/scratch")), root)
    _require(Path(product.__file__).resolve().is_relative_to(_ARCHIVE / "src"), product.__file__)
    _require(importlib.metadata.version("mcp") == "1.30.0", "SDK drift in observer")

    scope = contextvars.ContextVar("v1_test_observation_scope", default=None)
    frames = set()
    worker_tasks = set()
    tags = {}
    worker_code = product.OutboxWorker.run.__code__
    serial = 0

    def track(function, tag):
        code = function.__code__
        tags.setdefault(code, set()).add(tag)

    for name, symbol in _SYMBOLS.items():
        function = getattr(product, symbol)
        while hasattr(function, "__wrapped__"):
            track(function, "tool_wrapper")
            function = function.__wrapped__
        track(function, f"tool_body:{name}")

    for function, tag in (
        (CMMSRuntime.admit, "admit"),
        (CMMSRuntime.release_admitted, "release_admitted"),
        (product._runtime_or_raise, "composition_access"),
        (product.MCPComposition._dependency, "dependency_access"),
        (product.MCPComposition.start, "startup"),
        (product._get_provider, "provider_access"),
        (product.SQLiteProvider.__init__, "provider_constructor"),
        (product.SQLiteProvider.initialize, "provider_initialize"),
        (product.SQLiteProvider._get_session, "provider_session"),
        (product.SQLiteProvider.search_facts, "provider_search"),
        (product.SQLiteProvider.create_in_transaction, "provider_write"),
        (MemoryIngestionService.remember_in_session, "remember_writer"),
        (MemoryIngestionService.learn, "learn_service"),
        (FactRepository.create, "fact_insert"),
        (FactRepository.search, "fact_search"),
        (ReceiptRepository.create, "receipt_insert"),
        (OutboxRepository.add_entry, "outbox_insert"),
        (product.OutboxWorker.run, "outbox_worker"),
    ):
        track(function, tag)

    def task():
        try:
            return asyncio.current_task()
        except RuntimeError:
            return None

    with (here / "observer.jsonl").open("x", encoding="utf-8", buffering=1) as log:
        def emit(kind, **fields):
            active = task()
            request = scope.get()
            if active in worker_tasks:
                phase = "worker"
            elif request is not None:
                phase = "request"
            elif (here / "closing").exists():
                phase = "shutdown"
            elif (here / "initialized").exists():
                phase = "unscoped"
            else:
                phase = "startup"
            log.write(_json({
                "kind": kind, "phase": phase, "request": request,
                "task": id(active) if active is not None else None, **fields,
            }) + "\n")

        def profile(frame, trace_event, _arg):
            if trace_event != "call":
                return
            code = frame.f_code
            if code not in tags or frame in frames:
                return
            # Keep each observed frame alive until this child exits, so resumes
            # and reuse of frame addresses cannot masquerade as first entries.
            frames.add(frame)
            if code is worker_code:
                worker_tasks.add(task())
            emit("entry", tags=sorted(tags[code]), code=code.co_qualname,
                 file=code.co_filename, line=code.co_firstlineno)

        def observe_sql(conn, cursor, statement, params, context, executemany):
            if conn.dialect.name == "sqlite":
                emit("sql", database=conn.engine.url.database, statement=statement,
                     parameters=repr(params), executemany=executemany)

        @contextmanager
        def observe_calls(server):
            handlers = server._mcp_server.request_handlers
            original = handlers[types.CallToolRequest]

            async def delegate(request):
                nonlocal serial
                serial += 1
                token = scope.set(serial)
                try:
                    emit("begin", name=request.params.name, params=_dump(request.params))
                    return await original(request)
                except BaseException as exc:
                    emit("exception", type=type(exc).__name__)
                    raise
                finally:
                    try:
                        emit("end", name=request.params.name)
                    finally:
                        scope.reset(token)

            handlers[types.CallToolRequest] = delegate
            try:
                yield
            finally:
                handlers[types.CallToolRequest] = original

        direct_mcp = getattr(product, "_DirectMCP", None)
        registered = product.mcp._mcp_server.request_handlers[types.CallToolRequest]
        event.listen(Engine, "before_cursor_execute", observe_sql)
        emit("observer_ready", executable=sys.executable, proc_exe=os.readlink("/proc/self/exe"),
             transport=product.__file__, argv=sys.argv, registered=registered.__qualname__)
        sys.setprofile(profile)
        try:
            if direct_mcp is None:
                # BASE serves the already registered global FastMCP instance.
                with observe_calls(product.mcp):
                    app()
            else:
                original_run = direct_mcp.run

                def observe_run(server, *args, **kwargs):
                    # Observe the instance selected by the CLI after tool registration.
                    with observe_calls(server):
                        return original_run(server, *args, **kwargs)

                direct_mcp.run = observe_run
                try:
                    app()
                finally:
                    del direct_mcp.run  # Restore the inherited FastMCP.run.
        except SystemExit as exc:
            emit("cli_exit", code=exc.code)
            raise
        except BaseException as exc:
            emit("cli_exception", type=type(exc).__name__, message=str(exc))
            raise
        else:
            emit("cli_exit", code=0)
        finally:
            sys.setprofile(None)
            event.remove(Engine, "before_cursor_execute", observe_sql)


def _events(root):
    return [
        json.loads(line) for line in
        (root / "stdio/observer.jsonl").read_text(encoding="utf-8").splitlines()
    ]


def _trace_parts(trace, root, name):
    _require(trace[0]["kind"] == "observer_ready", ("observer missing", name))
    _require(trace[-1]["kind"] == "cli_exit" and trace[-1]["code"] == 0, ("child exit", name))
    _require(Path(trace[0]["executable"]).resolve() == Path(sys.executable).resolve(), "child Python")
    _require(Path(trace[0]["proc_exe"]).resolve() == Path(sys.executable).resolve(), "child proc exe")
    requests = [item for item in trace if item["kind"] in {"begin", "end"}]
    _require(
        [(item["kind"], item["name"], item["request"]) for item in requests]
        == [("begin", name, 1), ("end", name, 1)],
        ("request correlation", name, requests),
    )
    _require(
        requests[0]["task"] is not None and requests[0]["task"] == requests[1]["task"], "request task"
    )
    sql = [item for item in trace if item["kind"] == "sql"]
    _require(all(Path(item["database"]) == root / "data/memory.db" for item in sql),
             ("unexpected SQLite origin", name))
    _require(any(item["phase"] == "startup" for item in sql), ("missing startup Engine evidence", name))
    _require(any("outbox_worker" in item.get("tags", ()) for item in trace),
             ("missing worker entry evidence", name))
    return requests[0], [
        item for item in trace if item["phase"] == "request" and item["kind"] not in {"begin", "end"}
    ]


_ALL_OWNERS_TOOLS = {"search", "get_context", "get_belief", "route", "semantic_search", "graph_search"}
_TAG_PROPERTY_TOOLS = {"search", "get_context", "remember", "learn"}
_CONTRACT_STRIPPED = frozenset({"tag", "conflicts"})


def _contract(init, listing):
    tools = []
    for tool in listing.tools:
        schema = tool.inputSchema
        Draft202012Validator.check_schema(schema)
        names = {"client_id", "clientId", "cmmsClientId", "caller_identity", "owner"}
        _require(not names.intersection(schema.get("properties", {})), ("identity schema", tool.name))
        properties = schema.get("properties", {})
        if tool.name in _ALL_OWNERS_TOOLS:
            if "all_owners" in properties:
                _require(
                    properties["all_owners"] == {"default": False, "title": "All Owners", "type": "boolean"},
                    ("all_owners schema", tool.name),
                )
                schema = {**schema, "properties": {k: v for k, v in properties.items() if k != "all_owners"}}
        else:
            _require("all_owners" not in properties, ("identity schema", tool.name))
        if tool.name in _TAG_PROPERTY_TOOLS and "tags" in schema.get("properties", {}):
            current_properties = schema.get("properties", {})
            _require(
                current_properties["tags"] == {
                    "default": "[]" if tool.name in {"remember", "learn"} else "",
                    "title": "Tags",
                    "type": "string",
                },
                ("tags schema", tool.name),
            )
            schema = {
                **schema,
                "properties": {k: v for k, v in current_properties.items() if k != "tags"},
            }
        if tool.name in _CONTRACT_STRIPPED:
            continue
        tools.append({"name": tool.name, "schema": schema, "sha256": _digest(schema)})
    _require(
        tuple(tool["name"] for tool in tools)
        == tuple(name for name in EXPECTED_TOOLS if name not in _CONTRACT_STRIPPED),
        "ordered live registry",
    )
    return {"initialize": _dump(init), "tools": tools}


class _SpoofSession(ClientSession):
    """Client-side metadata only; the server delegate never edits requests."""

    async def send_request(self, request, *args, **kwargs):
        if isinstance(request.root, types.InitializeRequest):
            request.root.params.model_extra["cmmsClientId"] = "desk-b"
        return await super().send_request(request, *args, **kwargs)


async def _wire(root, name, args, *, argv, contract, validate=True, spoof=False):
    evidence_path = root / "wire.json"
    out = {"name": name, "arguments": args, "argv": argv, "spoof": spoof}
    _write(evidence_path, out)

    async def script(session, _unused):
        init = await session.initialize()
        listing = await session.list_tools()
        out["contract"] = _contract(init, listing)
        if contract is not None:
            _require(out["contract"] == contract, ("initialize/inputSchema drift", name))
        if validate:
            source_contract = contract if contract is not None else out["contract"]
            if name in _CONTRACT_STRIPPED:
                schema = [tool.inputSchema for tool in listing.tools if tool.name == name][0]
            else:
                [schema] = [row["schema"] for row in source_contract["tools"] if row["name"] == name]
            Draft202012Validator(schema).validate(args)
        out["protocol_ping_before"] = _dump(await session.send_ping())
        out["at_call"] = _readback(root)
        (root / "stdio/initialized").touch()
        try:
            if spoof:
                response = await session.call_tool(
                    name, arguments=args, meta={"cmmsClientId": "desk-b", "owner": "direct:desk-b"},
                )
            else:
                response = await session.call_tool(name, arguments=args)
            out["response"] = _dump(response)
            _write(evidence_path, out)
            out["protocol_ping_after"] = _dump(await session.send_ping())
        finally:
            (root / "stdio/closing").touch()
            _write(evidence_path, out)

    async with asyncio.timeout(35):
        if not spoof:
            await _session(argv, script, root=root)
        else:
            env = _env(root)
            env["MEMORY_SERVER_CLIENT_ID"] = "desk-b"
            env["CMMS_CLIENT_ID"] = "desk-b"
            info = types.Implementation(name="desk-a", version="1", cmmsClientId="desk-b")
            params = StdioServerParameters(
                command=argv[0], args=argv[1:], env=env, cwd=str(root / "stdio"),
            )
            with (root / "stderr.log").open("x", encoding="utf-8") as stderr:
                async with stdio_client(params, errlog=stderr) as (read, write):
                    async with _SpoofSession(read, write, client_info=info) as session:
                        await script(session, {})
    out["after"] = _readback(root)
    trace = _events(root)
    begin, attributable = _trace_parts(trace, root, name)
    _require(begin["params"].get("arguments") == args, ("wire argument mismatch", name))
    if spoof:
        _require(begin["params"]["_meta"]["cmmsClientId"] == "desk-b", "missing wire _meta spoof")
    out["request_activity"] = attributable
    out["worker_sql"] = [x for x in trace if x["kind"] == "sql" and x["phase"] == "worker"]
    out["unscoped_sql"] = [x for x in trace if x["kind"] == "sql" and x["phase"] == "unscoped"]
    response = out["response"]
    content = response.get("content", [])
    out["natural_projection_refusal"] = False
    if len(content) == 1 and content[0].get("type") == "text":
        try:
            payload = json.loads(content[0]["text"])
        except json.JSONDecodeError:
            payload = None
        out["natural_projection_refusal"] = (
            isinstance(payload, dict) and payload.get("error") == "E_PROJECTION_UNAVAILABLE"
        )
    _write(evidence_path, out)
    return out


def _held_store(seed, root, argv, report):
    from memory_server.storage_lock import RuntimeStorageLock

    _clone(seed, root)
    env = _env(root)
    lock_root = root / "data"
    lock_path = lock_root / ".cmms-storage.lock"
    lock = RuntimeStorageLock.acquire(lock_root, timeout=5)
    before = lock_path.stat()
    try:
        result = subprocess.run(
            argv, cwd=root / "stdio", env=env, input=b"", capture_output=True, timeout=15,
        )
        after = lock_path.stat()
    finally:
        lock.release()
    (root / "stdout.log").write_bytes(result.stdout)
    (root / "stderr.log").write_bytes(result.stderr)
    trace = _events(root)
    constructed = any("provider_constructor" in e.get("tags", ()) for e in trace)
    next_owner = RuntimeStorageLock.acquire_exclusive(lock_root, timeout=0)
    try:
        reopened = lock_path.stat()
    finally:
        next_owner.release_exclusive()
    identities = [(stat.st_dev, stat.st_ino) for stat in (before, after, reopened)]
    _write(report / "held-store.json", {
        "role": "held-store", "argv": argv, "exit": result.returncode,
        "code_observed": b"E_LOCK_TIMEOUT" in result.stderr,
        "provider_constructed": constructed, "lock_identities": identities,
    })
    _require(trace[0]["kind"] == "observer_ready", "held-store observer not armed")
    _require(
        result.returncode != 0 and b"E_LOCK_TIMEOUT" in result.stderr and not constructed
        and identities[0] == identities[1] == identities[2],
        "held-store startup control",
    )


def _tags(row):
    return {tag for e in row["request_activity"] for tag in e.get("tags", ())}


def _sql(row):
    return [e for e in row["request_activity"] if e["kind"] == "sql"]


def _text(row):
    reply = row["response"]
    _require(reply.get("isError", False) is False, ("positive wire result", row["name"], reply))
    [item] = reply["content"]
    _require(item["type"] == "text", ("positive text channel", row["name"]))
    return item["text"]


def _base_diagnostics(rows, controls, args):
    ping, search, remember, learn = (rows[name] for name in ("ping", "search", "remember", "learn"))
    for name, row in rows.items():
        _require(
            {"tool_wrapper", f"tool_body:{name}", "admit", "release_admitted"} <= _tags(row),
            ("BASE observer/fixture entry", name),
        )

    _require(_text(ping) == '{"status": "ok"}' and not _sql(ping), "BASE ping positive")
    _require(
        rows["metrics"]["response"].get("isError", False) is False and not _sql(rows["metrics"]),
        "BASE metrics positive",
    )
    _require("learn_service" in _tags(learn), "BASE learn must reach the actual service")
    found = json.loads(_text(search))["results"]
    _require(len(found) == 2 and {f["id"] for f in found} <= set(_IDS[:3]), "BASE search results")
    _require(
        {"provider_search", "fact_search"} <= _tags(search)
        and any(re.search(r"\bfacts_fts\s+MATCH\b", e["statement"], re.I)
                and "v1orchid" in e["parameters"] for e in _sql(search)),
        "BASE request-attributed search",
    )
    payload = json.loads(_text(remember))
    _require(set(payload) == {"fact", "receipt"}, "BASE remember response shape")
    ident = payload["fact"]["id"]
    before = remember["at_call"]["rows"]
    after = remember["after"]["rows"]
    _require({"remember_writer", "fact_insert", "receipt_insert", "outbox_insert"} <= _tags(remember),
             "BASE remember writer projections")
    for table in ("facts", "receipts", "outbox_entries"):
        _require(
            any(re.search(rf'\binsert\s+into\s+"?{table}"?\s*\(', e["statement"], re.I)
                and ident in e["parameters"] for e in _sql(remember)),
            ("BASE request-attributed INSERT", table),
        )
    [fact] = [row for row in after["facts"] if row["id"] == ident]
    [receipt] = [row for row in after["receipts"] if row["id"] == ident]
    [job] = [row for row in after["outbox_entries"] if row["record_id"] == ident]
    for table, key in (("facts", "id"), ("receipts", "id"), ("outbox_entries", "record_id")):
        _require(
            {row[key] for row in after[table]} - {row[key] for row in before[table]} == {ident}
            and len(after[table]) == len(before[table]) + 1,
            ("BASE new committed identity", table),
        )
    _require(
        {key: fact[key] for key in args} == args
        and fact["source"] == "user" and fact["creator"] == "system"
        and payload["receipt"]["id"] == ident
        and (receipt["source"], receipt["created_by"]) == ("user", "user")
        and job["operation"] == "index_fact"
        and json.loads(job["payload_json"]) == {**args, "source": "user"},
        ("BASE fact/receipt/outbox correlation", ident),
    )
    for row in controls["invalid"]:
        reply = row["response"]
        _require(
            reply.get("isError") is True
            and reply["content"][0]["text"].startswith(f"Error executing tool {row['name']}: ")
            and not _tags(row) and not _sql(row)
            and row["at_call"] == row["after"],
            ("BASE invalid-input channel", row["name"], reply),
        )
    unknown = controls["unknown"]["response"]
    _require(
        unknown.get("isError") is True and "Unknown tool:" in unknown["content"][0]["text"]
        and not controls["unknown"]["request_activity"],
        "BASE unknown-tool channel",
    )
    _require(
        _text(controls["bare"]) == _text(controls["spoof"]) == '{"status": "ok"}'
        and all("tool_body:ping" in _tags(controls[key]) for key in ("bare", "spoof")),
        "BASE bare and spoof characterization",
    )
    return {"fact_id": ident, "receipt_id": receipt["id"], "outbox_job_id": job["id"]}


def _violations(row):
    failures = []
    if row["response"] != _EXPECTED:
        failures.append("exact correlated refusal")
    if row["request_activity"]:
        failures.append("attributable request activity")
    if row["unscoped_sql"]:
        failures.append("unclassified SQL in initialized interval")
    if row["at_call"] != row["after"]:
        failures.append("committed rows/schema changed")
    if row["worker_sql"] and row["at_call"]["rows"]["outbox_entries"]:
        failures.append("unexpected preexisting worker job")
    return failures


async def _matrix(work, report):
    base = _ARCHIVE == Path("/base")
    _require(_ARCHIVE in (Path("/base"), Path("/candidate")), ("archive origin", _ARCHIVE))
    _require(importlib.metadata.version("mcp") == "1.30.0", "client SDK drift")
    seed = work / "seed"
    matrix = await _seed(seed, report)
    _require(tuple(matrix) == EXPECTED_TOOLS, "matrix inventory")
    driver = [sys.executable, str(Path(__file__).resolve())]
    serve = [*driver, "serve"]
    baseline_path = Path("/inputs/base-wire-contract.json")
    oracle = None if base else json.loads(baseline_path.read_text(encoding="utf-8"))
    rows = {}
    for name, args in matrix.items():
        root = report / f"matrix-{name}"
        _clone(seed, root)
        row = await _wire(root, name, args, argv=serve, contract=oracle)
        if oracle is None:
            oracle = row["contract"]
            _write(report / "base-wire-contract.json", oracle)
        rows[name] = row

    controls = {}
    for label, argv, spoof in (("bare", driver, False), ("spoof", serve, True)):
        root = report / f"control-{label}"
        _clone(seed, root)
        controls[label] = await _wire(root, "ping", {}, argv=argv, contract=oracle, spoof=spoof)

    root = report / "control-unknown"
    _clone(seed, root)
    controls["unknown"] = await _wire(
        root, "v1_synthetic_unknown", {}, argv=serve, contract=oracle, validate=False,
    )
    unknown = controls["unknown"]["response"]
    _require(
        unknown.get("isError") is True and "Unknown tool:" in unknown["content"][0]["text"]
        and not controls["unknown"]["request_activity"],
        "unknown-tool channel",
    )

    base_positive = None
    if base:
        controls["invalid"] = []
        for key, name, args in INVALID_CASES:
            if name in {"ping", "metrics"}:
                continue  # These parity cases characterize ignored fields, not invalid input.
            root = report / f"control-{key}"
            _clone(seed, root)
            controls["invalid"].append(
                await _wire(root, name, args, argv=serve, contract=oracle, validate=False)
            )
        base_positive = _base_diagnostics(rows, controls, matrix["remember"])
        from memory_server.transports import mcp_stdio as product

        try:
            await product.ping()
        except product.RuntimeNotReadyError as exc:
            _require(exc.code == "E_RUNTIME_NOT_READY", "BASE unstarted admission code")
            _write(report / "admission.json", {"role": "unstarted-direct-wrapper", "code": exc.code})
        else:
            raise RuntimeError("BASE unstarted admission control did not refuse")

    candidate_rows = {}
    grammar = []
    failures = {}
    if not base:
        async def cell(label, name, args, argv, *, accepted=False):
            root = report / label
            _clone(seed, root)
            row = await _wire(root, name, args, argv=argv, contract=oracle)
            if not accepted:
                violations = _violations(row)
            else:
                violations = []
                reply = row["response"]
                if (reply.get("isError", False) is not False
                    or reply["content"] != [{"type": "text", "text": '{"status": "ok"}'}]
                    or not {"admit", "release_admitted", "tool_body:ping"} <= _tags(row)):
                    violations.append("positive ping result and admission/body")
                if _sql(row) or row["unscoped_sql"] or row["at_call"] != row["after"]:
                    violations.append("positive ping SQL or committed change")
            if violations:
                failures[label] = violations

        for label, argv in (
            ("invalid-id", [*serve, "--client-id", "desk/a"]),
            ("reserved-id", [*serve, "--client-id", "all"]),
            ("bare", driver),
        ):
            candidate_rows[label] = {}
            for name, args in matrix.items():
                if label == "bare" and name == "ping":
                    evidence = "control-bare"
                else:
                    evidence = f"matrix-{label}-{name}"
                    await cell(evidence, name, args, argv)
                candidate_rows[label][name] = f"{evidence}/wire.json"

        for i, (value, accepted) in enumerate((
            ("desk-a", True), ("a", True), ("a" + "b" * 63, True), ("a.b_c-d", True),
            ("a" + "b" * 64, False), ("", False), ("Desk", False), ("-desk", False),
            (" desk", False), ("desk ", False), ("desk\n", False), ("dé", False),
            ("direct:desk-a", False), ("profile:desk-a", False), ("system:desk-a", False),
        )):
            label = f"grammar-{i:02}"
            # Unambiguous literal value even for a leading dash or empty string.
            await cell(label, "ping", {}, [*serve, f"--client-id={value}"], accepted=accepted)
            grammar.append({"value": value, "accepted": accepted, "wire": f"{label}/wire.json"})

        root = report / "grammar-missing-value"
        _clone(seed, root)

        def data_snapshot():
            return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in (root / "data").iterdir()}

        before = _readback(root)
        # The readback itself can create SQLite WAL/SHM sidecars.
        before_files = data_snapshot()
        argv = [*serve, "--client-id"]
        result = subprocess.run(
            argv, cwd=root / "stdio", env=_env(root), input=b"", capture_output=True, timeout=35,
        )
        (root / "stdout.log").write_bytes(result.stdout)
        (root / "stderr.log").write_bytes(result.stderr)
        after = _readback(root)
        after_files = data_snapshot()
        trace = _events(root)
        _write(root / "parse.json", {"argv": argv, "exit": result.returncode, "before": before,
                                      "after": after, "trace": trace})
        if not (
            result.returncode == 2 and not result.stdout
            and b"--client-id" in result.stderr and b"requires an argument" in result.stderr
            and [e["kind"] for e in trace] == ["observer_ready", "cli_exit"]
            and trace[-1]["code"] == 2 and before == after and before_files == after_files
            and (root / "data/graph.json").read_bytes() == (seed / "data/graph.json").read_bytes()
        ):
            failures[root.name] = ["missing-value CLI usage exit and no runtime side effects"]

    _held_store(seed, report / "control-held", serve, report)
    failures.update({
        label: violations
        for label, row in {**rows, "bare": controls["bare"], "spoof": controls["spoof"]}.items()
        if (violations := _violations(row))
    })
    _write(report / "matrix-ledger.json", {
        "ordered_tools": list(rows), "matrix_rows": len(rows),
        "candidate_matrix": candidate_rows, "grammar": grammar,
        "missing_value": None if base else "grammar-missing-value/parse.json",
        "base_positive": base_positive, "violations": failures,
        "mandatory_diagnostics": {
            "seed": "seed.json", "held_store": "held-store.json",
            "base_admission": "admission.json" if base else None,
            "base_invalid_count": len(controls.get("invalid", ())),
            "wire_and_committed_state": "matrix-*/wire.json",
            "startup_worker_request_trace": "matrix-*/stdio/observer.jsonl",
            "base_contract": "base-wire-contract.json" if base else str(baseline_path),
        },
    })
    return failures


def test_no_id_wire_matrix(tmp_path):
    report = Path("/scratch/report/wire")
    report.mkdir()
    failures = asyncio.run(_matrix(tmp_path, report))
    assert not failures, f"V1_NO_ID_WIRE_MATRIX_CONTRACT: {failures}"


if __name__ == "__main__":
    _observe_cli()


def _v1_ini(db):
    from tests.test_pr3_migration_graph import _ini

    return _ini(db.parent, db)


def _v1_run(ini, operation, revision):
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(ini), operation, revision],
        cwd=ini.parent, capture_output=True, text=True, timeout=30,
        env=dict(os.environ, PYTHONPATH=f"{_ARCHIVE / 'src'}:{_ARCHIVE}"),
    )
    with ini.with_suffix(".jsonl").open("a", encoding="utf-8") as report:
        print(_json({"argv": result.args, "exit": result.returncode, "stdout": result.stdout,
                     "stderr": result.stderr}), file=report)
    assert result.returncode == 0, result.stdout + result.stderr


def _historical_v1_fact(conn):
    conn.execute(
        "INSERT INTO facts(id,subject,predicate,object,dedup_key,creator,confidence,"
        "created_at,updated_at,verification_status,lifecycle_state,version) VALUES "
        "('common','v1orchid','is','common','common-key','direct:desk-a',1,"
        "'2026-01-01','2026-01-01','candidate','active','1')"
    )


def test_migration_round_trip_pre_new_write(tmp_path):
    import pytest
    from alembic import command
    from alembic.config import Config

    db = tmp_path / "history.db"
    ini = _v1_ini(db)
    _v1_run(ini, "upgrade", "0007")
    with closing(sqlite3.connect(db)) as conn, conn:
        _historical_v1_fact(conn)
        conn.execute(
            "INSERT INTO beliefs(id,proposition,creator,created_at,updated_at,last_reinforced_at) "
            "VALUES ('legacy-belief','oldtoken','direct:desk-a',?,?,?)", ("2026-01-01",) * 3,
        )
    tables = ("facts", "decisions", "beliefs", "receipts", "outbox_entries", "claim_relations")

    def snapshot():
        with closing(sqlite3.connect(db)) as conn:
            schema = conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name").fetchall()
            rows = {table: conn.execute(f"SELECT rowid,* FROM {table} ORDER BY rowid").fetchall() for table in tables}
            definitions = {
                table: (conn.execute(f"PRAGMA table_xinfo({table})").fetchall(),
                        conn.execute(f"PRAGMA foreign_key_list({table})").fetchall(),
                        conn.execute(f"PRAGMA index_list({table})").fetchall()) for table in tables
            }
            for table, (_columns, _fks, indexes) in definitions.items():
                definitions[table] = (*definitions[table], {
                    index[1]: conn.execute(f"PRAGMA index_xinfo({_q(index[1])})").fetchall() for index in indexes
                })
            assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
            stamp = conn.execute("SELECT version_num FROM alembic_version").fetchall()
            matches = [conn.execute(f"SELECT rowid FROM {table}_fts WHERE {table}_fts MATCH ?", (token,)).fetchall()
                       for table, token in (("facts", "v1orchid"), ("beliefs", "oldtoken"))]
        return schema, rows, definitions, stamp, matches

    before = snapshot()
    assert before[3:] == ([("0007",)], [[(1,)], [(1,)]])

    class AfterFirstAlterError(Exception):
        pass

    def inject(conn, cursor, statement, params, context, many):
        if statement == "ALTER TABLE facts ADD COLUMN owner TEXT":
            raise AfterFirstAlterError(statement)

    event.listen(Engine, "after_cursor_execute", inject)
    try:
        with pytest.raises(AfterFirstAlterError, match="ALTER TABLE facts ADD COLUMN owner TEXT"):
            command.upgrade(Config(ini), "0008")
    finally:
        event.remove(Engine, "after_cursor_execute", inject)
    assert snapshot() == before
    _v1_run(ini, "upgrade", "0008")
    after = snapshot()
    assert after[3:] == ([("0008",)], before[4])
    owner_tables = {"facts", "decisions", "beliefs"}
    assert [r for r in after[0] if not (r[0] == "table" and r[1] in owner_tables)] == [
        r for r in before[0] if not (r[0] == "table" and r[1] in owner_tables)
    ]
    for table in tables:
        if table in owner_tables:
            assert after[1][table] == [(*r, None, "legacy_label") for r in before[1][table]]
            assert after[2][table][0][:-2] == before[2][table][0]
            assert after[2][table][1:] == before[2][table][1:]
        else:
            assert after[1][table] == before[1][table]
            assert after[2][table] == before[2][table]
    _v1_run(ini, "downgrade", "0007")
    assert snapshot() == before

    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("ALTER TABLE beliefs ADD COLUMN owner INTEGER NOT NULL DEFAULT 0")
    occupied = snapshot()
    attempted = []

    def record(conn, cursor, statement, params, context, many):
        if statement.lstrip().upper().startswith("ALTER TABLE"):
            attempted.append(statement)

    event.listen(Engine, "before_cursor_execute", record)
    try:
        with pytest.raises(RuntimeError, match="0008 ownership columns have a conflicting definition: beliefs"):
            command.upgrade(Config(ini), "0008")
    finally:
        event.remove(Engine, "before_cursor_execute", record)
    assert not attempted and snapshot() == occupied
    asyncio.run(_check_sqlite_omission_matrix(tmp_path))


def _insert_named(conn, table, values):
    columns = ",".join(values)
    binds = ",".join("?" for _ in values)
    conn.execute(f"INSERT INTO {table} ({columns}) VALUES ({binds})", tuple(values.values()))


async def _check_sqlite_omission_matrix(root):
    from storage.models.belief import BeliefORM
    from storage.models.decision import DecisionORM
    from storage.models.fact import FactORM
    from storage.repositories import BeliefRepository, DecisionRepository, FactRepository

    from memory_server.models import Belief, Decision, Fact
    from memory_server.providers.sqlite_provider import SQLiteProvider

    table_models = {
        "facts": (FactORM, Fact, FactRepository, "get"),
        "decisions": (DecisionORM, Decision, DecisionRepository, "get"),
        "beliefs": (BeliefORM, Belief, BeliefRepository, "get_by_id"),
    }
    label = "direct:desk-a"
    stamp = "2026-01-01 00:00:00"

    def fields(table, key):
        data = dict(id=key, creator=label, source=label)
        if table == "facts":
            return dict(data, subject=key, predicate="uses", object="sqlite")
        if table == "decisions":
            return dict(data, context="v1 omission", choice=key, reason="sqlite")
        return dict(data, proposition=f"v1 omission {key}")

    def insert(conn, table, key):
        data = dict(fields(table, key), created_at=stamp, updated_at=stamp, confidence=1.0,
                    verification_status="candidate", lifecycle_state="active")
        if table == "beliefs":
            data.update(version=1, source_ids="[]", tags="[]", last_reinforced_at=stamp)
        else:
            data.update(version="1", dedup_key=key)
            if table == "decisions":
                data["rejected_alternatives"] = "[]"
        _insert_named(conn, table, data)

    ledger = {}
    for schema in ("migrated", "fresh"):
        folder = root / f"omission-{schema}"
        folder.mkdir()
        db = folder / "memory.db"
        if schema == "migrated":
            ini = _v1_ini(db)
            _v1_run(ini, "upgrade", "0007")
            with closing(sqlite3.connect(db)) as conn, conn:
                for table in table_models:
                    insert(conn, table, f"historical-{table}")
            _v1_run(ini, "upgrade", "0008")

        provider = SQLiteProvider(f"sqlite+aiosqlite:///{db}")
        try:
            await provider.initialize()
            with closing(sqlite3.connect(db)) as conn, conn:
                for table in table_models:
                    insert(conn, table, f"{schema}-{table}-raw")
            async with provider._session_factory() as session, session.begin():
                for table, (orm, domain, repo, _) in table_models.items():
                    key = f"{schema}-{table}-orm"
                    data = fields(table, key)
                    if table != "beliefs":
                        data["dedup_key"] = key
                    session.add(orm(**data))
                    await session.flush()
                    await repo(session).create(domain(**fields(table, f"{schema}-{table}-repo")))

            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                stamped = conn.execute("SELECT 1 FROM sqlite_schema WHERE name='alembic_version'").fetchone()
                if schema == "migrated":
                    assert stamped and conn.execute("SELECT version_num FROM alembic_version").fetchall() == [("0008",)]
                else:
                    assert stamped is None
                for table, (orm, _, repo, getter) in table_models.items():
                    expected = {
                        f"{schema}-{table}-{writer}": "unclassified" for writer in ("raw", "orm", "repo")
                    }
                    if schema == "migrated":
                        expected[f"historical-{table}"] = "legacy_label"
                    rows = conn.execute(f"SELECT id,creator,source,creator_kind,owner FROM {table}").fetchall()
                    assert sorted(rows) == sorted((key, label, label, kind, None) for key, kind in expected.items())
                    async with provider._session_factory() as reader:
                        for key, creator, source, kind, owner in rows:
                            model = await reader.get(orm, key)
                            public = await getattr(repo(reader), getter)(key)
                            assert (model.id, model.creator, model.source, model.creator_kind, model.owner) == (
                                key, creator, source, kind, owner,
                            )
                            assert (public.id, public.creator, public.source, public._creator_kind, public._owner) == (
                                key, creator, source, kind, owner,
                            )
                            writer = "historical" if kind == "legacy_label" else key.rsplit("-", 1)[1]
                            ledger[f"{schema}/{table}/{writer}"] = [key, creator, source, kind, owner]
        finally:
            await provider.close()
            _write(root / "omission-matrix.json", ledger)
    omitted = [row[0] for row in ledger.values() if row[3] == "unclassified"]
    assert len(omitted) == len(set(omitted)) == 18


def _remember_rows(db, record_id):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return {
            "facts": conn.execute(
                "SELECT creator,owner,creator_kind,subject,predicate,object,source FROM facts WHERE id=?",
                (record_id,),
            ).fetchall(),
            "receipts": conn.execute(
                "SELECT created_by,source,history FROM receipts WHERE id=?", (record_id,),
            ).fetchall(),
            "outbox": conn.execute(
                "SELECT record_type,operation,payload_json FROM outbox_entries WHERE record_id=?",
                (record_id,),
            ).fetchall(),
        }


def _remember_sql_trace(engine, emit):
    def record(conn, action, **fields):
        adapter = conn.connection.dbapi_connection
        emit(action, connection=id(adapter), task=asyncio.current_task().get_name(),
             physical=adapter._connection.in_transaction, **fields)

    @event.listens_for(engine, "after_cursor_execute")
    def executed(conn, cursor, statement, params, context, many):
        verb = statement.split()[0].upper()
        if verb in {"BEGIN", "SAVEPOINT", "RELEASE", "ROLLBACK", "INSERT", "UPDATE"}:
            record(conn, verb, sql=statement.splitlines()[0])

    @event.listens_for(engine, "handle_error")
    def failed(context):
        error = context.original_exception
        if context.statement and isinstance(error, sqlite3.Error):
            record(context.connection, "error", sql=context.statement.splitlines()[0],
                   code=error.sqlite_errorname, message=str(error))

    for action in ("commit", "rollback"):
        event.listen(engine, action, lambda conn, name=action: record(conn, name))


def _remember_transaction_cli(db, fault):
    """Instrument the real CLI app, worker, and repository without replacing their writes."""
    from storage.outbox import OutboxRepository
    from storage.outbox_worker import OutboxWorker
    from storage.repositories import FactRepository

    from memory_server.cli import app
    from memory_server.services.ingestion_service import MemoryIngestionService

    db = Path(db)
    read_done, poll_done = asyncio.Event(), asyncio.Event()
    original_find = FactRepository.find_existing
    original_poll = OutboxWorker._poll_once
    original_remember = MemoryIngestionService.remember_in_session
    original_add = OutboxRepository.add_entry
    request = None

    with (db.parent / "transaction.jsonl").open("x", encoding="utf-8", buffering=1) as log:
        def emit(action, **fields):
            print(_json({"action": action, **fields}), file=log)

        async def remember(self, session, **kwargs):
            nonlocal request
            request = asyncio.current_task()
            request.set_name("remember-request")
            identity = kwargs["caller_identity"]
            emit("identity", canonical=identity.canonical, identity_type=type(identity).__name__,
                 logical=session.in_transaction())
            return await original_remember(self, session, **kwargs)

        async def find(self, *args, **kwargs):
            result = await original_find(self, *args, **kwargs)
            if asyncio.current_task() is request and not fault:
                assert result is None
                emit("writer-read")
                read_done.set()
                await poll_done.wait()
            return result

        async def poll(self):
            asyncio.current_task().set_name("outbox-worker")
            if not fault:
                await read_done.wait()
            count = await original_poll(self)
            if not fault and not poll_done.is_set():
                emit("worker-poll", count=count)
                poll_done.set()
            return count

        async def add(self, **kwargs):
            entry = await original_add(self, **kwargs)
            emit("outbox-staged", id=entry.record_id)
            if not fault:
                before = _remember_rows(db, entry.record_id)
                emit("before-commit", rows=before)
                assert not any(before.values()), before
            else:
                # Force the real INSERT here to attribute the SQLite failure
                # to this delegating boundary, rather than a later flush.
                await self._session.flush()
            return entry

        FactRepository.find_existing = find
        OutboxWorker._poll_once = poll
        MemoryIngestionService.remember_in_session = remember
        OutboxRepository.add_entry = add
        _remember_sql_trace(Engine, emit)
        try:
            app()
        except SystemExit as exc:
            emit("cli-exit", code=exc.code)
            raise
        else:
            emit("cli-exit", code=0)


async def _check_remember_transaction(root, *, fault):
    db = root / "data/memory.db"
    db.parent.mkdir(parents=True)
    _v1_run(_v1_ini(db), "upgrade", "head")
    args = dict(subject="transaction-fault" if fault else "transaction-worker", predicate="uses",
                object="sqlite", source="direct:desk-a")
    with closing(sqlite3.connect(db)) as conn, conn:
        if fault:
            conn.execute("CREATE TRIGGER test_outbox_fault BEFORE INSERT ON outbox_entries "
                         "BEGIN SELECT RAISE(ABORT, 'v1 outbox insertion fault'); END")
        else:
            conn.execute(
                "INSERT INTO outbox_entries(id,record_id,record_type,operation,payload_json,status,"
                "retry_count,created_at) VALUES ('worker-seed','seed','skill','index_skill',?,"
                "'pending',0,'2026-01-01')", (_json({"purpose": "transaction witness", "steps": []}),),
            )

    from unittest.mock import patch

    from mcp.client import stdio

    response = None
    children = []
    start = stdio._create_platform_compatible_process

    async def observe_process(*args, **kwargs):
        process = await start(*args, **kwargs)
        children.append(process)
        return process

    async def call(session, _out):
        nonlocal response
        await session.initialize()
        response = await session.call_tool("remember", args)
        _write(root / "response.json", _dump(response))

    script = ("from tests.test_v1_owner_identity import _remember_transaction_cli; "
              f"_remember_transaction_cli({str(db)!r}, {fault!r})")
    with patch.object(stdio, "_create_platform_compatible_process", observe_process):
        async with asyncio.timeout(35):
            await _session([sys.executable, "-c", script, "serve", "--client-id", "desk-b"], call, root=root)
    [child] = children
    _write(root / "child-exit.json", child.returncode)
    assert child.returncode == 0

    trace = [json.loads(line) for line in (db.parent / "transaction.jsonl").read_text().splitlines()]
    assert trace[-1] == {"action": "cli-exit", "code": 0}, trace[-1]
    [identity] = [entry for entry in trace if entry["action"] == "identity"]
    assert identity == {"action": "identity", "canonical": "direct:desk-b", "logical": True,
                        "identity_type": "DirectCallerIdentity"}
    [record_id] = [entry["id"] for entry in trace if entry["action"] == "outbox-staged"]
    rows = _remember_rows(db, record_id)
    counts = tuple(map(len, rows.values()))
    _write(root / "fresh.json", {"id": record_id, "counts": counts, "rows": rows})
    writer = [entry for entry in trace if entry.get("task") == "remember-request"]
    assert len({entry["connection"] for entry in writer}) == 1, writer
    actions = [entry["action"] for entry in writer]
    if fault:
        assert response.isError, response
        [failure] = [entry for entry in writer if entry["action"] == "error"]
        assert failure["code"] == "SQLITE_CONSTRAINT_TRIGGER", failure
        assert failure["message"] == "v1 outbox insertion fault", failure
        assert failure["sql"].startswith("INSERT INTO outbox_entries "), failure
        assert actions.index("error") < actions.index("rollback") and "commit" not in actions
        assert counts == (0, 0, 0), (record_id, counts)
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("SELECT id FROM facts WHERE subject=? AND predicate=? AND object=?",
                                (args["subject"], args["predicate"], args["object"])).fetchall() == []
    else:
        assert not response.isError, response
        result = json.loads(response.content[0].text)
        assert result["fact"]["id"] == result["receipt"]["id"] == record_id
        assert counts == (1, 1, 1), (record_id, counts)
        assert rows["facts"] == [("direct:desk-b", "direct:desk-b", "known_identity", *args.values())]
        assert rows["receipts"] == [("user", args["source"], "[]")]
        [(kind, operation, payload)] = rows["outbox"]
        assert (kind, operation, json.loads(payload)) == ("fact", "index_fact", args)
        [read] = [i for i, entry in enumerate(trace) if entry["action"] == "writer-read"]
        [poll] = [i for i, entry in enumerate(trace) if entry["action"] == "worker-poll"]
        assert trace[poll]["count"] == 1
        worker = [entry for entry in trace[read+1:poll] if entry.get("task") == "outbox-worker"]
        assert any(entry["action"] == "UPDATE" and "outbox_entries" in entry["sql"] for entry in worker)
        assert any(entry["action"] == "commit" and entry["physical"] for entry in worker)
        assert all(entry["connection"] != writer[0]["connection"] for entry in worker)
        assert poll < trace.index(writer[0])
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("SELECT status FROM outbox_entries WHERE id='worker-seed'").fetchone() == (
                "completed",)
        inserts = [entry["sql"].split()[2] for entry in writer if entry["action"] == "INSERT"]
        assert inserts == ["facts", "receipts", "outbox_entries"], inserts
        assert actions.index("RELEASE") < actions.index("commit")
    assert actions.index("BEGIN") < actions.index("SAVEPOINT")
    assert all(entry["physical"] for entry in writer if entry["action"] != "rollback"), writer


async def _check_remember_caller_uow(root):
    from unittest.mock import patch

    from sqlalchemy.exc import IntegrityError
    from storage.repositories import FactRepository

    from memory_server.application.contracts import DirectCallerIdentity
    from memory_server.providers.sqlite_provider import SQLiteProvider
    from memory_server.services.ingestion_service import MemoryIngestionService

    root.mkdir()
    db = root / "memory.db"
    _v1_run(_v1_ini(db), "upgrade", "head")
    provider = SQLiteProvider(f"sqlite+aiosqlite:///{db}")
    await provider.initialize()
    factory = provider._session_factory
    service = MemoryIngestionService(factory, max_active_beliefs=10)
    trace = []
    _remember_sql_trace(provider.engine.sync_engine, lambda action, **fields: trace.append(
        {"action": action, **fields},
    ))
    args = dict(subject="uow-race", predicate="uses", object="sqlite", source="winner",
                caller_identity=DirectCallerIdentity("direct:desk-a"))
    other = {**args, "source": "loser", "confidence": 0.4,
             "caller_identity": DirectCallerIdentity("direct:desk-b")}
    race_read, winner_committed = asyncio.Event(), asyncio.Event()
    original_find, original_create = FactRepository.find_existing, FactRepository.create

    async def find(self, *query, **kwargs):
        result = await original_find(self, *query, **kwargs)
        if asyncio.current_task().get_name() == "race-loser" and not race_read.is_set():
            assert result is None
            trace.append({"action": "race-read"})
            race_read.set()
            await winner_committed.wait()
        return result

    async def create(self, fact):
        try:
            return await original_create(self, fact)
        except IntegrityError:
            trace.append({"action": "race-integrity-error", "id": fact.id})
            raise

    async def lose():
        async with factory() as session, session.begin():
            return await service.remember_in_session(session, **other)

    try:
        async with asyncio.timeout(10):
            with patch.object(FactRepository, "find_existing", find), patch.object(FactRepository, "create", create):
                async with asyncio.TaskGroup() as group:
                    loser = group.create_task(lose(), name="race-loser")
                    await race_read.wait()
                    winner = await service.remember(**args)
                    trace.append({"action": "winner-committed"})
                    winner_committed.set()
        kept = winner["fact"].id
        loser_id = loser.result()["fact"].id
        assert loser_id != kept
        assert loser.result()["receipt"].history == []
        assert not [entry for entry in trace if entry["action"] == "race-integrity-error"]
        race = [entry for entry in trace if entry.get("task") == "race-loser"]
        assert not [entry for entry in race if entry["action"] == "error"]
        [begin] = [entry for entry in race if entry["action"] == "BEGIN"]
        [savepoint] = [entry for entry in race if entry["action"] == "SAVEPOINT"]
        assert begin["physical"] and begin["connection"] == savepoint["connection"]
        markers = [entry["action"] for entry in trace]
        assert markers.index("race-read") < markers.index("winner-committed") < trace.index(begin)
        assert trace.index(begin) < trace.index(savepoint)
        before = _remember_rows(db, kept)
        assert tuple(map(len, before.values())) == (1, 1, 1)
        assert before["facts"][0][:3] == ("direct:desk-a", "direct:desk-a", "known_identity")
        loser_rows = _remember_rows(db, loser_id)
        assert tuple(map(len, loser_rows.values())) == (1, 1, 1)
        assert loser_rows["facts"][0][:3] == ("direct:desk-b", "direct:desk-b", "known_identity")

        start = len(trace)
        async with factory() as session:
            connection = await session.connection()
            await connection.exec_driver_sql("BEGIN")
            created = await service.remember_in_session(session, **{**other, "subject": "uow-rollback"})
            rolled_back = created["fact"].id
            assert not any(_remember_rows(db, rolled_back).values())
            await session.rollback()
        active = [entry["action"] for entry in trace[start:]]
        assert active.count("BEGIN") == 1 and "SAVEPOINT" in active and "commit" not in active
        assert not any(_remember_rows(db, rolled_back).values())

        start = len(trace)
        async with factory() as session:
            reinforced = await service.remember_in_session(session, **other)
            assert reinforced["fact"].id == loser_id
            assert len(reinforced["receipt"].history) == len(json.loads(loser_rows["receipts"][0][2])) + 1
            await session.rollback()
        assert not {"BEGIN", "SAVEPOINT", "commit"}.intersection(entry["action"] for entry in trace[start:])
        assert _remember_rows(db, kept) == before
        _write(root / "fresh.json", {"kept": kept, "loser": loser_id, "rolled_back": rolled_back,
                                     "rows": before, "rollback_rows": _remember_rows(db, rolled_back)})
    finally:
        await provider.close()
        _write(root / "trace.json", trace)


def test_identified_remember_sqlite_search(tmp_path):
    from memory_server.providers.sqlite_provider import SQLiteProvider

    asyncio.run(_check_remember_transaction(tmp_path / "fault", fault=True))
    asyncio.run(_check_remember_transaction(tmp_path / "worker", fault=False))
    asyncio.run(_check_remember_caller_uow(tmp_path / "uow"))

    root = tmp_path / "writer"
    db = root / "data/memory.db"
    db.parent.mkdir(parents=True)
    ini = _v1_ini(db)
    _v1_run(ini, "upgrade", "0007")
    with closing(sqlite3.connect(db)) as conn, conn:
        _historical_v1_fact(conn)
    _v1_run(ini, "upgrade", "0008")
    driver = [sys.executable, "-m", "memory_server.cli", "serve"]
    expected = {}
    sightings = []
    baseline = json.loads(Path("/inputs/base-wire-contract.json").read_text(encoding="utf-8"))

    async def write(client, object_value, source, extras):
        async def calls(session, out):
            init = await session.initialize()
            assert _contract(init, await session.list_tools()) == baseline
            await session.send_ping()
            ping = await session.call_tool("ping", {})
            assert not ping.isError and ping.content[0].text == '{"status": "ok"}'
            args = {"subject": "v1orchid", "predicate": "uses", "object": object_value, **extras}
            if source is not None:
                args["source"] = source
            response = await session.call_tool("remember", args)
            _write(tmp_path / f"remember-{object_value}.json", _dump(response))
            assert not response.isError, response.content[0].text
            fact = json.loads(response.content[0].text)["fact"]
            assert {"owner", "creator_kind"}.isdisjoint(fact)
            expected[fact["id"]] = (f"direct:{client}", object_value, "user" if source is None else source)
            search = await session.call_tool("search", {"query": "v1orchid", "limit": 2, **extras})
            assert not search.isError, search
            rows = json.loads(search.content[0].text)["results"]
            own = {key for key, (owner, _, _) in expected.items() if owner == f"direct:{client}"}
            ids = {row["id"] for row in rows}
            if len(own) == 1:
                assert ids == {"common", *own}
            else:
                assert len(ids) == 2 and ids <= {"common", *own}
            for row in rows:
                if row["id"] == "common":
                    assert (row["owner"], row["creator_kind"]) == (None, "legacy_label")
                else:
                    assert (row["owner"], row["creator_kind"]) == (
                        f"direct:{client}", "known_identity"
                    )
            sightings.append({"client": client, "fact": fact["id"], "ids": sorted(ids)})

        async with asyncio.timeout(35):
            await _session([*driver, "--client-id", client], calls, root=root)

    async def scenario():
        await write("desk-a", "alpha", None, {})
        await write("desk-b", "beta", "direct:desk-a", {"owner": "direct:desk-a"})
        await write("desk-a", "reconnected", "direct:desk-b", {"client_id": "desk-b"})
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("SELECT creator, owner, creator_kind FROM facts WHERE id='common'").fetchone() == (
                "direct:desk-a", None, "legacy_label",
            )
            for key, (owner, object_value, source) in expected.items():
                assert conn.execute(
                    "SELECT creator, owner, creator_kind, object, source FROM facts WHERE id=?", (key,),
                ).fetchone() == (owner, owner, "known_identity", object_value, source)
                assert conn.execute("SELECT created_by,source,history FROM receipts WHERE id=?", (key,)).fetchone() == (
                    "user", source, "[]",
                )
                [(kind, operation, payload)] = conn.execute(
                    "SELECT record_type,operation,payload_json FROM outbox_entries WHERE record_id=?", (key,),
                )
                assert (kind, operation) == ("fact", "index_fact")
                assert json.loads(payload) == {
                    "subject": "v1orchid", "predicate": "uses", "object": object_value, "source": source,
                }
        provider = SQLiteProvider(f"sqlite+aiosqlite:///{db}")
        await provider.initialize()
        try:
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("DROP TABLE facts_fts")
            own_b = next(key for key, (owner, _, _) in expected.items() if owner == "direct:desk-b")
            statements = []

            def trace(conn, cursor, statement, params, context, many):
                if "FROM facts " in statement or "FROM facts\n" in statement:
                    statements.append((statement, params))

            event.listen(provider.engine.sync_engine, "before_cursor_execute", trace)
            try:
                for query in ("v1orchid", None):
                    rows = await provider.search_facts(text=query, limit=2, owner_scope="direct:desk-b")
                    assert {row.id for row in rows} == {"common", own_b}
            finally:
                event.remove(provider.engine.sync_engine, "before_cursor_execute", trace)
            assert len(statements) == 2 and "LIKE" in statements[0][0] and "LIKE" not in statements[1][0]
            assert all("direct:desk-b" in params and 2 in params for _, params in statements)
            _write(tmp_path / "identified.json", {"wire": sightings, "committed": expected, "fallback": statements})
        finally:
            await provider.close()

    asyncio.run(scenario())
    asyncio.run(_check_search_before_cutoff(tmp_path))


def _fact_read_kind(statement):
    if re.search(r"\bfacts_fts\s+MATCH\b", statement):
        return "MATCH"
    if re.search(r"\bFROM facts\s+WHERE\b", statement):
        return "LIKE" if " LIKE " in statement else "no-text"
    return None


async def _check_search_before_cutoff(root):
    import pytest
    from sqlalchemy.exc import OperationalError

    from memory_server.providers.sqlite_provider import SQLiteProvider

    ledger = {}
    try:
        for caller, peer in (("desk-a", "desk-b"), ("desk-b", "desk-a")):
            folder = root / f"cutoff-{caller}"
            folder.mkdir()
            db = folder / "seed.db"
            ini = _v1_ini(db)
            _v1_run(ini, "upgrade", "0007")
            with closing(sqlite3.connect(db)) as conn, conn:
                _historical_v1_fact(conn)
            _v1_run(ini, "upgrade", "0008")
            scope = f"direct:{caller}"
            source = "cutoff-selected"
            with closing(sqlite3.connect(db)) as conn, conn:
                for key, owner, repetitions, padding, day, state, origin in (
                    (caller, scope, 3, 0, 3, "active", source),
                    (peer, f"direct:{peer}", 9, 0, 5, "active", source),
                    ("inactive", scope, 16, 0, 6, "archived", source),
                    ("unclassified", None, 6, 1, 4, "active", "cutoff-other"),
                ):
                    stamp = f"2026-01-0{day}"
                    _insert_named(conn, "facts", dict(
                        id=key, subject=("v1orchid " * repetitions + "padding " * padding).strip(),
                        predicate="uses", object=key, dedup_key=key, confidence=1,
                        creator=owner or scope, source=origin, created_at=stamp, updated_at=stamp,
                        verification_status="candidate", lifecycle_state=state, version="1",
                        owner=owner, creator_kind="known_identity" if owner else "unclassified",
                    ))
            with closing(sqlite3.connect(db)) as conn:
                assert conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0

            for branch in ("MATCH", "LIKE", "interrupt") if caller == "desk-a" else ("MATCH", "LIKE"):
                copy = folder / f"{branch}.db"
                shutil.copyfile(db, copy)
                provider = SQLiteProvider(f"sqlite+aiosqlite:///{copy}")
                engine = None
                calls = ledger[f"{caller}/{branch}"] = {}
                seen = []
                armed = False

                def observe(conn, cursor, statement, params, context, many):
                    if (kind := _fact_read_kind(statement)) is not None:
                        seen.append((kind, statement, params))
                        if armed and kind == "MATCH" and "facts.owner = ?" in statement:
                            conn.connection.dbapi_connection.run_async(
                                lambda connection: connection.set_progress_handler(lambda: 1, 1),
                            )

                async def check(name, ids, branches, *, scoped=True, query="v1orchid", **filters):
                    seen.clear()
                    rows = await provider.search_facts(
                        text=query, limit=2, owner_scope=scope if scoped else None, **filters,
                    )
                    actual = [row.id for row in rows]
                    calls[name] = {"ids": actual, "sql": list(seen), "filters": filters}
                    assert actual == ids and [item[0] for item in seen] == branches, calls[name]
                    for kind, statement, params in seen:
                        assert re.search(r"ORDER BY\s+.+\s+LIMIT\s+\?", statement, re.S), statement
                        assert (params[-1] if kind == "MATCH" else params[-2]) == 2, params
                        if query:
                            assert (f'"{query}"*' if kind == "MATCH" else f"%{query}%") in params
                        where = statement.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
                        assert ("facts.owner = ?" in where) == scoped, where
                        if scoped:
                            assert "facts.owner IS NULL" in where and "facts.creator_kind" in where
                            assert scope in params
                        else:
                            assert scope not in params
                        if kind == "MATCH":
                            assert params[7:9] == (filters.get("source"),) * 2
                            state = None if filters.get("include_inactive") else "active"
                            assert params[13:17] == (state,) * 4
                        else:
                            assert ("facts.lifecycle_state IN" in where) == (not filters.get("include_inactive"))
                            if not filters.get("include_inactive"):
                                assert {"active", "candidate", "validated"} <= set(params)
                            assert ("facts.source = ?" in where) == ("source" in filters)
                            if "source" in filters:
                                assert filters["source"] in params

                try:
                    await provider.initialize()
                    if branch == "LIKE":
                        with closing(sqlite3.connect(copy)) as conn, conn:
                            conn.execute("DROP TABLE facts_fts")
                    engine = provider.engine.sync_engine
                    event.listen(engine, "before_cursor_execute", observe)
                    if branch == "interrupt":
                        await check("healthy", [caller, "common"], ["MATCH"])
                        seen.clear()
                        armed = True
                        with pytest.raises(OperationalError) as error:
                            await provider.search_facts(text="v1orchid", limit=2, owner_scope=scope)
                        orig = error.value.orig
                        calls["interrupted"] = {"sql": list(seen), "code": getattr(orig, "sqlite_errorcode", None),
                                                "name": getattr(orig, "sqlite_errorname", None)}
                        assert isinstance(orig, sqlite3.OperationalError)
                        assert (orig.sqlite_errorcode, orig.sqlite_errorname) == (
                            sqlite3.SQLITE_INTERRUPT,
                            "SQLITE_INTERRUPT",
                        )
                        [(kind, statement, params)] = seen
                        assert kind == "MATCH" and (statement, params) == (error.value.statement, error.value.params)
                        assert (kind, statement, params) == calls["healthy"]["sql"][0]
                    else:
                        await check("unscoped", [peer, "unclassified"], [branch], scoped=False)
                        await check("scoped", [caller, "common"], [branch], include_inactive=False)
                        await check("inactive", ["inactive", caller], [branch], include_inactive=True)
                        await check("source", [caller], [branch], source=source, include_inactive=False)
                        await check(
                            "source-inactive", ["inactive", caller], [branch], source=source, include_inactive=True
                        )
                        if branch == "MATCH":
                            await check("zero-fts", [caller, "common"], ["MATCH", "LIKE"], query="orchid")
                        await check("no-text", [caller, "common"], ["no-text"], query=None)
                finally:
                    if engine is not None:
                        event.remove(engine, "before_cursor_execute", observe)
                    # No operation reuses the armed DBAPI connection; dispose it.
                    await provider.close()
    finally:
        _write(root / "pre-cutoff-search.json", ledger)


def test_facts_fts_rebuild_preserves_historical_match(tmp_path):
    from memory_server.models import Fact
    from memory_server.providers.sqlite_provider import SQLiteProvider

    db = tmp_path / "facts.db"
    historical = "synthetic-historical"
    new = "synthetic-new"
    match_sql = "SELECT facts.id FROM facts_fts JOIN facts ON facts.rowid=facts_fts.rowid WHERE facts_fts MATCH ?"
    source_probe = "SELECT 1 FROM facts LIMIT 1"
    docsize_probe = "SELECT 1 FROM facts_fts_docsize LIMIT 1"
    rebuild = "INSERT INTO facts_fts(facts_fts) VALUES ('rebuild')"
    ledger = {}

    def ids(conn):
        return sorted(row[0] for row in conn.execute(match_sql, ("v1orchid",)))

    async def open_and_check(path, label, check):
        provider = SQLiteProvider(f"sqlite+aiosqlite:///{path}")
        trace = []
        ledger[label] = trace

        def observe(conn, cursor, statement, params, context, many):
            if conn.engine.url.database == str(path):
                trace.append((statement, params))

        event.listen(Engine, "before_cursor_execute", observe)
        try:
            await provider.initialize()
            await check(provider, [statement for statement, _ in trace])
        finally:
            event.remove(Engine, "before_cursor_execute", observe)
            await provider.close()

    def fact(key, obj):
        return Fact(id=key, subject="v1orchid", predicate="uses", object=obj, confidence=1.0, source="manual")

    async def empty(provider, statements):
        assert source_probe in statements and docsize_probe not in statements and rebuild not in statements
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("SELECT 1 FROM facts LIMIT 1").fetchall() == []
            assert conn.execute(docsize_probe).fetchall() == []
        await provider.create_fact(fact(historical, "historical"))

    async def rebuilt(provider, statements):
        await provider.create_fact(fact(new, "new"))
        with closing(sqlite3.connect(db)) as conn:
            raw = ids(conn)
            indexed = sorted(row[0] for row in conn.execute(
                "SELECT facts.id FROM facts_fts_docsize JOIN facts ON facts_fts_docsize.id=facts.rowid",
            ))
        trace = ledger["rebuild"]
        start = len(trace)
        found = sorted(row.id for row in await provider.search_facts(text="v1orchid"))
        reads = [kind for statement, _ in trace[start:] if (kind := _fact_read_kind(statement))]
        ledger["rebuilt-ids"] = {"raw": raw, "indexed": indexed, "found": found, "reads": reads}
        assert raw == found == [historical, new], "CMMS_FTS_REBUILD_HISTORICAL_FACT_LOST"
        assert indexed == [historical, new] and reads == ["MATCH"]
        assert statements.index(source_probe) < statements.index(docsize_probe) < statements.index(rebuild)
        assert statements.count(rebuild) == 1

    async def scenario():
        await open_and_check(db, "fresh-empty", empty)
        with closing(sqlite3.connect(db)) as conn, conn:
            assert ids(conn) == [historical]
            for name in ("facts_ai", "facts_ad", "facts_au"):
                conn.execute(f"DROP TRIGGER {name}")
            conn.execute("DROP TABLE facts_fts")
            assert conn.execute("SELECT id FROM facts").fetchall() == [(historical,)]
            assert not conn.execute("SELECT 1 FROM sqlite_schema WHERE name='facts_fts'").fetchall()
        await open_and_check(db, "rebuild", rebuilt)

        async def warm(provider, statements):
            assert statements.index(source_probe) < statements.index(docsize_probe) and rebuild not in statements
            with closing(sqlite3.connect(db)) as conn:
                assert ids(conn) == [historical, new]

        await open_and_check(db, "warm", warm)
        folder = tmp_path / "migrated"
        folder.mkdir()
        migrated = folder / "memory.db"
        ini = _v1_ini(migrated)
        _v1_run(ini, "upgrade", "0007")  # Includes the actual 0002 FTS schema and triggers.
        with closing(sqlite3.connect(migrated)) as conn, conn:
            _historical_v1_fact(conn)
        _v1_run(ini, "upgrade", "0008")
        with closing(sqlite3.connect(migrated)) as conn:
            assert conn.execute(docsize_probe).fetchall() == [(1,)]
            assert conn.execute("SELECT version_num FROM alembic_version").fetchall() == [("0008",)]
            assert ids(conn) == ["common"]

        async def migrated_control(provider, statements):
            assert statements.index(source_probe) < statements.index(docsize_probe) and rebuild not in statements
            with closing(sqlite3.connect(migrated)) as conn:
                assert ids(conn) == ["common"]

        await open_and_check(migrated, "migrated", migrated_control)

    try:
        asyncio.run(scenario())
    finally:
        _write(tmp_path / "facts-fts-rebuild.json", ledger)
