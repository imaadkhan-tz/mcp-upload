"""The official files extension over the wire, on both frameworks.

Requests are written as JSON-RPC, the way a client that supports the extension sends
them, and responses are compared with the shapes in its draft specification. Nothing
here reads this library's own types to decide what is right. The client half,
``send``, does what the specification tells clients to do with a target.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib.util
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import httpx
import pytest
from pydantic import Field
from starlette.applications import Starlette

from mcp_upload import Destination, MemoryStore, Registry, SqliteStore, UploadGateway
from tests.conftest import Upstream

HAS_OFFICIAL_SDK = importlib.util.find_spec("mcp.server.mcpserver") is not None
HAS_FASTMCP = importlib.util.find_spec("fastmcp") is not None

pytestmark = pytest.mark.skipif(not HAS_OFFICIAL_SDK, reason="official SDK 2.x not installed")

if HAS_OFFICIAL_SDK:
    from mcp.server.mcpserver import Context, MCPServer
    from mcp.shared.exceptions import MCPError
    from mcp_types import CallToolResult, InputRequiredResult, TextContent

    from mcp_upload.adapters import _files, mcp_files
    from mcp_upload.adapters import mcp as mcp_adapter

if HAS_FASTMCP:
    from fastmcp import Context as FastContext
    from fastmcp import FastMCP
    from fastmcp.tools import ToolResult

    from mcp_upload.adapters import fastmcp as fastmcp_adapter
    from mcp_upload.adapters import fastmcp_files

FILES = "io.modelcontextprotocol/files"
BASE = "http://localhost:8000"
DATA = b"quarterly numbers\n" * 50
BOTH: dict[str, Any] = {"upload": {}, "download": {}}

FRAMEWORKS = [
    "mcp",
    pytest.param("fastmcp", marks=pytest.mark.skipif(not HAS_FASTMCP, reason="no fastmcp")),
]


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def described(content: bytes = DATA, /, **changes: Any) -> dict[str, Any]:
    """A file argument as a client fills it."""
    file = {"id": "file-1", "name": "Q3 report.txt", "mimeType": "text/plain", "size": len(content)}
    return {**file, **changes}


class CountingStore(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.puts = 0

    async def put(self, record: Any) -> None:
        self.puts += 1
        await super().put(record)

    async def get(self, record_id: str) -> Any:
        # Hands over control as a store on a network would, so calls sent at once race.
        record = await super().get(record_id)
        await asyncio.sleep(0)
        return record


class Wire:
    """A server under test, spoken to in JSON-RPC over HTTP."""

    def __init__(self, http: httpx.AsyncClient, store: CountingStore, runs: list[Any]) -> None:
        self.http = http
        self.store = store
        #: What the tool body got, once per time it ran past the upload.
        self.runs = runs
        self._ids = 0

    async def rpc(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        declares: dict[str, Any] | None = None,
        revision: str = "2026-07-28",
    ) -> dict[str, Any]:
        self._ids += 1
        request_id = self._ids
        extensions = {} if declares is None else {FILES: declares}
        meta = {
            "io.modelcontextprotocol/protocolVersion": revision,
            "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {"extensions": extensions},
        }
        headers = {
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": revision,
            "Mcp-Method": method,
        }
        params = params or {}
        if "name" in params:
            headers["Mcp-Name"] = params["name"]
        body = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": {**params, "_meta": meta},
        }
        response = await self.http.post("/mcp", json=body, headers=headers)
        answer = response.json()
        assert answer["id"] == request_id
        return dict(answer)

    async def call(
        self,
        arguments: dict[str, Any],
        *,
        tool: str = "save",
        state: str | None = None,
        declares: dict[str, Any] | None = BOTH,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"name": tool, "arguments": arguments}
        if state is not None:
            params["requestState"] = state
        return await self.rpc("tools/call", params, declares=declares)

    async def send(
        self, target: dict[str, Any], data: bytes, file: dict[str, Any]
    ) -> httpx.Response:
        """Transfer one file the way the specification tells a client to."""
        assert ("url" in target) != ("path" in target)
        known = {"fileId", "url", "path", "method", "form", "headers", "credentials", "expiresAt"}
        assert set(target) <= known
        headers = target.get("headers", {})
        assert not {"authorization", "cookie"} & {name.lower() for name in headers}
        method = target.get("method", "PUT")
        if "form" not in target:
            return await self.http.request(method, target["url"], content=data, headers=headers)
        assert method == "POST"
        assert "content-type" not in {name.lower() for name in headers}
        form = target["form"]
        return await self.http.request(
            method,
            target["url"],
            data={field["name"]: field["value"] for field in form["fields"]},
            files={form["fileField"]: (file.get("name", "file"), data, file["mimeType"])},
            headers=headers,
        )

    async def upload(self, arguments: dict[str, Any], *contents: bytes, **call: Any) -> str:
        """The first call and every transfer it asks for. Returns the request state."""
        result = (await self.call(arguments, **call))["result"]
        targets = result["_meta"][FILES]["uploads"]
        files = arguments.get("files") or [arguments["file"]]
        by_id = {file["id"]: (file, data) for file, data in zip(files, contents, strict=True)}
        for target in targets:
            file, data = by_id[target["fileId"]]
            assert (await self.send(target, data, file)).status_code == 200
        return str(result["requestState"])


REPORTS = Destination(
    name="reports",
    url="http://backend.test/staging/{id}/{filename}",
    max_size=2000,
    accept=("text/*", "application/pdf"),
)
OPEN = Destination(name="reports", url="http://backend.test/open/{id}", max_size=2000)
EXPORT_URL = "https://storage.example.com/exports/q3.csv?sig=abc"


def make_gateway(upstream: Upstream, store: MemoryStore, **options: Any) -> UploadGateway:
    return UploadGateway(
        base_url=BASE,
        registry=options.pop("registry", None) or Registry(REPORTS),
        store=store,
        server_name="test",
        http=httpx.AsyncClient(transport=httpx.MockTransport(upstream.handler)),
        **options,
    )


def build(framework: str, gateway: UploadGateway, runs: list[Any], options: dict[str, Any]) -> Any:
    """The same tools on either framework. Their annotations are set by hand
    because each framework has its own context and result types."""
    server: Any
    context: Any
    result: Any
    if framework == "mcp":
        files: Any = mcp_files.FilesExtension(gateway, **options)
        server = MCPServer("files-test", extensions=[files])
        mcp_adapter.attach(server, gateway)
        context, result, ask = Context, CallToolResult, mcp_adapter.ask_for_upload
    else:
        files = fastmcp_files.FilesExtension(gateway, **options)
        server = FastMCP("files-test")
        server.add_extension(files)
        fastmcp_adapter.attach(server, gateway)
        context, result, ask = FastContext, ToolResult, fastmcp_adapter.ask_for_upload

    def answer(text: str, meta: dict[str, Any] | None = None) -> Any:
        if framework == "mcp":
            return CallToolResult(content=[TextContent(type="text", text=text)], _meta=meta)
        return ToolResult(content=text, meta=meta)

    def tool(argument: str, kind: Any) -> Callable[[Any], None]:
        def register(fn: Any) -> None:
            fn.__annotations__ = {
                argument: kind,
                "ctx": context,
                "return": result | InputRequiredResult,
            }
            server.tool()(fn)

        return register

    report = Annotated[_files.FileInput, _files.file_argument(REPORTS)]

    async def finish(ctx: Any, given: Any, **how: Any) -> Any:
        received = await files.receive(ctx, "reports", given, **how)
        if isinstance(received, InputRequiredResult):
            return received
        runs.append(received)
        return answer(f"Saved {len(received)}.")

    @tool("file", report)
    async def save(ctx, file):  # type: ignore[no-untyped-def]
        return await finish(ctx, file)

    @tool("file", report)
    async def save_repeatable(ctx, file):  # type: ignore[no-untyped-def]
        return await finish(ctx, file, once=False)

    @tool("files", list[report])
    async def save_many(ctx, files):  # type: ignore[no-untyped-def]
        return await finish(ctx, files)

    # The places an author can put a description.
    limits = Field(description="A PDF of up to 2 kB.", examples=["q3.pdf"])

    @tool("file", Annotated[report, limits])
    async def save_described(ctx, file):  # type: ignore[no-untyped-def]
        return await finish(ctx, file)

    @tool("file", report)
    async def save_described_by_default(ctx, file=limits):  # type: ignore[no-untyped-def]
        return await finish(ctx, file)

    @tool("files", list[Annotated[report, limits]])
    async def save_many_described(ctx, files):  # type: ignore[no-untyped-def]
        return await finish(ctx, files)

    checked = _files.file_argument(REPORTS, require_digest=True)

    @tool("file", Annotated[_files.FileInput, checked, limits])
    async def save_checked(ctx, file):  # type: ignore[no-untyped-def]
        return await finish(ctx, file)

    @tool("file", Annotated[_files.FileInput | None, checked, limits])
    async def save_checked_or_nothing(ctx, file=None):  # type: ignore[no-untyped-def]
        return await finish(ctx, file) if file is not None else answer("No file.")

    @tool("file", report | None)
    async def save_or_ask(ctx, file=None):  # type: ignore[no-untyped-def]
        if file is not None:
            return await finish(ctx, file)
        asked = await ask(ctx, gateway, "reports")
        return asked if isinstance(asked, InputRequiredResult) else answer(asked["status"])

    @tool("format", str)
    async def export(ctx, format="csv"):  # type: ignore[no-untyped-def]
        download = _files.Download(
            url=EXPORT_URL,
            size=len(DATA),
            media_type="text/csv",
            name="q3.csv",
            sha256=hashlib.sha256(DATA).hexdigest(),
            expires_at=datetime(2026, 12, 31, 12, 0, tzinfo=UTC),
        )
        return answer("Exported q3.csv.", files.downloads(ctx, [download]))

    @tool("format", str)
    async def export_or_refuse(ctx, format="csv"):  # type: ignore[no-untyped-def]
        files.require_downloads(ctx)
        return answer("Exported.")

    @tool("folder", str)
    async def broken(ctx, folder="x"):  # type: ignore[no-untyped-def]
        raise files.tool_error("no such folder")

    if framework == "mcp":
        return server.streamable_http_app(json_response=True)
    return server.http_app(path="/mcp", json_response=True)


Serve = Callable[..., Any]


@pytest.fixture(params=FRAMEWORKS)
def serve(request: pytest.FixtureRequest, upstream: Upstream) -> Serve:
    @asynccontextmanager
    async def start(
        options: dict[str, Any] | None = None, **gateway_options: Any
    ) -> AsyncIterator[Wire]:
        store = CountingStore()
        runs: list[Any] = []
        gateway = make_gateway(upstream, store, **gateway_options)
        app = build(request.param, gateway, runs, options or {})
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as http,
        ):
            yield Wire(http, store, runs)

    return start


def refused_state(answer: dict[str, Any]) -> bool:
    return bool(answer.get("error", {}).get("code") == -32602)


def tool_error(answer: dict[str, Any]) -> str:
    """The text of a result with ``isError: true``."""
    result = answer["result"]
    assert result["isError"] is True, result
    assert "requestState" not in result
    return str(result["content"][0]["text"])


FILE_SCHEMA = {
    "type": "object",
    "x-mcp-file": {"accept": ["text/*", "application/pdf"], "maxSize": 2000},
    "properties": {
        "id": {"type": "string", "minLength": 1, "maxLength": 128},
        "name": {"type": "string"},
        "mimeType": {"type": "string"},
        "size": {"type": "integer", "minimum": 0},
        "digest": {
            "type": "object",
            "properties": {"algorithm": {"const": "sha-256"}, "value": {"type": "string"}},
            "required": ["algorithm", "value"],
        },
    },
    "required": ["id", "mimeType", "size"],
}


async def test_discovery_advertises_uploads_and_no_inline_transfer(serve: Serve) -> None:
    async with serve() as wire:
        result = (await wire.rpc("server/discover"))["result"]
    assert result["capabilities"]["extensions"][FILES] == {"upload": {}}


async def test_file_arguments_are_marked_inline_on_the_object_itself(serve: Serve) -> None:
    async with serve() as wire:
        tools = (await wire.rpc("tools/list"))["result"]["tools"]
    schemas = {tool["name"]: tool["inputSchema"] for tool in tools}
    assert schemas["save"]["properties"]["file"] == FILE_SCHEMA
    assert schemas["save"]["required"] == ["file"]
    assert schemas["save_many"]["properties"]["files"]["items"] == FILE_SCHEMA
    optional = schemas["save_or_ask"]["properties"]["file"]
    assert optional["anyOf"] == [FILE_SCHEMA, {"type": "null"}]
    for schema in schemas.values():
        assert not {"x-mcp-file", "allOf", "anyOf", "oneOf", "$defs"} & set(schema)


async def test_a_file_argument_keeps_the_description_its_author_gave_it(serve: Serve) -> None:
    async with serve() as wire:
        tools = (await wire.rpc("tools/list"))["result"]["tools"]
    schemas = {tool["name"]: tool["inputSchema"] for tool in tools}
    words = {"description": "A PDF of up to 2 kB.", "examples": ["q3.pdf"]}
    assert schemas["save_described"]["properties"]["file"] == {**FILE_SCHEMA, **words}
    assert schemas["save_described_by_default"]["properties"]["file"] == {**FILE_SCHEMA, **words}
    assert schemas["save_many_described"]["properties"]["files"]["items"] == {
        **FILE_SCHEMA,
        **words,
    }
    optional = schemas["save_checked_or_nothing"]["properties"]["file"]
    assert optional["description"] == words["description"]
    # Only what the author wrote. The library's own words about the type stay out.
    assert "description" not in schemas["save"]["properties"]["file"]


async def test_a_tool_can_require_the_digest(serve: Serve) -> None:
    async with serve() as wire:
        tools = (await wire.rpc("tools/list"))["result"]["tools"]
        [schema] = [t["inputSchema"] for t in tools if t["name"] == "save_checked"]
        assert schema["properties"]["file"] == {
            **FILE_SCHEMA,
            "required": ["id", "mimeType", "size", "digest"],
            "description": "A PDF of up to 2 kB.",
            "examples": ["q3.pdf"],
        }

        for file in (described(), described(digest=None), described(b"")):
            text = tool_error(await wire.call({"file": file}, tool="save_checked"))
            assert "needs the file's sha-256 digest" in text
        assert wire.store.puts == 0
        assert wire.runs == []

        arguments = {"file": described(digest={"algorithm": "sha-256", "value": b64(DATA)})}
        state = await wire.upload(arguments, DATA, tool="save_checked")
        assert "result" in await wire.call(arguments, state=state, tool="save_checked")
        assert len(wire.runs) == 1


async def test_a_digest_is_not_asked_of_a_file_that_was_left_out(serve: Serve) -> None:
    async with serve() as wire:
        for arguments in ({}, {"file": None}):
            answer = await wire.call(arguments, tool="save_checked_or_nothing")
            assert answer["result"]["content"][0]["text"] == "No file."
        text = tool_error(await wire.call({"file": described()}, tool="save_checked_or_nothing"))
        assert "needs the file's sha-256 digest" in text


async def test_a_refusal_for_a_missing_digest_repeats_no_inline_data(serve: Serve) -> None:
    data = base64.b64encode(DATA).decode()
    async with serve() as wire:
        text = tool_error(await wire.call({"file": described(data=data)}, tool="save_checked"))
    assert "doesn't take a file's data" in text
    assert data[-12:] not in text


async def test_a_file_the_call_does_not_name_keeps_the_name_in_its_form(serve: Serve) -> None:
    file = described()
    del file["name"]
    async with serve() as wire:
        first = (await wire.call({"file": file}))["result"]
        [target] = first["_meta"][FILES]["uploads"]
        assert (await wire.send(target, DATA, {**file, "name": "own.txt"})).status_code == 200
        assert "result" in await wire.call({"file": file}, state=first["requestState"])
        [[received]] = wire.runs
    assert received.name == "own.txt"


@pytest.mark.parametrize("raw", [True, False], ids=["put", "form"])
@pytest.mark.parametrize("name", ['say "hi".txt', "say %22hi%22.txt"], ids=["quotes", "percent"])
async def test_a_file_keeps_its_name_whichever_way_it_travels(
    serve: Serve, upstream: Upstream, raw: bool, name: str
) -> None:
    # A form writes both of these names as the second one, so the form can't tell them apart.
    arguments = {"file": described(name=name)}
    async with serve(raw_uploads=raw) as wire:
        state = await wire.upload(arguments, DATA)
        assert "result" in await wire.call(arguments, state=state)
        [[received]] = wire.runs
    assert received.name == name
    assert upstream.requests[0].url.path == f"/staging/{received.record_id}/{name}"


@pytest.mark.parametrize("raw", [True, False], ids=["put", "form"])
async def test_a_file_reaches_the_destination_and_then_the_tool_runs(
    serve: Serve, upstream: Upstream, raw: bool
) -> None:
    file = described(digest={"algorithm": "sha-256", "value": b64(DATA)})
    async with serve(raw_uploads=raw) as wire:
        first = (await wire.call({"file": file}))["result"]
        assert first["resultType"] == "input_required"
        assert "inputRequests" not in first
        [target] = first["_meta"][FILES]["uploads"]
        assert target["fileId"] == "file-1"
        assert target["url"].startswith(f"{BASE}/upload/")
        assert target["credentials"] == "omit"
        assert datetime.fromisoformat(target["expiresAt"]).tzinfo is not None
        if raw:
            assert target["method"] == "PUT"
            assert target["headers"]["Content-Type"] == "text/plain"
        else:
            assert target["method"] == "POST"
            assert target["form"] == {"fields": [], "fileField": "file"}
        assert wire.runs == []

        assert (await wire.send(target, DATA, file)).status_code == 200
        second = (await wire.call({"file": file}, state=first["requestState"]))["result"]
    assert second["resultType"] == "complete"
    assert second["content"] == [{"type": "text", "text": "Saved 1."}]
    assert upstream.bodies == [DATA]
    [[received]] = wire.runs
    assert received.id == "file-1"
    assert received.name == "Q3 report.txt"
    assert received.media_type == "text/plain"
    assert received.size == len(DATA)
    assert received.sha256 == hashlib.sha256(DATA).hexdigest()
    # The record id is what finds the bytes at the destination.
    path = upstream.requests[0].url.path
    assert path == f"/staging/{received.record_id}/Q3 report.txt"


async def test_a_repeat_of_the_second_call_does_not_run_the_tool_again(serve: Serve) -> None:
    arguments = {"file": described()}
    async with serve() as wire:
        state = await wire.upload(arguments, DATA)
        assert "result" in await wire.call(arguments, state=state)
        assert refused_state(await wire.call(arguments, state=state))
        assert len(wire.runs) == 1


async def test_second_calls_sent_at_once_run_the_tool_once(serve: Serve) -> None:
    arguments = {"file": described()}
    async with serve() as wire:
        state = await wire.upload(arguments, DATA)
        answers = await asyncio.gather(*(wire.call(arguments, state=state) for _ in range(8)))
        assert len(wire.runs) == 1
    assert sum(refused_state(answer) for answer in answers) == 7


async def test_a_repeatable_tool_can_run_again_with_the_same_files(serve: Serve) -> None:
    arguments = {"file": described()}
    async with serve() as wire:
        state = await wire.upload(arguments, DATA, tool="save_repeatable")
        for _ in range(2):
            answer = await wire.call(arguments, state=state, tool="save_repeatable")
            assert answer["result"]["isError"] is False
        assert wire.runs[0] == wire.runs[1]


@pytest.mark.parametrize(
    "change",
    [{"arguments": {"file": described(name="other.txt")}}, {"tool": "save_repeatable"}],
    ids=["arguments", "tool"],
)
async def test_a_changed_second_call_is_refused_and_spends_nothing(
    serve: Serve, change: dict[str, Any]
) -> None:
    call = {"arguments": {"file": described()}, "tool": "save"}
    async with serve() as wire:
        state = await wire.upload(call["arguments"], DATA)
        assert refused_state(await wire.call(**{**call, **change}, state=state))
        swapped = "y" if state[40] == "x" else "x"
        assert refused_state(await wire.call(**call, state=state[:40] + swapped + state[41:]))
        assert wire.runs == []
        assert "result" in await wire.call(**call, state=state)
        assert len(wire.runs) == 1


@pytest.mark.parametrize(
    "declares", [None, {}, {"download": {}}, {"upload": {}, "revision": "later"}]
)
async def test_a_client_that_cannot_upload_is_told_what_is_missing(
    serve: Serve, declares: dict[str, Any] | None
) -> None:
    async with serve() as wire:
        answer = await wire.call({"file": described()}, declares=declares)
        assert answer["error"]["code"] == -32021
        assert answer["error"]["data"] == {
            "requiredCapabilities": {"extensions": {FILES: {"upload": {}}}}
        }
        assert wire.runs == []
        assert wire.store.puts == 0


@pytest.mark.parametrize(
    ("file", "says"),
    [
        (described(size=2001), "2001 bytes, over the limit of 2000"),
        (described(mimeType="image/png"), "is image/png. This tool takes text/*, application/pdf"),
        (described(mimeType="text"), "not a media type"),
        (described(mimeType="text/*"), "not a media type"),
        (described(mimeType="text/plain\r\nX: y"), "not a media type"),
        (described(data=base64.b64encode(DATA).decode()), "doesn't take a file's data"),
        (described(data=None), "doesn't take a file's data"),
        (described(digest={"algorithm": "sha-256", "value": "abc"}), "digest"),
        (described(b"", digest={"algorithm": "sha-256", "value": b64(b"x")}), "empty file"),
    ],
)
async def test_a_file_refused_on_its_description_gets_no_target(
    serve: Serve, file: dict[str, Any], says: str
) -> None:
    async with serve() as wire:
        assert says in tool_error(await wire.call({"file": file}))
        assert wire.runs == []
        assert wire.store.puts == 0


async def test_a_file_that_never_arrived_does_not_run_the_tool(serve: Serve) -> None:
    arguments = {"file": described()}
    async with serve() as wire:
        first = (await wire.call(arguments))["result"]
        text = tool_error(await wire.call(arguments, state=first["requestState"]))
        assert "never arrived" in text
        # The error goes to the model, so it must not carry the upload URL.
        assert "http" not in text
        assert wire.runs == []


@pytest.mark.parametrize(
    ("sent", "digest", "status", "error"),
    [
        (DATA[:-1], None, 422, "size_mismatch"),
        (DATA + b"x", None, 413, "never arrived"),
        (DATA[::-1], b64(DATA), 422, "digest_mismatch"),
    ],
    ids=["short", "long", "altered"],
)
async def test_bytes_that_differ_from_the_description_do_not_run_the_tool(
    serve: Serve, upstream: Upstream, sent: bytes, digest: str | None, status: int, error: str
) -> None:
    file = described()
    if digest is not None:
        file["digest"] = {"algorithm": "sha-256", "value": digest}
    async with serve(raw_uploads=True) as wire:
        first = (await wire.call({"file": file}))["result"]
        [target] = first["_meta"][FILES]["uploads"]
        assert (await wire.send(target, sent, file)).status_code == status
        text = tool_error(await wire.call({"file": file}, state=first["requestState"]))
        assert error in text
        assert wire.runs == []
    assert upstream.bodies == []


async def test_several_files_travel_in_one_upload_request(serve: Serve) -> None:
    contents = [b"first", b"", b"third"]
    arguments = {
        "files": [described(data, id=f"f{i}", name=f"{i}.txt") for i, data in enumerate(contents)]
    }
    async with serve() as wire:
        first = (await wire.call(arguments, tool="save_many"))["result"]
        # Nothing to transfer for the empty file, so it gets no target.
        assert [t["fileId"] for t in first["_meta"][FILES]["uploads"]] == ["f0", "f2"]
        state = await wire.upload(arguments, *contents, tool="save_many")
        assert "result" in await wire.call(arguments, state=state, tool="save_many")
        [received] = wire.runs
    assert [(f.id, f.name, f.size) for f in received] == [
        ("f0", "0.txt", 5),
        ("f1", "1.txt", 0),
        ("f2", "2.txt", 5),
    ]
    assert [f.sha256 for f in received] == [hashlib.sha256(c).hexdigest() for c in contents]
    assert received[1].record_id is None


async def test_one_missing_file_of_several_spends_none_of_them(serve: Serve) -> None:
    arguments = {"files": [described(DATA, id="a"), described(DATA, id="b")]}
    async with serve() as wire:
        first = (await wire.call(arguments, tool="save_many"))["result"]
        one, two = first["_meta"][FILES]["uploads"]
        assert (await wire.send(one, DATA, arguments["files"][0])).status_code == 200
        late = {"state": first["requestState"], "tool": "save_many"}
        assert "never arrived" in tool_error(await wire.call(arguments, **late))
        assert (await wire.send(two, DATA, arguments["files"][1])).status_code == 200
        assert (await wire.call(arguments, **late))["result"]["isError"] is False
        assert len(wire.runs) == 1


@pytest.mark.parametrize(
    ("count", "ids", "says"),
    [(3, "same", "same id"), (4, "distinct", "at most 3 files")],
)
async def test_a_call_with_too_many_or_ambiguous_files_is_refused(
    serve: Serve, count: int, ids: str, says: str
) -> None:
    names = [f"f{i}" if ids == "distinct" else "f" for i in range(count)]
    async with serve({"max_files": 3}) as wire:
        answer = await wire.call({"files": [described(id=n) for n in names]}, tool="save_many")
        assert says in tool_error(answer)
        assert wire.store.puts == 0


@pytest.mark.parametrize("extra", [{}, {"data": ""}], ids=["no data", "empty data"])
async def test_an_empty_file_needs_no_upload_and_no_declaration(
    serve: Serve, extra: dict[str, Any]
) -> None:
    async with serve() as wire:
        answer = await wire.call({"file": described(b"", **extra)}, declares=None)
        assert answer["result"]["isError"] is False
        [[received]] = wire.runs
        assert (received.size, received.record_id) == (0, None)
        assert wire.store.puts == 0


async def test_a_target_stops_working_before_the_request_state_does(serve: Serve) -> None:
    async with serve({"state_ttl": timedelta(hours=1)}) as wire:
        before = datetime.now(UTC)
        first = (await wire.call({"file": described()}))["result"]
    [target] = first["_meta"][FILES]["uploads"]
    lifetime = datetime.fromisoformat(target["expiresAt"]) - before
    assert timedelta(minutes=39) < lifetime < timedelta(minutes=41)


async def test_a_client_without_the_extension_still_gets_the_upload_page(serve: Serve) -> None:
    async with serve() as wire:
        first = (await wire.call({}, tool="save_or_ask", declares=None))["result"]
        url = first["inputRequests"]["upload"]["params"]["url"]
        assert FILES not in first["_meta"]
        page = await wire.http.get(url, headers={"Accept": "text/html"})
        assert page.status_code == 200 and "Upload a file" in page.text
        # The same tool takes an attached file from a client that has one.
        arguments = {"file": described()}
        state = await wire.upload(arguments, DATA, tool="save_or_ask")
        assert "result" in await wire.call(arguments, state=state, tool="save_or_ask")
        assert len(wire.runs) == 1


@pytest.mark.parametrize("declares", [None, {"upload": {}}, {"download": {}, "revision": "2"}])
async def test_downloads_go_only_to_a_client_that_takes_them(
    serve: Serve, declares: dict[str, Any] | None
) -> None:
    async with serve() as wire:
        with_it = (await wire.call({}, tool="export"))["result"]
        without = (await wire.call({}, tool="export", declares=declares))["result"]
    assert with_it["_meta"][FILES] == {
        "downloads": [
            {
                "name": "q3.csv",
                "mimeType": "text/csv",
                "size": 900,
                "digest": {"algorithm": "sha-256", "value": b64(DATA)},
                "url": EXPORT_URL,
                "credentials": "omit",
                "expiresAt": "2026-12-31T12:00:00+00:00",
            }
        ]
    }
    assert "storage.example.com" not in str(with_it["content"])
    assert "storage.example.com" not in str(without)
    assert without["content"] == with_it["content"]


def test_printing_a_download_shows_no_credential() -> None:
    download = _files.Download(
        url="https://x.test/f?sig=s3cret", size=1, name="a.csv", headers={"X-Key": "s3cret"}
    )
    assert "s3cret" not in repr(download)
    assert "a.csv" in repr(download)


@pytest.mark.parametrize(
    "wrong",
    [
        {"url": "http://storage.example.com/f"},
        {"url": "/f"},
        {"url": "https://user:secret@storage.example.com/f"},
        {"size": -1},
        {"media_type": "csv"},
        {"headers": {"Authorization": "Bearer x"}},
        {"headers": {"cookie": "a=b"}},
        {"headers": {"Host": "elsewhere"}},
        {"headers": {"Sec-Fetch-Mode": "cors"}},
        {"headers": {"X-Meta": "a\r\nX-Other: b"}},
        {"headers": {"X Meta": "a"}},
        {"headers": {"X-Meta": "a", "x-meta": "b"}},
        {"url": EXPORT_URL + "#page"},
        {"url": "https://storage.example.com/q3 report.csv"},
        {"sha256": "abcd"},
        {"sha256": "z" * 64},
        {"expires_at": datetime(2026, 1, 1)},
    ],
)
def test_a_download_clients_would_refuse_fails_where_it_is_built(wrong: dict[str, Any]) -> None:
    with pytest.raises(ValueError) as caught:
        _files.Download(**{"url": EXPORT_URL, "size": 1, **wrong})
    assert "secret" not in str(caught.value)


class Request:
    """A request as a tool's context reports it, for the parts no wire test reaches."""

    protocol_version = "2026-07-28"
    meta = {"io.modelcontextprotocol/clientCapabilities": {"extensions": {FILES: BOTH}}}


class Ctx:
    def __init__(self, state: str | None = None, request: Any = Request) -> None:
        self.request_state = state
        self.input_responses: Any = None
        self.request_context = request


async def deliver(gateway: UploadGateway, asked: Any, data: bytes) -> None:
    """Send ``data`` to the one target in an upload request."""
    [target] = asked.meta[FILES]["uploads"]
    app = Starlette(routes=gateway.routes())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as http:
        sent = {target["form"]["fileField"]: ("f.txt", data, "text/plain")}
        assert (await http.post(target["url"], files=sent)).status_code == 200


@pytest.mark.parametrize("stranger", ["mallory", None])
@pytest.mark.parametrize("once", [True, False])
async def test_another_user_cannot_finish_the_upload(
    upstream: Upstream, once: bool, stranger: str | None
) -> None:
    gateway = make_gateway(upstream, MemoryStore())
    files = mcp_files.FilesExtension(gateway)
    file = _files.FileInput(**described())
    asked = await files.receive(Ctx(), "reports", file, owner="alice")
    assert isinstance(asked, InputRequiredResult)
    await deliver(gateway, asked, DATA)
    retry = Ctx(asked.request_state)
    with pytest.raises(MCPError) as caught:
        await files.receive(retry, "reports", file, owner=stranger, once=once)
    assert caught.value.error.code == -32602
    received = await files.receive(retry, "reports", file, owner="alice", once=once)
    assert isinstance(received, list) and received[0].size == len(DATA)


@pytest.mark.parametrize(
    "other", [described(id="file-2"), described(b"other")], ids=["another id", "another size"]
)
async def test_a_state_issued_for_another_file_is_refused(
    upstream: Upstream, other: dict[str, Any]
) -> None:
    # The frameworks refuse changed arguments first. This is the check behind theirs.
    gateway = make_gateway(upstream, MemoryStore())
    files = mcp_files.FilesExtension(gateway)
    asked = await files.receive(Ctx(), "reports", _files.FileInput(**described()))
    assert isinstance(asked, InputRequiredResult)
    await deliver(gateway, asked, DATA)
    for state in (asked.request_state, "files1:[[1]]", "files1:{"):
        with pytest.raises(MCPError) as caught:
            await files.receive(Ctx(state), "reports", _files.FileInput(**other))
        assert caught.value.error.code == -32602


async def test_an_upload_that_needs_the_bearer_token_says_so(upstream: Upstream) -> None:
    async def alice(request: Any) -> str:
        return "alice"

    gateway = make_gateway(upstream, MemoryStore(), authenticate=alice, ticket_in_url=False)
    files = mcp_files.FilesExtension(gateway)
    asked = await files.receive(Ctx(), "reports", _files.FileInput(**described()), owner="alice")
    assert isinstance(asked, InputRequiredResult) and asked.meta is not None
    assert asked.meta[FILES]["uploads"][0]["credentials"] == "include"


async def test_a_request_of_an_older_revision_declares_nothing(upstream: Upstream) -> None:
    class Older(Request):
        protocol_version = "2025-11-25"

    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore()))
    download = _files.Download(url=EXPORT_URL, size=1)
    assert files.downloads(Ctx(), [download]) is not None
    assert files.downloads(Ctx(request=Older), [download]) is None
    assert files.downloads(Ctx(request=None), [download]) is None


async def test_a_full_store_is_a_tool_error_and_is_logged(
    upstream: Upstream, caplog: pytest.LogCaptureFixture
) -> None:
    gateway = make_gateway(upstream, MemoryStore(max_records=0))
    files = mcp_files.FilesExtension(gateway)
    with pytest.raises(files.tool_error, match="Too many uploads are pending"):
        await files.receive(Ctx(), "reports", _files.FileInput(**described()))
    assert "store is full" in caplog.text


async def test_a_call_over_the_owners_limit_holds_none_of_its_tickets(upstream: Upstream) -> None:
    # The client never sees these targets. If the ones made before the refusal stayed open,
    # asking again would be refused until they expired.
    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore(max_open_per_owner=2)))
    with pytest.raises(files.tool_error):
        await files.receive(Ctx(), "reports", some_files(3), owner="alice")
    asked = await files.receive(Ctx(), "reports", some_files(2), owner="alice")
    assert isinstance(asked, InputRequiredResult)


def some_files(count: int) -> list[_files.FileInput]:
    return [_files.FileInput(**{**described(), "id": f"file_{i}"}) for i in range(count)]


async def test_a_call_with_more_files_than_links_allowed_says_so(upstream: Upstream) -> None:
    # The owner holds none, so "you already have two" would be wrong, and waiting no help.
    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore(max_open_per_owner=2)))
    with pytest.raises(files.tool_error, match="3 files .* 2 unused .* fewer files"):
        await files.receive(Ctx(), "reports", some_files(3), owner="alice")
    await files.receive(Ctx(), "reports", some_files(2), owner="alice")
    with pytest.raises(files.tool_error, match="already has 2 upload links"):
        await files.receive(Ctx(), "reports", some_files(1), owner="alice")


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
async def test_refused_calls_do_not_fill_the_store(
    upstream: Upstream, kind: str, tmp_path: Path
) -> None:
    # Closed tickets no longer count against their owner, so if a store kept them, one user
    # could fill it for a day by repeating a call that is always refused.
    options = {"max_records": 30, "max_open_per_owner": 5}
    store: Any = (
        MemoryStore(**options) if kind == "memory" else SqliteStore(tmp_path / "t.db", **options)
    )
    files = mcp_files.FilesExtension(make_gateway(upstream, store))
    for _ in range(20):
        with pytest.raises(files.tool_error, match="fewer files"):
            await files.receive(Ctx(), "reports", some_files(6), owner="alice")
    for i in range(20):
        asked = await files.receive(Ctx(), "reports", some_files(1), owner=f"user-{i}")
        assert isinstance(asked, InputRequiredResult)


async def test_a_call_cut_short_by_a_full_store_gives_its_places_back(upstream: Upstream) -> None:
    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore(max_records=3)))
    with pytest.raises(files.tool_error, match="Too many uploads are pending"):
        await files.receive(Ctx(), "reports", some_files(4))
    assert isinstance(await files.receive(Ctx(), "reports", some_files(3)), InputRequiredResult)


class Failing(MemoryStore):
    """A store whose third ticket goes wrong as ``how`` says, once."""

    def __init__(self, how: Callable[[], Awaitable[None]]) -> None:
        super().__init__(max_open_per_owner=3)
        self.how: Callable[[], Awaitable[None]] | None = how
        self.puts = 0

    async def put(self, record: Any) -> None:
        self.puts += 1
        if self.puts == 3 and self.how is not None:
            how, self.how = self.how, None
            await how()
        await super().put(record)


@pytest.mark.parametrize("how", ["the store fails", "the request is cancelled"])
async def test_a_call_that_breaks_off_holds_none_of_its_tickets(
    upstream: Upstream, how: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("mcp_upload.gateway._RECORD_FOR", 0.2)  # "hang" never answers
    reached = asyncio.Event()

    async def fail() -> None:
        raise ConnectionError("store went away")

    async def hang() -> None:
        reached.set()
        await asyncio.Event().wait()

    gateway = make_gateway(upstream, Failing(fail if how == "the store fails" else hang))
    files = mcp_files.FilesExtension(gateway)
    call = asyncio.create_task(files.receive(Ctx(), "reports", some_files(3), owner="alice"))
    if how == "the store fails":
        with pytest.raises(ConnectionError):
            await call
    else:
        await reached.wait()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
    await asyncio.wait(gateway._recording)
    asked = await files.receive(Ctx(), "reports", some_files(3), owner="alice")
    assert isinstance(asked, InputRequiredResult)


async def test_tickets_that_cannot_be_closed_do_not_hide_the_refusal(
    upstream: Upstream, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Stuck(MemoryStore):
        async def finish(self, *args: Any, **kwargs: Any) -> Any:
            raise ConnectionError("store went away")

    monkeypatch.setattr("mcp_upload.gateway._RECORD_FOR", 0.05)
    files = mcp_files.FilesExtension(make_gateway(upstream, Stuck(max_open_per_owner=1)))
    with pytest.raises(files.tool_error, match="fewer files"):
        await files.receive(Ctx(), "reports", some_files(2), owner="alice")
    assert "the store did not confirm it" in caplog.text


async def test_a_refused_owner_is_logged_without_naming_them(
    upstream: Upstream, caplog: pytest.LogCaptureFixture
) -> None:
    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore(max_open_per_owner=1)))
    with pytest.raises(files.tool_error):
        await files.receive(Ctx(), "reports", some_files(2), owner="alice")
    assert "refused a file for reports" in caplog.text and "limit of 1" in caplog.text
    assert "alice" not in caplog.text


async def test_a_target_that_takes_a_bearer_token_needs_an_owner(upstream: Upstream) -> None:
    async def alice(request: Any) -> str:
        return "alice"

    gateway = make_gateway(upstream, MemoryStore(), authenticate=alice)
    files = mcp_files.FilesExtension(gateway)
    with pytest.raises(ValueError, match="owner"):
        await files.receive(Ctx(), "reports", _files.FileInput(**described()))


@pytest.mark.parametrize("before", ["state", "answers"])
async def test_a_tool_that_also_asks_for_input_fails_instead_of_uploading_twice(
    upstream: Upstream, before: str
) -> None:
    store = CountingStore()
    files = mcp_files.FilesExtension(make_gateway(upstream, store))
    ctx = Ctx("the tool's own state") if before == "state" else Ctx()
    if before == "answers":
        ctx.input_responses = {"confirm": {"action": "accept"}}
    with pytest.raises(RuntimeError, match="other input"):
        await files.receive(ctx, "reports", _files.FileInput(**described()))
    assert store.puts == 0


async def test_files_need_the_request_of_the_call(upstream: Upstream) -> None:
    files = mcp_files.FilesExtension(make_gateway(upstream, MemoryStore()))
    with pytest.raises(RuntimeError, match="background task"):
        await files.receive(Ctx(request=None), "reports", _files.FileInput(**described()))


async def test_a_type_a_raw_body_cannot_carry_gets_a_form_target(serve: Serve) -> None:
    file = described(mimeType="text/html")
    page = described(mimeType="multipart/related; boundary=x", id="file-1")
    async with serve(raw_uploads=True, registry=Registry(OPEN)) as wire:
        for given, method in ((file, "PUT"), (page, "POST")):
            first = (await wire.call({"file": given}))["result"]
            [target] = first["_meta"][FILES]["uploads"]
            assert target["method"] == method
            assert (await wire.send(target, DATA, given)).status_code == 200
            answer = await wire.call({"file": given}, state=first["requestState"])
            assert answer["result"]["isError"] is False


@pytest.mark.parametrize("raw", [True, False], ids=["put", "form"])
@pytest.mark.parametrize("name", ["r\u00e9sum\u00e9 \u4e2d.txt", 'the "final" one.txt', None])
async def test_the_name_the_tool_gets_is_the_one_the_destination_got(
    serve: Serve, upstream: Upstream, raw: bool, name: str | None
) -> None:
    file = described(mimeType="text/plain; charset=utf-8")
    if name is None:
        del file["name"]
    else:
        file["name"] = name
    async with serve(raw_uploads=raw) as wire:
        state = await wire.upload({"file": file}, DATA)
        assert (await wire.call({"file": file}, state=state))["result"]["isError"] is False
        [[received]] = wire.runs
    assert upstream.requests[0].url.path == f"/staging/{received.record_id}/{received.name}"
    assert received.media_type == "text/plain; charset=utf-8"


async def test_an_export_can_require_a_client_that_takes_downloads(serve: Serve) -> None:
    async with serve() as wire:
        declared = await wire.call({}, tool="export_or_refuse")
        assert declared["result"]["isError"] is False
        for direction in ("none", "upload"):
            declares: dict[str, Any] = {direction: {}}
            answer = await wire.call({}, tool="export_or_refuse", declares=declares)
            assert answer["error"]["code"] == -32021
            assert answer["error"]["data"] == {
                "requiredCapabilities": {"extensions": {FILES: {"download": {}}}}
            }


async def test_an_ordinary_tool_error_stays_a_result(serve: Serve) -> None:
    async with serve() as wire:
        assert "no such folder" in tool_error(await wire.call({}, tool="broken"))


def test_the_request_state_cannot_outlive_the_record(upstream: Upstream) -> None:
    gateway = make_gateway(upstream, MemoryStore(), retention=timedelta(minutes=30))
    with pytest.raises(ValueError, match="retention"):
        mcp_files.FilesExtension(gateway, state_ttl=timedelta(hours=1))
