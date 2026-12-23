"""Live end-to-end check of the official files extension over real sockets.

Starts the stress backend and an MCP server with the gateway attached and one tool,
``save(files)``, that takes files through ``io.modelcontextprotocol/files``. Then it
plays the client's part in plain JSON-RPC and HTTP, since no client library speaks the
extension yet, and reports counts and timings as JSON.

    python stress/files_flow.py [--framework mcp|fastmcp] [--form] [--flows 50]

``--form`` turns raw uploads off, so targets are POST forms instead of PUTs. Scenarios:

- ``good``: call, send the bytes, call again. The tool's size and digest, and the
  backend's commit, must match what was sent.
- ``several``: the same with three files and an empty one in a single call.
- ``race``: eight second calls at once. One runs the tool, seven get -32602.
- ``altered``: send bytes that differ from the declared digest. The upload must get
  422, the backend must not commit, and the second call must be an ``isError`` result.
- ``missing``: make the second call without sending the bytes. Same answer.
- ``changed``: change an argument in the second call. It must get -32602, and the
  unchanged call must still work afterwards.
- ``undeclared``: call without declaring the extension. It must get -32021.
"""

import argparse
import asyncio
import hashlib
import json
import os
import random
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated, Any

from sep_flow import HERE, MAX_SIZE, b64, free_port, summary, versions, wait_port

FILES = "io.modelcontextprotocol/files"
REVISION = "2026-07-28"


def serve(framework: str, form: bool, port: int, backend: str) -> None:
    import logging

    import uvicorn

    # Refused uploads and tool calls are expected here, and each one is logged.
    logging.disable(logging.ERROR)

    from mcp_types import InputRequiredResult

    from mcp_upload import Destination, MemoryStore, Registry, UploadGateway

    dest = Destination(name="files", url=f"{backend}/files/{{id}}", max_size=MAX_SIZE)
    gateway = UploadGateway(
        base_url=f"http://127.0.0.1:{port}",
        registry=Registry(dest),
        store=MemoryStore(),
        server_name="files-flow",
        raw_uploads=not form,
    )
    server: Any
    result_type: Any
    if framework == "mcp":
        from mcp.server.mcpserver import Context, MCPServer
        from mcp_types import CallToolResult, TextContent

        from mcp_upload.adapters.mcp import attach
        from mcp_upload.adapters.mcp_files import FileInput, FilesExtension, file_argument

        files = FilesExtension(gateway)
        server = MCPServer("files-flow", extensions=[files])
        attach(server, gateway)
        result_type = CallToolResult

        def answer(text: str) -> Any:
            return CallToolResult(content=[TextContent(type="text", text=text)])
    else:
        from fastmcp import Context, FastMCP
        from fastmcp.tools import ToolResult

        from mcp_upload.adapters.fastmcp import attach
        from mcp_upload.adapters.fastmcp_files import FileInput, FilesExtension, file_argument

        files = FilesExtension(gateway)
        server = FastMCP("files-flow")
        server.add_extension(files)
        attach(server, gateway)
        result_type = ToolResult

        def answer(text: str) -> Any:
            return ToolResult(content=text)

    async def save(ctx, arg):  # type: ignore[no-untyped-def]
        received = await files.receive(ctx, "files", arg)
        if isinstance(received, InputRequiredResult):
            return received
        return answer(json.dumps([[f.id, f.record_id, f.size, f.sha256] for f in received]))

    save.__annotations__ = {
        "ctx": Context,
        "arg": list[Annotated[FileInput, file_argument(dest)]],  # type: ignore[misc]
        "return": result_type | InputRequiredResult,
    }
    server.tool()(save)
    if framework == "mcp":
        app = server.streamable_http_app(json_response=True)
    else:
        app = server.http_app(path="/mcp", json_response=True)
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning", backlog=1024)


def described(i: int, data: bytes) -> dict[str, Any]:
    return {
        "id": f"file-{i}",
        "name": f"{i}.bin",
        "mimeType": "application/octet-stream",
        "size": len(data),
        "digest": {"algorithm": "sha-256", "value": b64(data)},
    }


class Run:
    def __init__(self, url: str, http: Any) -> None:
        self.url = url
        self.http = http
        self.timings: dict[str, list[float]] = {"first_call": [], "upload": [], "second_call": []}
        self.sent: dict[str, str] = {}  # record id -> sha256 hex of bytes that must commit

    async def call(
        self, given: list[dict[str, Any]], state: str | None = None, *, declare: bool = True
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "name": "save",
            "arguments": {"arg": given},
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": REVISION,
                "io.modelcontextprotocol/clientInfo": {"name": "files-flow", "version": "1"},
                "io.modelcontextprotocol/clientCapabilities": {
                    "extensions": {FILES: {"upload": {}}} if declare else {}
                },
            },
        }
        if state is not None:
            params["requestState"] = state
        started = time.perf_counter()
        response = await self.http.post(
            self.url,
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params},
            headers={
                "Accept": "application/json, text/event-stream",
                "MCP-Protocol-Version": REVISION,
                "Mcp-Method": "tools/call",
                "Mcp-Name": "save",
            },
        )
        phase = "first_call" if state is None else "second_call"
        self.timings[phase].append(time.perf_counter() - started)
        return dict(response.json())

    async def send(self, target: dict[str, Any], data: bytes) -> int:
        started = time.perf_counter()
        body: dict[str, Any] = {"content": data}
        if form := target.get("form"):
            body = {"files": {form["fileField"]: ("f.bin", data, "application/octet-stream")}}
        response = await self.http.request(
            target["method"], target["url"], headers=target.get("headers"), **body
        )
        self.timings["upload"].append(time.perf_counter() - started)
        return int(response.status_code)

    async def begin(self, given: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str]:
        result = (await self.call(given))["result"]
        assert result["resultType"] == "input_required", result
        assert "inputRequests" not in result, result
        return result["_meta"][FILES]["uploads"], result["requestState"]

    def finished(self, answer: dict[str, Any], contents: list[bytes]) -> None:
        result = answer["result"]
        assert not result.get("isError"), result
        rows = json.loads(result["content"][0]["text"])
        assert len(rows) == len(contents), rows
        for (_, record_id, size, sha256), data in zip(rows, contents, strict=True):
            assert (size, sha256) == (len(data), hashlib.sha256(data).hexdigest()), rows
            if data:
                self.sent[record_id] = sha256
            else:
                assert record_id is None, rows

    async def transfer(self, contents: list[bytes]) -> tuple[list[dict[str, Any]], str]:
        given = [described(i, data) for i, data in enumerate(contents)]
        targets, state = await self.begin(given)
        by_id = {file["id"]: data for file, data in zip(given, contents, strict=True) if data}
        assert [t["fileId"] for t in targets] == list(by_id), targets
        codes = await asyncio.gather(*(self.send(t, by_id[t["fileId"]]) for t in targets))
        assert set(codes) == {200}, codes
        return given, state

    async def good(self, i: int) -> None:
        contents = [random.randbytes(random.randint(1024, 256 * 1024))]
        given, state = await self.transfer(contents)
        self.finished(await self.call(given, state), contents)

    async def several(self, i: int) -> None:
        contents = [random.randbytes(20_000), b"", random.randbytes(1), random.randbytes(50_000)]
        given, state = await self.transfer(contents)
        self.finished(await self.call(given, state), contents)

    async def race(self, i: int) -> None:
        contents = [random.randbytes(4096), random.randbytes(4096)]
        given, state = await self.transfer(contents)
        answers = await asyncio.gather(*(self.call(given, state) for _ in range(8)))
        won = [answer for answer in answers if "result" in answer]
        assert len(won) == 1, f"{len(won)} of 8 second calls ran the tool"
        self.finished(won[0], contents)
        assert all(a["error"]["code"] == -32602 for a in answers if "error" in a), answers

    async def altered(self, i: int) -> None:
        given = [described(0, random.randbytes(4096))]
        [target], state = await self.begin(given)
        assert await self.send(target, random.randbytes(4096)) == 422
        result = (await self.call(given, state))["result"]
        assert result["isError"] and "digest_mismatch" in result["content"][0]["text"], result

    async def missing(self, i: int) -> None:
        given = [described(0, random.randbytes(4096))]
        _, state = await self.begin(given)
        result = (await self.call(given, state))["result"]
        assert result["isError"] and "never arrived" in result["content"][0]["text"], result

    async def changed(self, i: int) -> None:
        contents = [random.randbytes(4096)]
        given, state = await self.transfer(contents)
        answer = await self.call([{**given[0], "name": "other.bin"}], state)
        assert answer["error"]["code"] == -32602, answer
        self.finished(await self.call(given, state), contents)

    async def undeclared(self, i: int) -> None:
        answer = await self.call([described(0, b"x")], declare=False)
        assert answer["error"]["code"] == -32021, answer


async def drive(args: argparse.Namespace, url: str, backend: str) -> dict[str, Any]:
    import httpx

    gate = asyncio.Semaphore(args.concurrency)
    limits = httpx.Limits(max_connections=args.concurrency * 2)
    async with httpx.AsyncClient(limits=limits, timeout=60.0) as http:
        run = Run(url, http)
        scenarios: dict[str, tuple[int, Callable[[int], Awaitable[None]]]] = {
            "good": (args.flows, run.good),
            "several": (20, run.several),
            "race": (20, run.race),
            "altered": (10, run.altered),
            "missing": (10, run.missing),
            "changed": (10, run.changed),
            "undeclared": (10, run.undeclared),
        }
        results: dict[str, dict[str, Any]] = {
            name: {"flows": count, "passed": 0, "failed": 0}
            for name, (count, _) in scenarios.items()
        }

        async def one(name: str, i: int, flow: Callable[[int], Awaitable[None]]) -> None:
            async with gate:
                try:
                    await flow(i)
                    results[name]["passed"] += 1
                except Exception as exc:
                    results[name]["failed"] += 1
                    errors = results[name].setdefault("errors", [])
                    if len(errors) < 3:
                        errors.append(f"{type(exc).__name__}: {exc}"[:300])

        tasks = [one(name, i, flow) for name, (n, flow) in scenarios.items() for i in range(n)]
        random.shuffle(tasks)
        started = time.perf_counter()
        await asyncio.gather(*tasks)
        wall = time.perf_counter() - started
        stats = (await http.get(f"{backend}/_stats")).json()

    commits: dict[str, dict[str, Any]] = stats["commits"]
    right = sum(commits.get(rid, {}).get("sha256") == sha for rid, sha in run.sent.items())
    return {
        "framework": args.framework,
        "targets": "form" if args.form else "put",
        "python": sys.version.split()[0],
        "versions": versions(),
        "concurrency": args.concurrency,
        "wall_s": round(wall, 2),
        "scenarios": results,
        "backend": {
            "commits": len(commits),
            "expected_commits": len(run.sent),
            "commits_matching_sent_sha256": right,
            "incomplete_bodies": stats["incomplete"],
        },
        "timings": {phase: summary(values) for phase, values in run.timings.items()},
        "all_passed": all(entry["failed"] == 0 for entry in results.values())
        and right == len(run.sent) == len(commits),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--framework", choices=["mcp", "fastmcp"], default="mcp")
    parser.add_argument("--form", action="store_true", help="POST form targets instead of PUT")
    parser.add_argument("--flows", type=int, default=50, help="good flows")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--backend", default="", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.serve:
        serve(args.framework, args.form, args.port, args.backend)
        return

    env = dict(os.environ)
    bport, sport = free_port(), free_port()
    backend_url = f"http://127.0.0.1:{bport}"
    here = str(Path(__file__).resolve())
    command = [sys.executable, here, "--serve", "--framework", args.framework]
    command += ["--port", str(sport), "--backend", backend_url] + ["--form"] * args.form
    backend = subprocess.Popen([sys.executable, str(HERE / "backend.py"), str(bport)], env=env)
    server = subprocess.Popen(command, env=env)
    try:
        wait_port(bport)
        wait_port(sport)
        report = asyncio.run(drive(args, f"http://127.0.0.1:{sport}/mcp", backend_url))
    finally:
        for proc in (server, backend):
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
    print(json.dumps(report, indent=2))
    sys.exit(0 if report["all_passed"] else 1)


if __name__ == "__main__":
    main()
