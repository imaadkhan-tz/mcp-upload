"""The upload page in real browsers: Chromium, Firefox and WebKit, which is Safari's engine.

The tests in ``tests/test_page.py`` read the page's HTML. This runs its script. A gateway
serves the page on loopback, and in front of it sit the faults a proxy or a network adds:
a cut connection, a size limit of the proxy's own, and a proxy that gives up waiting. Each
scenario uses the page as a person would, then compares what it says with the record.

    uv run --extra dev --with playwright playwright install chromium firefox webkit
    uv run --extra dev --with playwright python stress/browser.py

``--src`` runs another copy of the library, as in ``run.py``. Exits 1 if a check fails.
"""

from __future__ import annotations

import argparse
import asyncio
import socket
import sys
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

MB = 1 << 20
TITLE = "Upload a file"


def refused(status: int, code: str) -> Response:
    return JSONResponse({"status": "failed", "error": code}, status)


class Faults:
    """What stands between the browser and the gateway. ``by_path`` names the fault for an
    upload URL's POST, and each happens once. ``checks`` says which of the page's requests
    for the link's state get a proxy's error instead, in order."""

    ANSWERS = {
        "gives_up": HTMLResponse("<h1>proxy error</h1>", 504),
        "own_limit": HTMLResponse("<h1>proxy error</h1>", 413),
        "busy": refused(503, "too_many_uploads"),
        "not_recorded": refused(500, "not_recorded"),
    }

    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.by_path: dict[str, str] = {}
        self.checks: dict[str, list[bool]] = {}
        self.running: set[asyncio.Task[None]] = set()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        fault = None
        if scope["type"] == "http" and scope["method"] == "POST":
            fault = self.by_path.pop(scope["path"], None)
        elif (b"accept", b"application/json") in scope.get("headers", ()):
            checks = self.checks.get(scope["path"])
            if checks and checks.pop(0):
                await JSONResponse({"status": 502}, 502)(scope, receive, send)
                return
        if fault is None:
            await self.app(scope, receive, send)
            return
        body = []
        while (message := await receive()).get("more_body"):
            body.append(message)
        body.append(message)
        if fault in ("gives_up", "not_recorded"):  # the upload goes on, its answer is lost

            async def replay() -> Any:
                if body:
                    return body.pop(0)
                await asyncio.Event().wait()

            async def nowhere(message: Any) -> None:
                pass

            task = asyncio.create_task(self.app(scope, replay, nowhere))  # type: ignore[arg-type]
            self.running.add(task)
            task.add_done_callback(self.running.discard)
        await self.ANSWERS[fault](scope, receive, send)


class Cut:
    """A TCP relay to ``port`` that drops each connection after ``limit`` bytes."""

    def __init__(self, port: int, limit: int) -> None:
        self.to, self.limit = port, limit

    async def __aenter__(self) -> Cut:
        self.server = await asyncio.start_server(self.relay, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.server.close()

    async def relay(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        there, back = await asyncio.open_connection("127.0.0.1", self.to)

        async def copy(source: Any, sink: Any, limit: int | None) -> None:
            sent = 0
            while data := await source.read(1 << 16):
                sent += len(data)
                if limit is not None and sent > limit:
                    return
                sink.write(data)
                await sink.drain()

        both = [
            asyncio.create_task(copy(reader, back, self.limit)),
            asyncio.create_task(copy(there, writer, None)),
        ]
        await asyncio.wait(both, return_when=asyncio.FIRST_COMPLETED)
        for task in both:
            task.cancel()
        await asyncio.gather(*both, return_exceptions=True)
        for side in (writer, back):
            side.transport.abort()


class Person:
    """One browser tab and what someone does in it. They stay when asked about leaving."""

    def __init__(self, page: Any, files: Path, port: int) -> None:
        self.page, self.files, self.port = page, files, port
        self.asked: list[str] = []
        page.on("dialog", self.stay)

    async def stay(self, dialog: Any) -> None:
        self.asked.append(dialog.type)
        await dialog.dismiss()

    async def open(self, path: str, port: int | None = None) -> None:
        await self.page.goto(f"http://127.0.0.1:{port or self.port}{path}")

    async def pick(self, name: str, size: int) -> None:
        file = self.files / name
        file.write_bytes(b"x" * size)
        await self.page.set_input_files("input[type=file]", str(file))

    async def drop(self, *files: tuple[str, int, str]) -> None:
        await self.page.evaluate(
            """files => {
              const data = new DataTransfer();
              for (const [name, size, type] of files)
                data.items.add(new File([new Uint8Array(size)], name, {type}));
              document.dispatchEvent(new DragEvent("drop", {dataTransfer: data}));
            }""",
            [list(f) for f in files],
        )

    async def send(self) -> None:
        await self.page.click("button")

    async def says(self) -> str:
        return " ".join((await self.page.inner_text("body")).split())

    async def wait_for(self, *texts: str) -> str:
        """What the page says once it says one of ``texts``, or after 20 s, whatever that is."""
        try:
            await self.page.wait_for_function(
                "texts => texts.some(t => document.body.innerText.includes(t))",
                arg=texts,
                timeout=20_000,
            )
        except Exception as error:
            if "Timeout" not in str(error):
                raise
        return await self.says()


Scenario = Callable[["Bench", Person], Awaitable[list[tuple[str, str]]]]
SCENARIOS: dict[str, Scenario] = {}


def scenario(fn: Scenario) -> Scenario:
    SCENARIOS[fn.__name__] = fn
    return fn


class Bench:
    def __init__(self, gateway: Any, faults: Faults, port: int, let_go: asyncio.Event) -> None:
        self.gateway, self.faults, self.port = gateway, faults, port
        self.let_go = let_go  # ends the uploads to the "held" destination

    async def link(self, destination: str = "any", **options: Any) -> tuple[str, str]:
        issued = await self.gateway.issue(destination, **options)
        return "/" + issued.upload_url.split("/", 3)[3], issued.record.id

    async def record(self, record_id: str) -> str:
        status = await self.gateway.status(record_id)
        return str(status.get("error") or status["status"])


# Each returns pairs of what must appear and where it was looked for.


@scenario
async def upload(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    await person.open(path)
    await person.pick("report.bin", 5 * MB)
    await person.send()
    said = await person.wait_for("Upload complete")
    await person.page.reload()
    return [
        ("[]", str(person.asked)),
        ("name: report.bin", said),
        (f"size: {5 * MB}", said),
        ("go back to the app that gave you the link", said),
        ("completed", await bench.record(record)),
        ("has been used, and the file arrived", await person.says()),
    ]


@scenario
async def drop_two_then_one(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    await person.open(path)
    await person.drop(("old.txt", 10, "text/plain"))
    await person.drop(("a.txt", 10, "text/plain"), ("b.txt", 10, "text/plain"))
    said = await person.says()
    chosen = await person.page.evaluate("document.querySelector('input').files.length")
    before = await bench.record(record)
    await person.drop(("a.txt", 10, "text/plain"))
    await person.send()
    return [
        ("takes a single file", said),
        ("0", str(chosen)),
        ("issued", before),
        ("name: a.txt", await person.wait_for("Upload complete")),
    ]


@scenario
async def wrong_file_then_right(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link("image")
    await person.open(path)
    checks = []
    for name, size, why in (
        ("notes.txt", 10, "doesn't accept this type"),
        ("big.png", MB + 1, "larger than this link allows"),
    ):
        await person.pick(name, size)
        await person.send()
        checks += [(why, await person.says()), ("issued", await bench.record(record))]
    await person.pick("small.png", MB)
    await person.send()
    return [*checks, ("name: small.png", await person.wait_for("Upload complete"))]


@scenario
async def exact_type(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link("pdf")
    await person.open(path)
    await person.drop(("a.txt", 10, "text/plain"))
    said, before = await person.says(), await bench.record(record)
    await person.drop(("a.pdf", 10, "application/pdf"))
    await person.send()
    return [
        ("doesn't accept this type", said),
        ("issued", before),
        ("name: a.pdf", await person.wait_for("Upload complete")),
    ]


@scenario
async def saved_again_after_choosing(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    await person.open(path)
    await person.pick("report.bin", 1000)
    await asyncio.sleep(1.1)  # WebKit compares modification times in whole seconds
    (person.files / "report.bin").write_bytes(b"y" * 2000)
    await person.send()
    said = await person.wait_for("Choose it again", "Upload complete", "Upload failed")
    if "Choose it again" not in said:
        # Firefox doesn't notice, and a file that grew arrives broken. Nothing in the page
        # can tell beforehand, so it has to say what happened.
        return [
            ("didn't arrive complete. (truncated) Ask for a new link", said),
            ("truncated", await bench.record(record)),
        ]
    before = await bench.record(record)
    await person.pick("report.bin", 2000)
    await person.send()
    return [("issued", before), ("size: 2000", await person.wait_for("Upload complete"))]


@scenario
async def proxy_limit_then_smaller(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    bench.faults.by_path[path] = "own_limit"
    await person.open(path)
    await person.pick("big.bin", 2 * MB)
    await person.send()
    said = await person.wait_for("try again")
    before = await bench.record(record)
    await person.pick("small.bin", 10)
    await person.send()
    return [
        ("refused the file as too large. (HTTP 413) This link still works", said),
        ("issued", before),
        ("name: small.bin", await person.wait_for("Upload complete")),
    ]


@scenario
async def proxy_gives_up(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link("slow")  # its sink takes 3 s after the last byte
    bench.faults.by_path[path] = "gives_up"
    bench.faults.checks[path] = [True, False, True]  # the proxy fails some of these too
    await person.open(path)
    await person.pick("report.bin", MB)
    await person.send()
    waiting = await person.wait_for("Waiting")
    return [
        ("Waiting for the server to confirm", waiting),
        (
            "Upload complete A file has arrived through this link. You can close this page",
            await person.wait_for("Upload complete"),
        ),
        ("completed", await bench.record(record)),
    ]


@scenario
async def proxy_stays_down(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    bench.faults.by_path[path] = "gives_up"
    bench.faults.checks[path] = [True] * 9
    await person.open(path)
    await person.pick("report.bin", 1000)
    await person.send()
    said = await person.wait_for("try again")
    arrived = await bench.record(record)
    bench.faults.checks[path] = []
    await person.send()
    return [
        ("Not confirmed.", said),  # it can't know, and in fact the file arrived
        ("completed", arrived),
        ("Link already used A file has arrived", await person.wait_for("already used")),
    ]


@scenario
async def server_refuses_mid_record(bench: Bench, person: Person) -> list[tuple[str, str]]:
    # The gateway said why it failed, and the record doesn't show an end yet.
    path, record = await bench.link("slow")
    bench.faults.by_path[path] = "not_recorded"
    await person.open(path)
    await person.pick("report.bin", 1000)
    await person.send()
    said = await person.wait_for("Ask for a new link", "Waiting")
    return [("(not_recorded) Ask for a new link", said), ("redeemed", await bench.record(record))]


@scenario
async def own_uploads_running(bench: Bench, person: Person) -> list[tuple[str, str]]:
    # Another file of the same user's is on its way, and the gateway allows one at a time.
    other, running = await bench.link("held", owner="alice")
    path, record = await bench.link(owner="alice")
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{bench.port}") as client:
        bench.let_go.clear()
        sending = asyncio.create_task(client.post(other, files={"file": b"x"}))
        while await bench.record(running) != "redeemed":
            await asyncio.sleep(0.01)
        await person.open(path)
        await person.pick("report.bin", 1000)
        await person.send()
        said = await person.wait_for("try again")
        before = await bench.record(record)
        bench.let_go.set()
        await sending
    await person.send()
    return [
        ("Too many of your uploads are running. Wait for one to finish.", said),
        ("This link still works", said),
        ("issued", before),
        ("name: report.bin", await person.wait_for("Upload complete")),
    ]


@scenario
async def connection_cut(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    async with Cut(bench.port, 4 * MB) as cut:
        await person.open(path, cut.port)
        await person.pick("report.bin", 40 * MB)
        await person.send()
        said = await person.wait_for("Ask for a new link")
    return [
        ("connection broke before the whole file arrived", said),
        ("client_disconnected", await bench.record(record)),
    ]


@scenario
async def offline_then_back(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, _ = await bench.link()
    await person.open(path)
    await person.pick("report.bin", 1000)
    await person.page.context.set_offline(True)
    await person.send()
    said = await person.wait_for("try again")
    await person.page.context.set_offline(False)
    await person.send()
    done = await person.wait_for("Upload complete")
    await person.page.reload()
    return [
        ("Check your connection and try again", said),
        ("name: report.bin", done),
        ("[]", str(person.asked)),
    ]


@scenario
async def link_expires_while_open(bench: Bench, person: Person) -> list[tuple[str, str]]:
    from datetime import timedelta

    path, _ = await bench.link(ttl=timedelta(seconds=2))
    await person.open(path)
    await person.pick("report.bin", 1000)
    await asyncio.sleep(2.1)
    await person.send()
    said = await person.wait_for("Ask for a new link")
    return [("This link has expired. (ticket_expired)", said)]


@scenario
async def second_tab(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, record = await bench.link()
    tabs = [person]
    for _ in range(2):
        tabs.append(Person(await person.page.context.new_page(), person.files, person.port))
    for number, tab in enumerate(tabs):
        await tab.open(path)
        await tab.pick(f"{number}.bin", 1000)
    await person.send()
    checks = [("name: 0.bin", await person.wait_for("Upload complete"))]
    for tab, fault in zip(tabs[1:], (None, "busy"), strict=True):
        if fault:  # refused for another reason, before the gateway looks at the ticket
            bench.faults.by_path[path] = fault
        await tab.send()
        said = await tab.wait_for("already used", "Upload complete")
        checks.append(("Link already used A file has arrived", said))
    return [*checks, ("completed", await bench.record(record))]


@scenario
async def leave_mid_upload(bench: Bench, person: Person) -> list[tuple[str, str]]:
    path, _ = await bench.link("slow")
    await person.open(path)
    await person.pick("report.bin", 1000)
    await person.send()
    await person.wait_for("Sending.", "Sent ")
    await person.page.close(run_before_unload=True)
    said = await person.wait_for("Upload complete")
    return [("beforeunload", str(person.asked)), ("Upload complete", said)]


async def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--src", default="src")
    parser.add_argument("--browsers", default="chromium,firefox,webkit")
    parser.add_argument("--only", default=",".join(SCENARIOS))
    args = parser.parse_args()
    src = Path(args.src).resolve()
    sys.path.insert(0, str(src))

    from playwright.async_api import async_playwright

    import mcp_upload
    from mcp_upload import Destination, IncomingFile, MemoryStore, Registry, UploadGateway

    if not Path(mcp_upload.__file__).is_relative_to(src):
        parser.error(f"no mcp_upload in {src}")

    def sink(pause: float) -> Callable[[IncomingFile], Awaitable[None]]:
        async def take(upload: IncomingFile) -> None:
            async for _ in upload:
                pass
            await asyncio.sleep(pause)

        return take

    let_go = asyncio.Event()

    async def held(upload: IncomingFile) -> None:
        async for _ in upload:
            pass
        await let_go.wait()

    def policy(text: str) -> bool:  # Firefox asks for an icon by itself
        return text.startswith("policy: ") and not text.endswith("/favicon.ico")

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    gateway = UploadGateway(
        base_url=f"http://127.0.0.1:{port}",
        store=MemoryStore(),
        max_in_flight_per_owner=1,  # only links with an owner count, which is one scenario
        registry=Registry(
            Destination(name="any", sink=sink(0)),
            Destination(name="slow", sink=sink(3)),
            Destination(name="held", sink=held),
            Destination(name="image", sink=sink(0), max_size=MB, accept=("image/*",)),
            Destination(name="pdf", sink=sink(0), accept=("application/pdf",)),
        ),
    )
    faults = Faults(Starlette(routes=gateway.routes()))
    server = uvicorn.Server(uvicorn.Config(faults, log_level="error", lifespan="off"))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    bench = Bench(gateway, faults, port, let_go)
    failures = 0
    async with async_playwright() as playwright:
        for name in args.browsers.split(","):
            browser = await getattr(playwright, name).launch()

            async def run(which: str, browser: Any = browser) -> list[str]:
                context = await browser.new_context()
                broken: list[str] = []  # the page's own policy must allow all it does
                await context.add_init_script(
                    "addEventListener('securitypolicyviolation', e => console.error("
                    "'policy: ' + e.effectiveDirective + ' ' + e.blockedURI))"
                )
                context.on("weberror", lambda e: broken.append(str(e.error)))
                context.on("console", lambda m: broken.append(m.text) if policy(m.text) else None)
                with tempfile.TemporaryDirectory() as files:
                    person = Person(await context.new_page(), Path(files), port)
                    try:
                        checks = await asyncio.wait_for(SCENARIOS[which](bench, person), 60)
                    except Exception as error:
                        return [f"{type(error).__name__}: {str(error).splitlines()[:1]}"]
                    finally:
                        await context.close()
                wrong = [f"{want!r} not in {got!r}" for want, got in checks if want not in got]
                return wrong + broken

            names = args.only.split(",")
            for which, wrong in zip(
                names, await asyncio.gather(*(run(n) for n in names)), strict=True
            ):
                failures += bool(wrong)
                print(f"{'FAIL' if wrong else 'ok  '} {name} {browser.version} {which}")
                for line in wrong:
                    print(f"       {line}")
            await browser.close()
    server.should_exit = True
    await serving
    await gateway.aclose()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
