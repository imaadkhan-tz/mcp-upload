"""What the operator can learn from the log when a backend or a sink fails.

The uploader gets a code and nothing more, so the log is the only place that says what
went wrong. It must say enough to act on, and never what the backend answered or a
credential, which the text of some HTTP errors contains.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from starlette.applications import Starlette

from mcp_upload import (
    Destination,
    IncomingFile,
    MemoryStore,
    Registry,
    UploadAborted,
    UploadGateway,
)
from tests.conftest import BASE_URL, multipart
from tests.test_live import free_port

KEY = "k3y-for-the-backend"
BODY = b"db1 said: password=hunter2"


@asynccontextmanager
async def backend(answer: bytes | None, *, waits_for_body: bool = True) -> AsyncIterator[int]:
    """A server on a real socket that gives ``answer`` to every request, or none at all."""
    done = asyncio.Event()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(asyncio.IncompleteReadError):  # it hung up first
            if waits_for_body:
                await reader.readuntil(b"0\r\n\r\n")
            writer.write(answer or b"")
            await done.wait()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        done.set()
        server.close()


async def upload(
    caplog: pytest.LogCaptureFixture, size: int = 10, **options: Any
) -> tuple[dict[str, Any], list[str]]:
    """Send one file to a destination. Returns the uploader's answer and the log's lines
    after the one that says the ticket was issued, with the record id as ``ID``."""
    if "sink" not in options:
        port = options.pop("port")
        scheme = options.pop("scheme", "http")
        options.setdefault("url", f"{scheme}://127.0.0.1:{port}/files/{{id}}?key={KEY}")
        options.setdefault("headers", {"Authorization": f"Bearer {KEY}"})
    http = options.pop("http", None)
    gateway = UploadGateway(
        base_url=BASE_URL,
        registry=Registry(Destination(name="reports", **options)),
        store=MemoryStore(),
        http=http,
    )
    caplog.set_level(logging.DEBUG, logger="mcp_upload")
    issued = await gateway.issue("reports")
    body, content_type = multipart([("file", "a.bin", b"x" * size, None)])
    app = Starlette(routes=gateway.routes())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
        reply = await client.post(
            issued.upload_url, content=body, headers={"Content-Type": content_type}
        )
    await gateway.aclose()
    lines = [r.getMessage() for r in caplog.records if r.name == "mcp_upload"]
    for secret in (KEY, "hunter2", issued.secret):
        assert secret not in caplog.text + reply.text  # caplog.text has the tracebacks too
    return reply.json(), [line.replace(issued.record.id, "ID") for line in lines[1:]]


async def test_a_refusal_is_logged_with_its_status(caplog: pytest.LogCaptureFixture) -> None:
    answer = b"HTTP/1.1 503 No\r\nContent-Length: %d\r\n\r\n%s" % (len(BODY), BODY)
    async with backend(answer) as port:
        reply, lines = await upload(caplog, port=port)
    assert reply["error"] == "upstream_rejected"
    assert set(reply) == {"id", "status", "error"}
    assert lines == [
        "backend for reports refused ID with HTTP 503",
        "refused ID: upstream_rejected",
    ]


async def test_an_answer_before_the_end_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    class Hasty(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return httpx.Response(201)  # without reading the body

    async with httpx.AsyncClient(transport=Hasty()) as http:
        reply, lines = await upload(caplog, 5_000_000, port=1, http=http)
    assert reply["error"] == "upstream_closed_early"
    assert lines[0] == "backend for reports answered HTTP 201 before it had all of ID"


async def test_a_refused_connection_is_logged_with_its_address(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port = free_port()
    reply, lines = await upload(caplog, port=port)
    assert reply["error"] == "upstream_unreachable"
    assert lines[0].startswith("no answer from the backend for reports on ID: ConnectError: ")
    assert "Connect call failed" in lines[0] and str(port) in lines[0]


async def test_a_host_with_no_address_that_answers_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # With several addresses, "localhost" for one, there is no single system error to show.
    class Refused(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            both = ExceptionGroup("two", [ConnectionRefusedError(61, "a"), OSError(65, "b")])
            raise httpx.ConnectError("All connection attempts failed") from both

    async with httpx.AsyncClient(transport=Refused()) as http:
        _, lines = await upload(caplog, port=1, http=http)
    assert lines[0].endswith("on ID: ConnectError: All connection attempts failed")


async def test_a_broken_connection_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    async with backend(b"HTTP/1.1 400 Bad Request\r\n\r\n", waits_for_body=False) as port:
        _, lines = await upload(caplog, port=port, scheme="https")
    assert "ConnectError: [SSL: " in lines[0]


async def test_a_timeout_is_logged_with_its_length(caplog: pytest.LogCaptureFixture) -> None:
    async with backend(None) as port:
        _, lines = await upload(caplog, port=port, timeout=0.2)
    assert lines[0] == "no answer from the backend for reports on ID: ReadTimeout after 0.2 s"


async def test_a_timeout_given_as_an_httpx_timeout_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with backend(None) as port:
        reply, lines = await upload(caplog, port=port, timeout=httpx.Timeout(5, read=0.2))
    assert reply["error"] == "upstream_unreachable"
    assert lines[0] == "no answer from the backend for reports on ID: ReadTimeout after 0.2 s"


@pytest.mark.parametrize("who", ["our header", "the backend"])
async def test_a_protocol_error_is_logged_without_what_it_quotes(
    caplog: pytest.LogCaptureFixture, who: str
) -> None:
    # Its text holds the header value, or the bytes, that broke the protocol.
    options: dict[str, Any] = {}
    if who == "our header":
        options["headers"] = {"Authorization": f"Bearer {KEY}\n"}
    async with backend(BODY + b"\r\n\r\n") as port:
        _, lines = await upload(caplog, port=port, **options)
    name = "LocalProtocolError" if who == "our header" else "RemoteProtocolError"
    assert lines[0] == f"no answer from the backend for reports on ID: {name}"


async def test_a_url_that_cannot_be_read_is_logged_without_its_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # A "/" in the password ends the host early, and httpx then quotes the first part of the
    # password as a bad port.
    reply, lines = await upload(caplog, port=1, url=f"https://user:{KEY}/x@backend.test/{{id}}")
    assert reply["error"] == "upstream_unreachable"
    assert lines[0] == "no answer from the backend for reports on ID: InvalidURL"


async def test_an_error_that_names_itself_as_its_cause_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Ring(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            error = httpx.ReadError("cut off")
            raise error from error

    async with httpx.AsyncClient(transport=Ring()) as http:
        _, lines = await upload(caplog, port=1, http=http)
    assert lines[0].endswith("on ID: ReadError: cut off")


async def _raises(upload: IncomingFile) -> None:
    raise RuntimeError("disk full")


async def _hangs(upload: IncomingFile) -> None:
    await asyncio.Event().wait()


async def _hangs_then_raises(upload: IncomingFile) -> None:
    try:
        await asyncio.Event().wait()
    finally:
        raise RuntimeError("could not clean up")


async def _stops(upload: IncomingFile) -> None:
    return


@pytest.mark.parametrize(
    ("sink", "line"),
    [
        (_raises, "sink for reports raised on ID: RuntimeError('disk full')"),
        (_hangs, "sink for reports ran out of time on ID (timeout 0.2 s)"),
        (_hangs_then_raises, "sink for reports raised on ID: RuntimeError('could not clean up')"),
        (_stops, "sink for reports returned before it had all of ID"),
    ],
)
async def test_a_failing_sink_is_logged(
    caplog: pytest.LogCaptureFixture, sink: Callable[[IncomingFile], Awaitable[None]], line: str
) -> None:
    _, lines = await upload(caplog, sink=sink, timeout=0.2)
    assert lines[0] == line
    assert len(lines) == 2


async def test_a_sinks_own_timeout_is_logged_as_its_own(caplog: pytest.LogCaptureFixture) -> None:
    async def own(upload: IncomingFile) -> None:
        raise TimeoutError("storage")

    _, lines = await upload(caplog, sink=own)
    assert lines[0] == "sink for reports raised on ID: TimeoutError('storage')"


async def test_an_upload_that_broke_off_is_not_blamed_on_the_backend(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls = []

    class Forgiving(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            calls.append(request.method)
            with contextlib.suppress(Exception):
                await request.aread()
            return httpx.Response(400)

    async with httpx.AsyncClient(transport=Forgiving()) as http:
        # Just over, so that only counting the bytes finds out, after the backend was called.
        reply, lines = await upload(caplog, 3_000_000, port=1, http=http, max_size=2_990_000)
    assert calls == ["PUT"]
    assert reply["error"] == "too_large"
    assert lines == ["refused ID: too_large"]


async def test_an_upload_that_broke_off_is_not_blamed_on_the_sink(
    caplog: pytest.LogCaptureFixture,
) -> None:
    aborted = []

    async def swallows(upload: IncomingFile) -> None:
        try:
            async for _ in upload:
                pass
        except UploadAborted as exc:
            aborted.append(exc.code)

    reply, lines = await upload(caplog, 3_000_000, sink=swallows, max_size=2_990_000)
    assert aborted == ["too_large"]
    assert reply["error"] == "too_large"
    assert lines == ["refused ID: too_large"]


# ----- printing ---------------------------------------------------------------------------


async def test_printing_a_ticket_shows_no_link() -> None:
    destination = Destination(name="reports", url="http://backend.test/{id}")
    gateway = UploadGateway(base_url=BASE_URL, registry=Registry(destination), store=MemoryStore())
    issued = await gateway.issue("reports")
    for text in (repr(issued), str(issued), f"{[issued]}"):
        assert issued.secret not in text
        assert issued.record.id in text
    await gateway.aclose()


def test_printing_a_destination_shows_no_credential() -> None:
    destination = Destination(
        name="reports",
        url=f"https://user:{KEY}@backend.test/{{id}}?key={KEY}",
        headers={"Authorization": f"Bearer {KEY}"},
    )
    assert KEY not in repr(destination)
    assert "reports" in repr(destination)


async def _store(upload: IncomingFile, key: str) -> None:
    return


def test_printing_a_destination_shows_nothing_its_sink_holds() -> None:
    destination = Destination(name="reports", sink=functools.partial(_store, key=KEY))
    assert KEY not in repr(destination)
