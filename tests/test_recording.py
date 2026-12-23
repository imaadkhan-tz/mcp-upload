"""How an upload ended has to reach the store, whatever goes wrong on the way.

By the time the outcome is known the backend may already hold the file. If the record
is lost then, the uploader and the tool hear different stories.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

import httpx
import pytest
from starlette.applications import Starlette
from starlette.requests import Request

from mcp_upload import (
    Destination,
    IncomingFile,
    MemoryStore,
    Outcome,
    Record,
    Registry,
    Sink,
    Status,
    UploadGateway,
)
from mcp_upload import gateway as gateway_module
from tests.conftest import BASE_URL, multipart


class DatabaseDown(Exception):
    """What a database client raises: its own error, none of the built-in ones."""


class FailingStore(MemoryStore):
    """A store whose ``finish`` raises ``failures`` times, as a database that is
    failing over does. With ``written`` the record is saved before the error."""

    def __init__(self, failures: int, *, written: bool = False) -> None:
        super().__init__()
        self.failures = failures
        self.written = written
        self.finishes = 0

    async def finish(
        self, record_id: str, status: Status, outcome: Outcome, now: datetime
    ) -> Record | None:
        self.finishes += 1
        if self.finishes <= self.failures:
            if self.written:
                await super().finish(record_id, status, outcome, now)
            raise DatabaseDown("store is failing over")
        return await super().finish(record_id, status, outcome, now)


class Kept:
    """A sink that keeps what it was sent."""

    def __init__(self) -> None:
        self.files: list[bytes] = []

    async def __call__(self, upload: IncomingFile) -> None:
        self.files.append(b"".join([chunk async for chunk in upload]))


def build(store: MemoryStore, sink: Sink, **options: Any) -> tuple[UploadGateway, list[Record]]:
    finals: list[Record] = []

    async def hook(record: Record) -> None:
        finals.append(record)

    gateway = UploadGateway(
        base_url=BASE_URL,
        registry=Registry(Destination(name="sink", sink=sink, max_size=1000)),
        store=store,
        on_complete=hook,
        **options,
    )
    return gateway, finals


async def send(gateway: UploadGateway, url: str, data: bytes = b"hello") -> httpx.Response:
    body, content_type = multipart([("file", "a.txt", data, "text/plain")])
    app = Starlette(routes=gateway.routes())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
        return await client.post(url, content=body, headers={"Content-Type": content_type})


@pytest.mark.parametrize("written", [False, True])
async def test_an_outcome_is_recorded_once_the_store_recovers(written: bool) -> None:
    store, sink = FailingStore(2, written=written), Kept()
    gateway, finals = build(store, sink)
    issued = await gateway.issue("sink")
    response = await send(gateway, issued.upload_url)
    assert response.status_code == 200
    assert response.json()["status"] == "completed"
    assert sink.files == [b"hello"]
    assert (await gateway.status(issued.record.id))["status"] == "completed"
    assert [record.status for record in finals] == [Status.COMPLETED]


async def test_an_upload_that_cannot_be_recorded_is_not_reported_as_completed(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.3)
    store, sink = FailingStore(10**6), Kept()
    gateway, finals = build(store, sink)
    issued = await gateway.issue("sink")
    with caplog.at_level(logging.ERROR, logger="mcp_upload"):
        response = await send(gateway, issued.upload_url)
    assert response.status_code == 500
    assert response.json() == {
        "status": "failed",
        "error": "not_recorded",
        "id": issued.record.id,
    }
    # The hook is told too, with enough to find the file that was stored.
    (final,) = finals
    assert final.status is Status.FAILED
    assert final.outcome is not None
    assert (final.outcome.error, final.outcome.size) == ("not_recorded", 5)
    assert sink.files == [b"hello"]
    assert issued.record.id in caplog.text
    assert issued.secret not in caplog.text
    (error,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert error.exc_info and error.exc_info[0] is DatabaseDown


async def test_a_store_that_never_answers_does_not_hold_the_upload_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class HungStore(MemoryStore):
        async def finish(
            self, record_id: str, status: Status, outcome: Outcome, now: datetime
        ) -> Record | None:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.3)
    gateway, finals = build(HungStore(), Kept())
    issued = await gateway.issue("sink")
    response = await asyncio.wait_for(send(gateway, issued.upload_url), 5)
    assert (response.status_code, response.json()["error"]) == (500, "not_recorded")
    assert len(finals) == 1


async def test_a_record_deleted_during_the_upload_is_not_reported_as_completed() -> None:
    store = MemoryStore()

    async def sweeping(upload: IncomingFile) -> None:
        async for _ in upload:
            pass
        await store.sweep(issued.record.retention_until)

    gateway, finals = build(store, sweeping)
    issued = await gateway.issue("sink")
    response = await send(gateway, issued.upload_url)
    assert (response.status_code, response.json()["error"]) == (500, "not_recorded")
    assert [record.status for record in finals] == [Status.FAILED]


async def test_a_failed_upload_keeps_its_own_error_when_the_store_is_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.3)
    gateway, finals = build(FailingStore(10**6), Kept())
    issued = await gateway.issue("sink")
    response = await send(gateway, issued.upload_url, b"x" * 1001)
    assert (response.status_code, response.json()["error"]) == (413, "too_large")
    assert finals[0].outcome is not None and finals[0].outcome.error == "too_large"


async def test_an_unexpected_error_is_recorded_and_answered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Broken(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            raise RuntimeError("a bug in a custom transport")

    async with httpx.AsyncClient(transport=Broken()) as http:
        gateway = UploadGateway(
            base_url=BASE_URL,
            registry=Registry(Destination(name="files", url="http://backend.test/{id}")),
            store=MemoryStore(),
            http=http,
        )
        issued = await gateway.issue("files")
        response = await send(gateway, issued.upload_url)
    assert (response.status_code, response.json()["error"]) == (500, "internal")
    status = await gateway.status(issued.record.id)
    assert (status["status"], status["error"]) == ("failed", "internal")
    assert "a bug in a custom transport" in caplog.text  # for the operator
    assert "custom transport" not in response.text  # and not for the uploader


def request_for(url: str, body: bytes, content_type: str) -> Request:
    messages = [{"type": "http.request", "body": body, "more_body": False}]

    async def receive() -> dict[str, Any]:
        if messages:
            return messages.pop(0)
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    path = httpx.URL(url).path
    scope = {
        "type": "http",
        "method": "POST",
        "path": path,
        "query_string": b"",
        "headers": [(b"content-type", content_type.encode())],
        "path_params": {"ticket": path.rsplit("/", 1)[1]},
    }
    return Request(scope, receive)


async def test_an_upload_the_server_cancels_is_recorded_as_abandoned() -> None:
    reading = asyncio.Event()

    async def slow(upload: IncomingFile) -> None:
        reading.set()
        await asyncio.Event().wait()

    gateway, _ = build(MemoryStore(), slow)
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    upload = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await reading.wait()
    upload.cancel()
    with pytest.raises(asyncio.CancelledError):
        await upload
    await gateway.aclose()
    status = await gateway.status(issued.record.id)
    assert (status["status"], status["error"]) == ("failed", "abandoned")


async def test_closing_right_after_a_cancel_still_records_the_upload() -> None:
    # What uvicorn does at its shutdown timeout: it cancels the requests and goes on
    # without waiting for them, so none has run its cleanup when the gateway closes.
    reading = asyncio.Event()

    async def slow(upload: IncomingFile) -> None:
        reading.set()
        try:
            await asyncio.Event().wait()
        finally:
            for _ in range(5):  # a sink with some cleaning up to do
                await asyncio.sleep(0)

    gateway, _ = build(MemoryStore(), slow)
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    upload = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await reading.wait()
    upload.cancel()
    await gateway.aclose()
    status = await gateway.status(issued.record.id)
    assert (status["status"], status["error"]) == ("failed", "abandoned")
    with pytest.raises(asyncio.CancelledError):
        await upload


async def test_closing_does_not_wait_forever_for_an_upload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.2)
    reading = asyncio.Event()

    async def slow(upload: IncomingFile) -> None:
        reading.set()
        await asyncio.Event().wait()

    gateway, _ = build(MemoryStore(), slow)
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    upload = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await reading.wait()
    await asyncio.wait_for(gateway.aclose(), 5)
    assert not upload.done()  # nobody cancelled it, and it is not ours to cancel
    upload.cancel()
    with pytest.raises(asyncio.CancelledError):
        await upload


async def test_a_cancel_while_the_outcome_is_being_recorded_does_not_lose_it() -> None:
    recording, resume = asyncio.Event(), asyncio.Event()

    class SlowStore(MemoryStore):
        async def finish(
            self, record_id: str, status: Status, outcome: Outcome, now: datetime
        ) -> Record | None:
            recording.set()
            await resume.wait()
            return await super().finish(record_id, status, outcome, now)

    gateway, _ = build(SlowStore(), Kept())
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    upload = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await recording.wait()
    upload.cancel()
    with pytest.raises(asyncio.CancelledError):
        await upload
    closing = asyncio.create_task(gateway.aclose())
    await asyncio.wait({closing}, timeout=0.05)
    assert not closing.done()
    resume.set()
    await closing
    assert (await gateway.status(issued.record.id))["status"] == "completed"
