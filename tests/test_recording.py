"""How an upload ended has to reach the store, whatever goes wrong on the way.

By the time the outcome is known the backend may already hold the file. If the record
is lost then, the uploader and the tool hear different stories.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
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


async def test_a_store_that_fails_is_not_called_without_a_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.5)
    store = FailingStore(10**6)
    gateway, _ = build(store, Kept())
    await send(gateway, (await gateway.issue("sink")).upload_url)
    assert 2 <= store.finishes <= 4  # at once, then after 0.1 s and another 0.2 s


# ----- a request cancelled while the store issues or spends its ticket --------------------


class Late(MemoryStore):
    """A store whose ``call`` does its work and answers only when ``resume`` is set, or does
    neither until then with ``before``. Like Redis when slow, and like a locked SQLite file."""

    def __init__(self, call: str, *, before: bool = False, **options: Any) -> None:
        super().__init__(**options)
        self.reached, self.resume = asyncio.Event(), asyncio.Event()
        real: Callable[..., Awaitable[Any]] = getattr(self, call)

        async def late(*args: Any) -> Any:
            setattr(self, call, real)  # only the first call
            if before:
                self.reached.set()
                await self.resume.wait()
                return await real(*args)
            result = await real(*args)
            self.reached.set()
            await self.resume.wait()
            return result

        setattr(self, call, late)


async def cancel_and_close(call: asyncio.Task[Any], store: Late, gateway: UploadGateway) -> None:
    await store.reached.wait()
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    store.resume.set()
    await gateway.aclose()


@pytest.mark.parametrize("before", [False, True])
async def test_an_upload_cancelled_while_its_ticket_is_spent_is_recorded(before: bool) -> None:
    store, sink = Late("redeem", before=before), Kept()
    gateway, _ = build(store, sink)
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    upload = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await cancel_and_close(upload, store, gateway)
    status = await gateway.status(issued.record.id)
    assert (status["status"], status["error"]) == ("failed", "abandoned")
    assert sink.files == []


async def test_a_cancelled_request_does_not_close_the_upload_that_beat_it() -> None:
    reading, go_on = asyncio.Event(), asyncio.Event()

    async def slow(upload: IncomingFile) -> None:
        async for _ in upload:
            pass
        reading.set()
        await go_on.wait()

    store = Late("redeem", before=True)
    gateway, _ = build(store, slow)
    issued = await gateway.issue("sink")
    body, content_type = multipart([("file", "a.txt", b"hello", "text/plain")])
    loser = asyncio.create_task(gateway.handle(request_for(issued.upload_url, body, content_type)))
    await store.reached.wait()
    winner = asyncio.create_task(send(gateway, issued.upload_url))
    await reading.wait()

    loser.cancel()
    with pytest.raises(asyncio.CancelledError):
        await loser
    store.resume.set()
    await asyncio.wait(gateway._recording)
    assert (await gateway.status(issued.record.id))["status"] == "redeemed"
    go_on.set()
    assert (await winner).json()["status"] == "completed"
    assert (await gateway.status(issued.record.id))["status"] == "completed"


@pytest.mark.parametrize("before", [False, True])
async def test_a_ticket_whose_request_was_cancelled_is_not_left_open(before: bool) -> None:
    # Nobody was given its link, and open it counts against its owner until it expires.
    store = Late("put", before=before, max_open_per_owner=1)
    gateway, _ = build(store, Kept())
    asking = asyncio.create_task(gateway.issue("sink", owner="alice"))
    await cancel_and_close(asking, store, gateway)
    (left,) = store._by_id.values()
    assert (left.status, left.redeemed_at) == (Status.FAILED, None)
    await gateway.issue("sink", owner="alice")


@pytest.mark.parametrize("before", [False, True])
async def test_closing_waits_for_a_cancel_that_is_still_on_its_way(before: bool) -> None:
    # At shutdown a server cancels its requests and goes on without waiting for them.
    store = Late("put", before=before)
    gateway, _ = build(store, Kept())
    asking = asyncio.create_task(gateway.issue("sink"))
    await store.reached.wait()
    asyncio.get_running_loop().call_later(0.05, store.resume.set)
    asking.cancel()
    await gateway.aclose()
    (left,) = store._by_id.values()
    assert left.status is Status.FAILED
    assert asking.cancelled()


@pytest.mark.parametrize("before", [False, True])
async def test_a_store_that_answers_very_late_leaves_no_ticket_open(
    before: bool, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # A SQLite write waits for its lock in a thread, which no timeout here can stop.
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.05)
    store = Late("put", before=before)
    gateway, _ = build(store, Kept())
    asking = asyncio.create_task(gateway.issue("sink"))
    await store.reached.wait()
    asking.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asking
    await gateway.aclose()  # gives up on it
    assert [r.levelno for r in caplog.records] == [logging.ERROR]

    store.resume.set()
    await gateway.aclose()
    (left,) = store._by_id.values()
    assert left.status is Status.FAILED


# ----- how long an upload can take --------------------------------------------------------


async def test_a_server_never_calls_an_upload_it_is_running_abandoned() -> None:
    now = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
    reading, go_on = asyncio.Event(), asyncio.Event()

    async def slow(upload: IncomingFile) -> None:
        async for _ in upload:
            pass
        reading.set()
        await go_on.wait()

    gateway, _ = build(MemoryStore(), slow, clock=lambda: now)
    issued = await gateway.issue("sink")
    uploading = asyncio.create_task(send(gateway, issued.upload_url))
    await reading.wait()
    now += timedelta(hours=10)
    assert (await gateway.status(issued.record.id))["status"] == "redeemed"
    go_on.set()
    assert (await uploading).json()["status"] == "completed"


async def test_an_upload_whose_end_was_never_stored_is_called_abandoned_in_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gateway_module, "_RECORD_FOR", 0.05)
    now = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
    gateway, _ = build(FailingStore(10**6), Kept(), clock=lambda: now)
    issued = await gateway.issue("sink")
    assert (await send(gateway, issued.upload_url)).json()["error"] == "not_recorded"
    assert (await gateway.status(issued.record.id))["status"] == "redeemed"
    now += timedelta(hours=10)
    assert (await gateway.status(issued.record.id))["error"] == "abandoned"


async def test_a_record_outlives_an_upload_that_ends_after_its_retention() -> None:
    store = MemoryStore()

    async def slow(upload: IncomingFile) -> None:
        async for _ in upload:
            pass
        # Begun as its ticket was about to expire, this ends just before upload_timeout.
        await store.sweep(issued.record.expires_at + timedelta(minutes=59))

    quarter = timedelta(minutes=15)
    gateway, finals = build(store, slow, ttl=quarter, retention=quarter)
    issued = await gateway.issue("sink")
    response = await send(gateway, issued.upload_url)
    assert (response.status_code, response.json()["status"]) == (200, "completed")
    assert [record.status for record in finals] == [Status.COMPLETED]


@pytest.mark.parametrize(
    ("options", "kept"),
    [
        ({}, timedelta(hours=24)),
        # The link's 15 minutes, upload_timeout, the destination's 60 seconds, and 30 more.
        ({"retention": timedelta(minutes=20)}, timedelta(minutes=76, seconds=30)),
        ({"retention": timedelta(minutes=20), "upload_timeout": None}, timedelta(minutes=20)),
        ({"upload_timeout": timedelta.max}, timedelta(hours=24)),  # past any date there is
    ],
)
async def test_retention_is_stretched_only_to_cover_an_upload(
    options: dict[str, Any], kept: timedelta
) -> None:
    gateway, _ = build(MemoryStore(), Kept(), **options)
    record = (await gateway.issue("sink")).record
    assert record.retention_until - record.issued_at == kept


@pytest.mark.parametrize(
    ("timeout", "finishing"),
    [
        (60.0, 60),
        (httpx.Timeout(5, read=90), 90),
        # No limit to go by, so the grace is all there is.
        (None, 0),
        (float("inf"), 0),
        (httpx.USE_CLIENT_DEFAULT, 0),
    ],
)
async def test_an_upload_elsewhere_is_called_abandoned_once_its_backend_had_time_to_answer(
    timeout: Any, finishing: int
) -> None:
    now = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
    gateway = UploadGateway(
        base_url=BASE_URL,
        registry=Registry(Destination(name="b", url="http://backend.test/{id}", timeout=timeout)),
        store=MemoryStore(),
        upload_timeout=timedelta(seconds=2),
        clock=lambda: now,
    )
    record = (await gateway.issue("b")).record.redeemed(now)
    begun, last = now, timedelta(seconds=2 + finishing + 30)
    now = begun + last
    assert gateway.status_of(record)["status"] == "redeemed"
    now = begun + last + timedelta(seconds=1)
    assert gateway.status_of(record)["error"] == "abandoned"
    await gateway.aclose()
