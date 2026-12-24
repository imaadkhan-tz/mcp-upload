"""Limits per owner: tickets one owner can hold unused, and uploads they can have running.

Each limit exists so that one user can't use up what everybody shares, so every test
looks at two sides: the owner over the limit is refused, and nobody else is.
"""

from __future__ import annotations

import asyncio
import sqlite3
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import closing
from datetime import timedelta
from pathlib import Path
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
    OwnerFull,
    Record,
    Registry,
    SqliteStore,
    Status,
    Store,
    StoreFull,
    UploadGateway,
)
from mcp_upload.tickets import utcnow
from tests.conftest import BASE_URL, multipart
from tests.test_store import NOW, _redis_client, make_record

MakeStore = Callable[..., Any]


@pytest.fixture(params=["memory", "sqlite", "redis"])
def make_store(request: pytest.FixtureRequest, tmp_path: Path) -> MakeStore:
    """Builds stores that share their records, except in memory, where they can't."""
    if request.param == "memory":
        return MemoryStore
    if request.param == "sqlite":
        return lambda **options: SqliteStore(tmp_path / "tickets.db", **options)
    from mcp_upload.redis_store import RedisStore

    client: Any = _redis_client()
    prefix = f"t{uuid.uuid4().hex}"
    return lambda **options: RedisStore(client, prefix=prefix, **options)


async def refused(store: Store, record: Record) -> bool:
    try:
        await store.put(record)
    except OwnerFull:
        return True
    return False


# ----- tickets nobody used yet ------------------------------------------------------------


async def test_an_owner_at_the_limit_is_refused_and_nobody_else_is(make_store: MakeStore) -> None:
    store = make_store(max_open_per_owner=2)
    await store.put(make_record("a1", owner="alice"))
    await store.put(make_record("a2", owner="alice"))
    third = make_record("a3", owner="alice")
    with pytest.raises(OwnerFull, match="2 upload links"):
        await store.put(third)
    assert await store.get(third.id) is None
    assert await store.get_by_hash(third.ticket_hash) is None

    await store.put(make_record("b1", owner="bob"))
    for i in range(5):  # nobody to count these against
        await store.put(make_record(f"n{i}"))


async def test_code_that_handles_a_full_store_handles_a_full_owner() -> None:
    store = MemoryStore(max_open_per_owner=1)
    await store.put(make_record("a1", owner="alice"))
    with pytest.raises(StoreFull):
        await store.put(make_record("a2", owner="alice"))


async def _use(store: Store, record: Record) -> None:
    assert isinstance(await store.redeem(record.ticket_hash, NOW), Record)


async def _complete(store: Store, record: Record) -> None:
    await _use(store, record)
    await store.finish(record.id, Status.COMPLETED, Outcome(size=1), NOW)


async def _withdraw(store: Store, record: Record) -> None:
    await store.finish(record.id, Status.FAILED, Outcome(error="abandoned"), NOW)


async def _sweep(store: Store, record: Record) -> None:
    await store.sweep(record.retention_until)


@pytest.mark.parametrize("end", [_use, _complete, _withdraw, _sweep])
async def test_a_ticket_stops_counting_once_it_is_not_open(make_store: MakeStore, end: Any) -> None:
    store = make_store(max_open_per_owner=1)
    first = make_record("a1", owner="alice")
    await store.put(first)
    assert await refused(store, make_record("a2", owner="alice"))
    await end(store, first)
    assert not await refused(store, make_record("a3", owner="alice"))
    assert await refused(store, make_record("a4", owner="alice"))


async def test_an_expired_ticket_stops_counting(make_store: MakeStore) -> None:
    store = make_store(max_open_per_owner=1)
    await store.put(make_record("a1", owner="alice", ttl_minutes=15))

    def later(secret: str, minutes: int) -> Record:
        at = NOW + timedelta(minutes=minutes)
        return make_record(
            secret, owner="alice", issued_at=at, expires_at=at + timedelta(minutes=15)
        )

    assert await refused(store, later("a2", 14))
    assert not await refused(store, later("a3", 15))
    assert await refused(store, later("a4", 16))


async def test_fifty_tickets_at_once_stay_within_the_limit(make_store: MakeStore) -> None:
    # Two stores stand in for two processes, except in memory.
    one = make_store(max_open_per_owner=5)
    two = one if isinstance(one, MemoryStore) else make_store(max_open_per_owner=5)
    results = await asyncio.gather(
        *(refused((one, two)[i % 2], make_record(f"a{i}", owner="alice")) for i in range(50))
    )
    assert results.count(False) == 5


async def test_without_the_setting_there_is_no_limit(make_store: MakeStore) -> None:
    store = make_store()
    for i in range(30):
        await store.put(make_record(f"a{i}", owner="alice"))


async def test_a_limit_below_one_is_an_error(make_store: MakeStore) -> None:
    with pytest.raises(ValueError, match="max_open_per_owner"):
        make_store(max_open_per_owner=0)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
async def test_a_refused_owner_costs_the_others_nothing(kind: str, tmp_path: Path) -> None:
    # A full store drops expired tickets, and with them the answer "expired". Someone who
    # is over their own limit must not cause that.
    options = {"max_records": 2, "max_open_per_owner": 1}
    store: Any = (
        MemoryStore(**options) if kind == "memory" else SqliteStore(tmp_path / "t.db", **options)
    )
    expired = make_record("b1", owner="bob", expires_at=NOW)
    await store.put(expired)
    await store.put(make_record("a1", owner="alice"))
    assert await refused(store, make_record("a2", owner="alice"))
    assert await store.get(expired.id) is not None
    await store.put(make_record("c1", owner="carol"))


async def test_the_limit_holds_in_a_table_without_a_record_cap(tmp_path: Path) -> None:
    store = SqliteStore(tmp_path / "t.db", max_records=None, max_open_per_owner=1)
    await store.put(make_record("a1", owner="alice"))
    assert await refused(store, make_record("a2", owner="alice"))
    assert not await refused(store, make_record("b1", owner="bob"))
    await store.aclose()


async def test_the_limit_works_on_a_database_older_than_owners(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "CREATE TABLE tickets (id TEXT PRIMARY KEY, ticket_hash TEXT NOT NULL UNIQUE,"
            " destination TEXT NOT NULL, caller TEXT, issued_at REAL NOT NULL,"
            " expires_at REAL NOT NULL, retention_until REAL NOT NULL,"
            " constraints TEXT NOT NULL, status TEXT NOT NULL, redeemed_at REAL,"
            " finished_at REAL, outcome TEXT)"
        )
    store = SqliteStore(path, max_open_per_owner=1)
    await store.put(make_record("a1", owner="alice"))
    assert await refused(store, make_record("a2", owner="alice"))
    await store.aclose()


async def test_redis_keeps_nothing_of_a_refused_ticket_and_no_owner_in_a_key() -> None:
    from mcp_upload.redis_store import RedisStore

    client: Any = _redis_client()
    prefix = f"t{uuid.uuid4().hex}"
    store = RedisStore(client, prefix=prefix, max_open_per_owner=1)
    await store.put(make_record("a1", owner="alice@example.com"))
    before = {key async for key in client.scan_iter(match=f"{prefix}:*")}
    assert await refused(store, make_record("a2", owner="alice@example.com"))
    assert {key async for key in client.scan_iter(match=f"{prefix}:*")} == before
    assert not [key for key in before if b"alice" in key]
    # Every key goes away by itself.
    assert all([await client.ttl(key) > 0 for key in before])


async def test_memory_forgets_an_owner_whose_tickets_are_gone() -> None:
    # Owners come from users, so what is kept for each must not pile up.
    store = MemoryStore(max_open_per_owner=2)
    for i in range(50):
        await store.put(make_record(f"t{i}", owner=f"user-{i}"))
    await store.sweep(make_record("t0").retention_until)
    assert store._given == {}


async def test_redis_counts_a_repeated_put_once() -> None:
    # What a client does that lost the connection before the reply came.
    from mcp_upload.redis_store import RedisStore

    store = RedisStore(
        _redis_client(),  # type: ignore[arg-type]
        prefix=f"t{uuid.uuid4().hex}",
        max_open_per_owner=1,
    )
    record = make_record("a1", owner="alice")
    await store.put(record)
    await store.put(record)
    assert await store.get(record.id) == record


@pytest.mark.parametrize("options", [{"server_clock": True}, {"legacy_layout": True}])
async def test_redis_options_keep_the_limit(options: dict[str, bool]) -> None:
    from mcp_upload.redis_store import RedisStore

    store = RedisStore(
        _redis_client(),  # type: ignore[arg-type]
        prefix=f"t{uuid.uuid4().hex}",
        max_open_per_owner=1,
        **options,
    )
    now = utcnow()

    def current(secret: str) -> Record:
        return make_record(
            secret,
            owner="alice",
            issued_at=now,
            expires_at=now + timedelta(minutes=15),
            retention_until=now + timedelta(hours=24),
        )

    await store.put(current("a1"))
    assert await refused(store, current("a2"))
    assert isinstance(await store.redeem(current("a1").ticket_hash, now), Record)
    assert not await refused(store, current("a3"))


def _two_replicas(limit: int) -> tuple[Any, Any]:
    from mcp_upload.redis_store import RedisStore

    client: Any = _redis_client()
    prefix = f"t{uuid.uuid4().hex}"
    one, two = (RedisStore(client, prefix=prefix, max_open_per_owner=limit) for _ in range(2))
    return one, two


async def test_redis_does_not_refuse_an_owner_whose_used_tickets_another_replica_cleared() -> None:
    one, two = _two_replicas(limit=2)
    for secret in ("a1", "a2"):
        record = make_record(secret, owner="alice")
        await one.put(record)
        await _use(one, record)

    enter, answers = two._open, []

    async def overtaken(**call: Any) -> Any:
        answers.append(await enter(**call))
        if len(answers) == 1:  # "full", and before this replica looks at what is in the set
            await one.put(make_record("a3", owner="alice"))
        return answers[-1]

    two._open = overtaken
    assert not await refused(two, make_record("a4", owner="alice"))
    assert answers == [0, 1]
    assert await refused(two, make_record("a5", owner="alice"))


async def test_redis_keeps_looking_while_it_finds_used_tickets() -> None:
    # Under heavy use the places it frees are taken, and used, again before it gets one.
    one, two = _two_replicas(limit=1)
    enter, looks = two._open, 0

    async def overtaken(**call: Any) -> Any:
        nonlocal looks
        if looks < 8:
            record = make_record(f"a{looks}", owner="alice")
            await one.put(record)
            await _use(one, record)
        looks += 1
        return await enter(**call)

    two._open = overtaken
    assert not await refused(two, make_record("mine", owner="alice"))
    assert looks == 9


async def test_redis_looks_once_when_nothing_was_used() -> None:
    one, two = _two_replicas(limit=1)
    await one.put(make_record("a1", owner="alice"))
    enter, looks = two._open, []

    async def counted(**call: Any) -> Any:
        looks.append(await enter(**call))
        return looks[-1]

    two._open = counted
    assert await refused(two, make_record("a2", owner="alice"))
    assert looks == [0]


async def test_redis_counts_a_ticket_that_is_still_being_issued() -> None:
    # Another replica drops tickets it finds no record of. One that is only just being
    # issued must not look like that.
    one, two = _two_replicas(limit=1)
    enter, others = two._open, []

    async def overtaken(**call: Any) -> Any:
        answer = await enter(**call)
        others.append(await refused(one, make_record("a2", owner="alice")))
        return answer

    two._open = overtaken
    await two.put(make_record("a1", owner="alice"))
    assert others == [True]


@pytest.mark.parametrize("hours", [(1, 24), (24, 1)])
async def test_redis_counts_for_as_long_as_the_longest_ticket_lasts(hours: tuple[int, int]) -> None:
    store, _ = _two_replicas(limit=2)
    for i, kept in enumerate(hours):
        until = NOW + timedelta(hours=kept)
        await store.put(make_record(f"a{i}", owner="alice", retention_until=until))
    assert await store._redis.ttl(store._owner_key("alice")) > 23 * 3600


async def test_redis_server_clock_decides_which_tickets_expired() -> None:
    # By a caller whose clock is half an hour behind, the first ticket is still good.
    from mcp_upload.redis_store import RedisStore

    now = utcnow()

    def ticket(secret: str, issued: int, expires: int) -> Record:
        return make_record(
            secret,
            owner="alice",
            issued_at=now + timedelta(minutes=issued),
            expires_at=now + timedelta(minutes=expires),
            retention_until=now + timedelta(days=1),
        )

    for server_clock in (False, True):
        store = RedisStore(
            _redis_client(),  # type: ignore[arg-type]
            prefix=f"t{uuid.uuid4().hex}",
            max_open_per_owner=1,
            server_clock=server_clock,
        )
        await store.put(ticket("a1", -60, -1))
        assert await refused(store, ticket("a2", -30, 15)) is not server_clock


# ----- uploads running at once ------------------------------------------------------------


class Gate:
    """A sink that takes a file and then waits, so an upload runs until the test says."""

    def __init__(self) -> None:
        self.open = asyncio.Event()
        self.running = 0
        self.peak = 0
        self.arrived = asyncio.Condition()

    async def __call__(self, upload: IncomingFile) -> None:
        async with self.arrived:
            self.running += 1
            self.peak = max(self.peak, self.running)
            self.arrived.notify_all()
        try:
            async for _chunk in upload:
                pass
            await self.open.wait()
            if upload.filename == "bad.txt":
                raise RuntimeError("no")
        finally:
            self.running -= 1

    async def wait_for(self, count: int) -> None:
        async with asyncio.timeout(5), self.arrived:
            await self.arrived.wait_for(lambda: self.running >= count)


class Served:
    def __init__(self, gate: Gate, gateway: UploadGateway, http: httpx.AsyncClient) -> None:
        self.gate, self.gateway, self.http = gate, gateway, http

    async def ticket(self, owner: str | None) -> str:
        return (await self.gateway.issue("slow", owner=owner)).upload_url

    async def send(self, url: str, name: str = "a.txt", **headers: str) -> httpx.Response:
        body, content_type = multipart([("file", name, b"x", None)])
        return await self.http.post(
            url, content=body, headers={"Content-Type": content_type, **headers}
        )


@pytest.fixture
async def serve() -> AsyncIterator[Callable[..., Served]]:
    clients: list[httpx.AsyncClient] = []

    def build(**options: Any) -> Served:
        gate = Gate()
        gateway = UploadGateway(
            base_url=BASE_URL,
            registry=Registry(Destination(name="slow", sink=gate)),
            store=MemoryStore(),
            **options,
        )
        app = Starlette(routes=gateway.routes())
        clients.append(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL))
        return Served(gate, gateway, clients[-1])

    yield build
    for client in clients:
        await client.aclose()


async def test_an_owner_with_too_many_uploads_running_is_refused_and_keeps_the_ticket(
    serve: Callable[..., Served],
) -> None:
    served = serve(max_in_flight_per_owner=1)
    running = asyncio.create_task(served.send(await served.ticket("alice")))
    await served.gate.wait_for(1)

    url = await served.ticket("alice")
    refusal = await served.send(url)
    assert refusal.status_code == 429
    assert refusal.json()["error"] == "too_many_for_owner"
    assert refusal.headers["retry-after"] == "5"
    assert (await served.http.get(url, headers={"Accept": "application/json"})).json() == {
        "status": "issued"
    }

    others = [
        asyncio.create_task(served.send(await served.ticket(owner)))
        for owner in ("bob", None, None)  # and nobody to count the last two against
    ]
    await served.gate.wait_for(4)
    served.gate.open.set()
    assert [r.status_code for r in await asyncio.gather(running, *others)] == [200] * 4
    assert (await served.send(url)).status_code == 200


async def test_a_burst_never_runs_more_than_the_limit(serve: Callable[..., Served]) -> None:
    served = serve(max_in_flight_per_owner=3)
    urls = [await served.ticket("alice") for _ in range(20)]
    burst = [asyncio.create_task(served.send(url)) for url in urls]
    await served.gate.wait_for(3)
    refusals = [await next(ended) for ended in [asyncio.as_completed(burst)] for _ in range(17)]
    assert {r.json()["error"] for r in refusals} == {"too_many_for_owner"}
    served.gate.open.set()
    replies = await asyncio.gather(*burst)
    assert sorted(r.status_code for r in replies) == [200] * 3 + [429] * 17
    assert served.gate.peak == 3


@pytest.mark.parametrize("how", ["fails", "is cancelled"])
async def test_an_upload_that_ends_badly_gives_its_place_back(
    serve: Callable[..., Served], how: str
) -> None:
    served = serve(max_in_flight_per_owner=1)
    bad = asyncio.create_task(served.send(await served.ticket("alice"), "bad.txt"))
    await served.gate.wait_for(1)
    if how == "fails":
        served.gate.open.set()
        assert (await bad).status_code == 502
    else:
        bad.cancel()
        await asyncio.wait([bad])
        served.gate.open.set()
    assert (await served.send(await served.ticket("alice"))).status_code == 200


async def test_a_ticket_without_an_owner_counts_for_whoever_the_token_names(
    serve: Callable[..., Served],
) -> None:
    async def name(request: Request) -> str | None:
        return request.headers.get("x-user")

    served = serve(max_in_flight_per_owner=1, authenticate=name)
    running = asyncio.create_task(served.send(await served.ticket(None), **{"X-User": "alice"}))
    await served.gate.wait_for(1)
    refusal = await served.send(await served.ticket(None), **{"X-User": "alice"})
    assert refusal.json()["error"] == "too_many_for_owner"
    other = asyncio.create_task(served.send(await served.ticket(None), **{"X-User": "bob"}))
    await served.gate.wait_for(2)
    served.gate.open.set()
    assert (await running).status_code == (await other).status_code == 200


async def test_the_page_explains_the_refusal(serve: Callable[..., Served]) -> None:
    served = serve(max_in_flight_per_owner=1)
    running = asyncio.create_task(served.send(await served.ticket("alice")))
    await served.gate.wait_for(1)
    refusal = await served.send(await served.ticket("alice"), Accept="text/html")
    assert "Too many of your uploads are running. Wait for one to finish." in refusal.text
    served.gate.open.set()
    await running


@pytest.mark.parametrize(
    ("limit", "status"), [("max_in_flight", 503), ("max_in_flight_per_owner", 429)]
)
async def test_the_page_says_when_to_try_again(
    serve: Callable[..., Served], limit: str, status: int
) -> None:
    served = serve(**{limit: 1})
    running = asyncio.create_task(served.send(await served.ticket("alice")))
    await served.gate.wait_for(1)
    refusal = await served.send(await served.ticket("alice"), Accept="text/html")
    assert (refusal.status_code, refusal.headers.get("retry-after")) == (status, "5")
    assert refusal.headers["content-type"].startswith("text/html")
    served.gate.open.set()
    await running


async def test_a_running_limit_below_one_is_an_error(serve: Callable[..., Served]) -> None:
    with pytest.raises(ValueError, match="max_in_flight_per_owner"):
        serve(max_in_flight_per_owner=0)
