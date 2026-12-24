"""End-to-end stress harness for mcp-upload.

Every scenario starts a fresh backend process and a fresh gateway process, drives them
over real loopback sockets with a hand-written HTTP/1.1 client (so the harness, not a
library, decides exactly what goes on the wire and when), and samples the gateway's
resident memory from outside with ``ps``. Results are written as JSON so two runs can
be compared.

    python stress/run.py --src path/to/src --out results.json [--only name,...]

``--src`` picks which copy of the library the gateway imports, so the same harness
runs against a released tree and a working tree.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import os
import random
import re
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
MB = 1 << 20
RSS_KILL_MB = 6000  # protect the machine: the gateway is killed past this


# ----- processes ------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(port: int, timeout: float = 15.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise RuntimeError(f"port {port} never opened")


class RssWatch(threading.Thread):
    """Samples a process's RSS every 50 ms and kills it past RSS_KILL_MB."""

    def __init__(self, proc: subprocess.Popen[bytes]) -> None:
        super().__init__(daemon=True)
        self.proc = proc
        self.peak_mb = 0.0
        self.base_mb = 0.0
        self.killed = False
        self._stop = threading.Event()

    def sample(self) -> float:
        out = subprocess.run(
            ["ps", "-o", "rss=", "-p", str(self.proc.pid)], capture_output=True, text=True
        ).stdout.strip()
        return int(out) / 1024 if out else 0.0

    def run(self) -> None:
        while not self._stop.is_set() and self.proc.poll() is None:
            mb = self.sample()
            self.peak_mb = max(self.peak_mb, mb)
            if mb > RSS_KILL_MB:
                self.killed = True
                self.proc.kill()
                return
            time.sleep(0.05)

    def stop(self) -> None:
        self._stop.set()


@dataclass
class Stack:
    gateway_port: int
    backend_port: int
    gateway: subprocess.Popen[bytes]
    backend: subprocess.Popen[bytes]
    watch: RssWatch

    @property
    def backend_url(self) -> str:
        return f"http://127.0.0.1:{self.backend_port}"


def start_gateway(
    src: str, bport: int, **gateway_args: Any
) -> tuple[int, subprocess.Popen[bytes], RssWatch]:
    env = {**os.environ, "PYTHONPATH": src}
    gport = free_port()
    cmd = [
        sys.executable,
        str(HERE / "gateway.py"),
        "--port",
        str(gport),
        "--backend",
        f"http://127.0.0.1:{bport}",
    ]
    for key, value in gateway_args.items():
        flag = f"--{key.replace('_', '-')}"
        if value is True:
            cmd.append(flag)
        elif value is not None and value is not False:
            cmd += [flag, str(value)]
    gateway = subprocess.Popen(cmd, env=env)
    wait_port(gport)
    watch = RssWatch(gateway)
    watch.base_mb = watch.sample()
    watch.start()
    return gport, gateway, watch


def start(src: str, **gateway_args: Any) -> Stack:
    env = {**os.environ, "PYTHONPATH": src}
    bport = free_port()
    backend = subprocess.Popen([sys.executable, str(HERE / "backend.py"), str(bport)], env=env)
    wait_port(bport)
    gport, gateway, watch = start_gateway(src, bport, **gateway_args)
    return Stack(gport, bport, gateway, backend, watch)


def replica(src: str, of: Stack, **gateway_args: Any) -> Stack:
    """A second gateway process in front of the same backend as ``of``."""
    gport, gateway, watch = start_gateway(src, of.backend_port, **gateway_args)
    return Stack(gport, of.backend_port, gateway, of.backend, watch)


def cpu_seconds(proc: subprocess.Popen[bytes]) -> float:
    """User plus system CPU time of a process so far, from ``ps -o time``."""
    out = subprocess.run(
        ["ps", "-o", "time=", "-p", str(proc.pid)], capture_output=True, text=True
    ).stdout.strip()
    if not out:
        return 0.0
    days = 0
    if "-" in out:
        d, out = out.split("-", 1)
        days = int(d)
    total = 0.0
    for part in out.split(":"):
        total = total * 60 + float(part)
    return days * 86400 + total


def stop(stack: Stack) -> None:
    stack.watch.stop()
    for proc in (stack.gateway, stack.backend):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()


# ----- a minimal HTTP/1.1 client --------------------------------------------------------


@dataclass
class Reply:
    status: int
    body: dict[str, Any]
    elapsed: float
    sent: int
    error: str | None = None


Body = Callable[[], AsyncIterator[bytes]]

# macOS caps a listen backlog at 128. Opening hundreds of connections in the same instant
# measures the kernel, not the gateway, so connection attempts are paced.
_CONNECTS: asyncio.Semaphore | None = None


def connect_gate() -> asyncio.Semaphore:
    global _CONNECTS
    if _CONNECTS is None:
        _CONNECTS = asyncio.Semaphore(32)
    return _CONNECTS


async def http(
    port: int,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: Body | bytes | None = None,
    timeout: float = 300.0,
    abort_after: int | None = None,
) -> Reply:
    """Send one request. A streamed body goes out chunked. The response is read
    concurrently, so a server that answers early stops the upload, like a real
    client would. ``abort_after`` closes the socket mid-body to simulate a client
    that vanishes."""
    start_t = time.perf_counter()
    sent = 0
    try:
        async with connect_gate():
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", port), timeout=30
            )
    except Exception as exc:
        return Reply(0, {}, time.perf_counter() - start_t, 0, f"connect: {exc!r}")
    head = {"Host": f"127.0.0.1:{port}", "Connection": "close", **(headers or {})}
    if isinstance(body, bytes):
        head["Content-Length"] = str(len(body))
    elif body is not None:
        head["Transfer-Encoding"] = "chunked"
    lines = [f"{method} {path} HTTP/1.1"] + [f"{k}: {v}" for k, v in head.items()]
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode())

    async def read_reply() -> tuple[int, dict[str, Any]]:
        status_line = await reader.readline()
        status = int(status_line.split()[1]) if status_line else 0
        length = None
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b""):
                break
            name, _, value = line.decode().partition(":")
            if name.lower() == "content-length":
                length = int(value.strip())
        raw = await (reader.readexactly(length) if length is not None else reader.read())
        try:
            return status, json.loads(raw) if raw else {}
        except ValueError:
            return status, {"raw": raw[:200].decode(errors="replace")}

    reply_task = asyncio.create_task(read_reply())
    error = None
    try:
        if isinstance(body, bytes):
            writer.write(body)
            sent = len(body)
            await writer.drain()
        elif body is not None:
            async for chunk in body():
                if reply_task.done() or writer.transport.is_closing():
                    break
                if abort_after is not None and sent >= abort_after:
                    writer.transport.abort()
                    return Reply(0, {}, time.perf_counter() - start_t, sent, "aborted")
                writer.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
                sent += len(chunk)
                await writer.drain()
            if not reply_task.done():
                writer.write(b"0\r\n\r\n")
                await writer.drain()
        status, data = await asyncio.wait_for(reply_task, timeout)
        return Reply(status, data, time.perf_counter() - start_t, sent)
    except Exception as exc:
        error = repr(exc)
        # A server that refuses early answers and closes while the body is still going
        # out, so the write fails. The answer is usually already readable.
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.shield(reply_task), 5)
        if reply_task.done() and not reply_task.cancelled() and reply_task.exception() is None:
            status, data = reply_task.result()
            return Reply(status, data, time.perf_counter() - start_t, sent, error)
        reply_task.cancel()
        return Reply(0, {}, time.perf_counter() - start_t, sent, error)
    finally:
        writer.transport.abort()


async def get_json(port: int, path: str) -> dict[str, Any]:
    return (await http(port, "GET", path)).body


async def post_json(port: int, path: str, data: dict[str, Any]) -> Reply:
    return await http(
        port,
        "POST",
        path,
        headers={"Content-Type": "application/json"},
        body=json.dumps(data).encode(),
    )


async def issue(stack: Stack, **kw: Any) -> dict[str, Any]:
    return (await post_json(stack.gateway_port, "/_issue", kw)).body


async def backend(stack: Stack) -> dict[str, Any]:
    return await get_json(stack.backend_port, "/_stats")


async def configure_backend(stack: Stack, **kw: Any) -> None:
    await post_json(stack.backend_port, "/_config", kw)


# ----- multipart bodies -----------------------------------------------------------------

BOUNDARY = "stressboundary7f3a"
CT = {"Content-Type": f"multipart/form-data; boundary={BOUNDARY}"}


def part_head(filename: str = "f.bin", media_type: str = "application/octet-stream") -> bytes:
    return (
        f"--{BOUNDARY}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: {media_type}\r\n\r\n"
    ).encode()


TAIL = f"\r\n--{BOUNDARY}--\r\n".encode()


def file_body(
    size: int,
    *,
    chunk: int = 256 * 1024,
    seed: int = 0,
    media_type: str = "application/octet-stream",
    epilogue: bytes = b"",
    delay: float = 0.0,
) -> tuple[Body, str]:
    """A streamed file of ``size`` pseudo-random bytes and its SHA-256."""
    rng = random.Random(seed)
    block = rng.randbytes(min(chunk, max(size, 1)))
    digest = hashlib.sha256()
    left = size
    while left:
        n = min(len(block), left)
        digest.update(block[:n])
        left -= n

    async def gen() -> AsyncIterator[bytes]:
        yield part_head(media_type=media_type)
        left = size
        while left:
            n = min(len(block), left)
            yield block[:n]
            left -= n
            if delay:
                await asyncio.sleep(delay)
        yield TAIL + epilogue

    return gen, digest.hexdigest()


async def upload(stack: Stack, body: Body, *, retries: int = 0, **kw: Any) -> Reply:
    """Mint a ticket and upload. A 503 leaves the ticket untouched, so an honest client
    retries the same ticket after a pause, which ``retries`` allows."""
    ticket = await issue(stack)
    for attempt in range(retries + 1):
        reply = await http(stack.gateway_port, "POST", ticket["path"], headers=CT, body=body, **kw)
        if reply.status != 503 or attempt == retries:
            break
        await asyncio.sleep(0.25 + random.random() * 0.5)
    reply.body.setdefault("id", ticket.get("id"))
    return reply


def outcomes(replies: list[Reply]) -> dict[str, int]:
    return dict(
        Counter(
            r.body.get("error") or r.body.get("status") or r.error or str(r.status) for r in replies
        )
    )


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    return values[min(len(values) - 1, int(p / 100 * len(values)))]


# ----- scenarios ------------------------------------------------------------------------

Scenario = Callable[[str], Awaitable[dict[str, Any]]]
SCENARIOS: dict[str, Scenario] = {}


def scenario(fn: Scenario) -> Scenario:
    SCENARIOS[fn.__name__] = fn
    return fn


def finish(stack: Stack, result: dict[str, Any]) -> dict[str, Any]:
    stop(stack)
    result["gateway_peak_rss_mb"] = round(stack.watch.peak_mb)
    result["gateway_rss_growth_mb"] = round(stack.watch.peak_mb - stack.watch.base_mb)
    result["gateway_killed_for_memory"] = stack.watch.killed
    return result


@scenario
async def throughput_single(src: str) -> dict[str, Any]:
    """One 1 GiB upload. Regression guard for the happy path."""
    stack = start(src)
    body, digest = file_body(1024 * MB, chunk=256 * 1024)
    reply = await upload(stack, body)
    stats = await backend(stack)
    commit = stats["commits"].get(reply.body.get("id"), {})
    return finish(
        stack,
        {
            "outcome": reply.body.get("status") or reply.body.get("error"),
            "mib_per_s": round(1024 / reply.elapsed),
            "integrity_ok": commit.get("sha256") == digest,
        },
    )


@scenario
async def throughput_concurrent(src: str) -> dict[str, Any]:
    """200 uploads of 8 MiB at once, cap set to 256. Aggregate throughput and memory."""
    stack = start(src, max_in_flight=256)
    bodies = [file_body(8 * MB, seed=i) for i in range(200)]
    t = time.perf_counter()
    replies = await asyncio.gather(*(upload(stack, b, retries=20) for b, _ in bodies))
    wall = time.perf_counter() - t
    stats = await backend(stack)
    bad = sum(
        1
        for r, (_, d) in zip(replies, bodies, strict=True)
        if r.body.get("status") == "completed"
        and stats["commits"].get(r.body["id"], {}).get("sha256") != d
    )
    return finish(
        stack,
        {
            "outcomes": outcomes(replies),
            "aggregate_mib_per_s": round(200 * 8 / wall),
            "p99_latency_s": round(pct([r.elapsed for r in replies], 99), 2),
            "integrity_violations": bad,
        },
    )


@scenario
async def pool_ceiling(src: str) -> dict[str, Any]:
    """250 uploads, cap set to 250, backend holds every request 3 s. Does the gateway
    really run 250 at once, or does a hidden limit queue them after the ticket is spent?"""
    stack = start(src, max_in_flight=250)
    await configure_backend(stack, delay=3.0)
    t = time.perf_counter()
    replies = await asyncio.gather(
        *(upload(stack, file_body(4096, seed=i)[0], retries=20) for i in range(250))
    )
    wall = time.perf_counter() - t
    stats = await backend(stack)
    return finish(
        stack,
        {
            "outcomes": outcomes(replies),
            "backend_peak_concurrency": stats["peak"],
            "wall_s": round(wall, 1),
        },
    )


@scenario
async def burst_over_cap(src: str) -> dict[str, Any]:
    """SQLite store, cap 8, backend holds each request 1 s, 200 uploads at once. The cap
    must hold: never more than 8 upstream, the rest refused with a retryable 503."""
    stack = start(src, store="sqlite", max_in_flight=8)
    await configure_backend(stack, delay=1.0)
    tickets = [await issue(stack) for _ in range(200)]
    replies = await asyncio.gather(
        *(
            http(stack.gateway_port, "POST", t["path"], headers=CT, body=file_body(1024, seed=i)[0])
            for i, t in enumerate(tickets)
        )
    )
    stats = await backend(stack)
    return finish(
        stack,
        {"outcomes": outcomes(replies), "backend_peak_concurrency": stats["peak"], "cap": 8},
    )


@scenario
async def header_bomb(src: str) -> dict[str, Any]:
    """A valid ticket, max_size 1 MiB, and a 64 MiB part header sent chunked so there is
    no Content-Length to reject up front."""
    stack = start(src, max_size=MB)

    async def bomb() -> AsyncIterator[bytes]:
        yield (
            f"--{BOUNDARY}\r\n"
            'Content-Disposition: form-data; name="file"; filename="a.bin"\r\nX-Pad: '
        ).encode()
        pad = b"A" * MB
        for _ in range(64):
            yield pad
        yield b"\r\nContent-Type: text/plain\r\n\r\nhi" + TAIL

    reply = await upload(stack, bomb, timeout=120)
    return finish(
        stack,
        {
            "outcome": reply.body.get("error") or reply.body.get("status") or reply.error,
            "bytes_sent_mib": round(reply.sent / MB, 1),
            "elapsed_s": round(reply.elapsed, 1),
        },
    )


@scenario
async def header_bomb_under_load(src: str) -> dict[str, Any]:
    """Four 32 MiB header bombs while 50 honest 2 MiB uploads run. Honest uploads should
    not notice."""
    stack = start(src, max_size=8 * MB, max_in_flight=64)

    async def bomb() -> AsyncIterator[bytes]:
        yield (
            f"--{BOUNDARY}\r\n"
            'Content-Disposition: form-data; name="file"; filename="a.bin"\r\nX-Pad: '
        ).encode()
        pad = b"A" * MB
        for _ in range(32):
            yield pad
        yield b"\r\nContent-Type: text/plain\r\n\r\nhi" + TAIL

    honest = [file_body(2 * MB, seed=i) for i in range(50)]
    results = await asyncio.gather(
        *(upload(stack, bomb, timeout=120) for _ in range(4)),
        *(upload(stack, b, timeout=120) for b, _ in honest),
    )
    bombs, good = results[:4], results[4:]
    return finish(
        stack,
        {
            "bomb_outcomes": outcomes(list(bombs)),
            "honest_outcomes": outcomes(list(good)),
            "honest_p99_latency_s": round(pct([r.elapsed for r in good], 99), 2),
        },
    )


@scenario
async def epilogue_valid(src: str) -> dict[str, Any]:
    """RFC 2046 allows text after the closing boundary. 50 uploads with a trailing CRLF,
    50 with a short epilogue line: all should complete."""
    stack = start(src)
    bodies = [file_body(64 * 1024, seed=i, epilogue=b"\r\n") for i in range(50)]
    bodies += [file_body(64 * 1024, seed=i, epilogue=b"end of message\r\n") for i in range(50)]
    replies = await asyncio.gather(*(upload(stack, b) for b, _ in bodies))
    stats = await backend(stack)
    bad = sum(
        1
        for r, (_, d) in zip(replies, bodies, strict=True)
        if r.body.get("status") == "completed"
        and stats["commits"].get(r.body["id"], {}).get("sha256") != d
    )
    return finish(stack, {"outcomes": outcomes(replies), "integrity_violations": bad})


@scenario
async def epilogue_flood(src: str) -> dict[str, Any]:
    """A small file, then 512 MiB after the closing boundary, no size limit set. How
    much does the gateway read before it stops?"""
    stack = start(src)

    async def flood() -> AsyncIterator[bytes]:
        yield part_head() + b"hello" + TAIL
        junk = b"J" * MB
        for _ in range(512):
            yield junk

    reply = await upload(stack, flood, timeout=180)
    return finish(
        stack,
        {
            "outcome": reply.body.get("error") or reply.body.get("status") or reply.error,
            "bytes_read_before_stop_mib": round(reply.sent / MB, 1),
            "elapsed_s": round(reply.elapsed, 1),
        },
    )


@scenario
async def slowloris(src: str) -> dict[str, Any]:
    """32 holders of valid tickets each send one byte every 5 s, filling the cap of 32.
    Then 40 honest 1 MiB uploads arrive over 90 s. How many honest uploads get through,
    and how long do the slow ones hold their slots?"""
    stack = start(src, max_in_flight=32, dest_timeout=10)

    async def drip() -> AsyncIterator[bytes]:
        yield part_head()
        for _ in range(60):
            await asyncio.sleep(5)
            yield b"x"
        yield TAIL

    attackers = [asyncio.create_task(upload(stack, drip, timeout=400)) for _ in range(32)]
    await asyncio.sleep(2)

    async def honest(i: int) -> Reply:
        await asyncio.sleep(i * 90 / 40)
        for _attempt in range(3):
            r = await upload(stack, file_body(MB, seed=i)[0], timeout=60)
            if r.status != 503:
                return r
            await asyncio.sleep(2)
        return r

    good = await asyncio.gather(*(honest(i) for i in range(40)))
    done, pending = await asyncio.wait(attackers, timeout=5)
    for task in pending:
        task.cancel()
    held = [t.result().elapsed for t in done]
    return finish(
        stack,
        {
            "honest_outcomes": outcomes(list(good)),
            "honest_completed": sum(r.body.get("status") == "completed" for r in good),
            "attackers_still_holding_after_95s": len(pending),
            "attacker_outcomes": outcomes([t.result() for t in done]),
            "attacker_median_hold_s": round(statistics.median(held), 1) if held else None,
        },
    )


@scenario
async def policy_edges(src: str) -> dict[str, Any]:
    """Live checks of two issuing rules: a per-ticket accept list must not widen the
    destination's, and a ttl of zero must not turn into fifteen minutes."""
    stack = start(src)
    widened = await issue(stack, destination="images", accept=["application/x-msdownload"])
    exe = None
    if "path" in widened:

        async def exe_body() -> AsyncIterator[bytes]:
            yield part_head("evil.exe", "application/x-msdownload") + b"MZ" + b"\0" * 64 + TAIL

        exe = await http(stack.gateway_port, "POST", widened["path"], headers=CT, body=exe_body)
    zero = await issue(stack, ttl=0)
    return finish(
        stack,
        {
            "widen_accept_issue": widened.get("refused") or "issued",
            "exe_into_image_destination": (exe.body.get("status") or exe.body.get("error"))
            if exe
            else "not attempted",
            "ttl_zero": zero.get("refused") or f"issued with ttl {zero.get('ttl')} s",
        },
    )


@scenario
async def chaos(src: str) -> dict[str, Any]:
    """400 requests at once, mixed: honest uploads of random size, clients that vanish
    mid-body, oversize bodies, garbage bodies, two requests racing on one ticket, large
    junk headers, and a backend that fails 5% of requests at random. Then the invariants:
    every completed upload committed with the exact bytes, nothing failed was committed,
    one winner per raced ticket, memory bounded, and the gateway still serves."""
    stack = start(src, max_size=16 * MB, max_in_flight=128)
    await configure_backend(stack, fail_rate=0.05)
    rng = random.Random(42)
    jobs: list[Awaitable[tuple[str, Reply, str | None]]] = []

    async def honest(i: int) -> tuple[str, Reply, str | None]:
        body, digest = file_body(rng.randint(1, 12 * MB), seed=i)
        return "honest", await upload(stack, body, retries=40, timeout=120), digest

    async def vanish(i: int) -> tuple[str, Reply, str | None]:
        body, _ = file_body(8 * MB, seed=i)
        return (
            "vanish",
            await upload(stack, body, retries=40, abort_after=rng.randint(1, 6) * MB),
            None,
        )

    async def oversize(i: int) -> tuple[str, Reply, str | None]:
        body, _ = file_body(20 * MB, seed=i)
        return "oversize", await upload(stack, body, retries=40, timeout=120), None

    async def garbage(i: int) -> tuple[str, Reply, str | None]:
        blob = random.Random(i).randbytes(rng.randint(10, 200_000))

        async def gen() -> AsyncIterator[bytes]:
            yield blob

        return "garbage", await upload(stack, gen, retries=40, timeout=60), None

    async def race(i: int) -> tuple[str, Reply, str | None]:
        ticket = await issue(stack)
        body, digest = file_body(2 * MB, seed=i)

        async def attempt() -> Reply:
            for _ in range(40):
                r = await http(stack.gateway_port, "POST", ticket["path"], headers=CT, body=body)
                if r.status != 503:
                    return r
                await asyncio.sleep(0.25 + random.random() * 0.5)
            return r

        a, b = await asyncio.gather(attempt(), attempt())
        wins = sum(r.body.get("status") == "completed" for r in (a, b))
        a.body["race_wins"] = wins
        a.body.setdefault("id", ticket["id"])
        return "race", a, digest

    async def junk_header(i: int) -> tuple[str, Reply, str | None]:
        async def gen() -> AsyncIterator[bytes]:
            yield (
                f"--{BOUNDARY}\r\n"
                'Content-Disposition: form-data; name="file"; filename="j.bin"\r\nX-Pad: '
            ).encode()
            for _ in range(rng.randint(1, 4)):
                yield b"P" * MB
            yield b"\r\nContent-Type: text/plain\r\n\r\nhi" + TAIL

        digest = hashlib.sha256(b"hi").hexdigest()
        return "junk_header", await upload(stack, gen, retries=40, timeout=120), digest

    kinds = [honest] * 240 + [vanish] * 40 + [oversize] * 40 + [garbage] * 40
    kinds += [race] * 20 + [junk_header] * 20
    rng.shuffle(kinds)
    jobs = [k(i) for i, k in enumerate(kinds)]
    t = time.perf_counter()
    results = await asyncio.gather(*jobs)
    wall = time.perf_counter() - t
    await asyncio.sleep(1)
    stats = await backend(stack)
    commits = stats["commits"]
    violations: Counter[str] = Counter()
    by_kind: dict[str, Counter[str]] = {}
    for kind, reply, digest in results:
        by_kind.setdefault(kind, Counter())[
            reply.body.get("error") or reply.body.get("status") or reply.error or "?"
        ] += 1
        rid = reply.body.get("id")
        status = reply.body.get("status")
        if status == "completed":
            if commits.get(rid, {}).get("sha256") != digest:
                violations["completed_but_wrong_or_missing_bytes"] += 1
            if reply.body.get("file", {}).get("size") != commits.get(rid, {}).get("size"):
                violations["reported_size_mismatch"] += 1
        elif kind != "race" and rid in commits:
            violations["failed_but_committed"] += 1
        if kind == "race" and reply.body.get("race_wins", 0) > 1:
            violations["two_winners_on_one_ticket"] += 1
    alive = await get_json(stack.gateway_port, "/_version")
    return finish(
        stack,
        {
            "wall_s": round(wall, 1),
            "outcomes_by_kind": {k: dict(v) for k, v in by_kind.items()},
            "invariant_violations": dict(violations),
            "gateway_alive_after": bool(alive.get("version")),
        },
    )


# ----- 0.4.0 features: declared digests, owners, claims, abandoned records ----------------
#
# Each of these asks the gateway for its capabilities first and reports
# ``{"supported": false}`` on a version that lacks the feature.

OLD_SRC: str | None = None  # set by --old-src, for sqlite_migration


def b64url_of(hex_digest: str) -> str:
    return base64.urlsafe_b64encode(bytes.fromhex(hex_digest)).rstrip(b"=").decode()


def digest_matches(value: str, hex_digest: str) -> bool:
    """A reported digest value, hex or base64url, against a hex SHA-256."""
    if re.fullmatch(r"[0-9a-f]{64}", value):
        return value == hex_digest
    if re.fullmatch(r"[A-Za-z0-9_-]{43}", value):
        return base64.urlsafe_b64decode(value + "=").hex() == hex_digest
    return False


async def capabilities(stack: Stack) -> dict[str, Any]:
    return await get_json(stack.gateway_port, "/_caps")


ANONYMOUS = "anonymous=1"  # in place of owner=..., a caller the server could not identify


async def status_of(stack: Stack, record_id: str, owner: str | None = None) -> dict[str, Any]:
    query = f"?owner={owner}" if owner is not None else ""
    return await get_json(stack.gateway_port, f"/_status/{record_id}{query}")


async def claim(stack: Stack, record_id: str, owner: str | None = None) -> dict[str, Any]:
    query = f"?owner={owner}" if owner is not None else ""
    return (await http(stack.gateway_port, "POST", f"/_claim/{record_id}{query}")).body


def unsupported(stack: Stack, missing: list[str]) -> dict[str, Any]:
    return finish(stack, {"supported": False, "missing": missing})


def lacking(caps: dict[str, Any], *names: str) -> list[str]:
    return [n for n in names if not caps.get(n)]


async def send(stack: Stack, ticket: dict[str, Any], body: Body, **kw: Any) -> Reply:
    reply = await http(stack.gateway_port, "POST", ticket["path"], headers=CT, body=body, **kw)
    reply.body.setdefault("id", ticket.get("id"))
    return reply


def named_body(data: bytes, filename: str, media_type: str = "application/octet-stream") -> Body:
    async def gen() -> AsyncIterator[bytes]:
        yield part_head(filename, media_type) + data + TAIL

    return gen


@scenario
async def digest_integrity(src: str) -> dict[str, Any]:
    """250 concurrent uploads with a declared digest or size. 100 match, 100 declare the
    wrong digest, 50 the wrong size (25 one byte over, 25 one byte under). A mismatch
    must be refused and must never reach a backend commit."""
    stack = start(src, max_in_flight=300)
    caps = await capabilities(stack)
    if missing := lacking(caps, "expected_size", "expected_digest"):
        return unsupported(stack, missing)
    size = 256 * 1024
    jobs: list[tuple[str, dict[str, Any], Body, str]] = []
    for i in range(250):
        body, digest = file_body(size, seed=1000 + i)
        if i < 100:
            kind, declared = (
                "match",
                {
                    "expected_digest": {"algorithm": "sha-256", "value": b64url_of(digest)},
                    "expected_size": size,
                },
            )
        elif i < 200:
            wrong = hashlib.sha256(f"other {i}".encode()).hexdigest()
            kind, declared = (
                "wrong_digest",
                {"expected_digest": b64url_of(wrong), "expected_size": size},
            )
        elif i < 225:
            kind, declared = "size_over", {"expected_size": size + 1}
        else:
            kind, declared = "size_under", {"expected_size": size - 1}
        ticket = await issue(stack, **declared)
        jobs.append((kind, ticket, body, digest))
    replies = await asyncio.gather(*(send(stack, t, b) for _, t, b, _ in jobs))
    await asyncio.sleep(1)
    commits = (await backend(stack))["commits"]
    by_kind: dict[str, Counter[str]] = {}
    committed_despite_mismatch = 0
    match_integrity_bad = 0
    http_codes: dict[str, Counter[int]] = {}
    for (kind, ticket, _, digest), reply in zip(jobs, replies, strict=True):
        by_kind.setdefault(kind, Counter())[
            reply.body.get("error") or reply.body.get("status") or reply.error or "?"
        ] += 1
        http_codes.setdefault(kind, Counter())[reply.status] += 1
        if kind == "match":
            if commits.get(ticket["id"], {}).get("sha256") != digest:
                match_integrity_bad += 1
        elif ticket["id"] in commits:
            committed_despite_mismatch += 1
    return finish(
        stack,
        {
            "supported": True,
            "outcomes_by_kind": {k: dict(v) for k, v in by_kind.items()},
            "http_status_by_kind": {k: dict(v) for k, v in http_codes.items()},
            "match_completed_but_bytes_wrong": match_integrity_bad,
            "committed_despite_mismatch": committed_despite_mismatch,
            "backend_commits": len(commits),
        },
    )


@scenario
async def owner_isolation(src: str) -> dict[str, Any]:
    """50 records owned by alice, uploaded. Bob, and a caller the server could not identify
    (owner None), must see each as unknown and must not claim it. Alice and a query that
    names no owner at all see it completed."""
    stack = start(src)
    caps = await capabilities(stack)
    if missing := lacking(caps, "owner", "status_owner", "claim"):
        return unsupported(stack, missing)
    tickets = [await issue(stack, owner="alice") for _ in range(50)]
    replies = await asyncio.gather(
        *(send(stack, t, file_body(4096, seed=i)[0]) for i, t in enumerate(tickets))
    )
    ids = [t["id"] for t in tickets]
    bob = [await status_of(stack, i, "bob") for i in ids]
    alice = [await status_of(stack, i, "alice") for i in ids]
    anyone = [await status_of(stack, i) for i in ids]
    port = stack.gateway_port
    nobody = [await get_json(port, f"/_status/{i}?{ANONYMOUS}") for i in ids]
    bob_claims = [await claim(stack, i, "bob") for i in ids]
    nobody_claims = [(await http(port, "POST", f"/_claim/{i}?{ANONYMOUS}")).body for i in ids]
    after = [await status_of(stack, i, "alice") for i in ids]
    alice_claims = [await claim(stack, i, "alice") for i in ids]
    return finish(
        stack,
        {
            "supported": True,
            "upload_outcomes": outcomes(list(replies)),
            "bob_status": dict(Counter(s.get("status") for s in bob)),
            "bob_status_leaks": sum(s.get("status") != "unknown" or len(s) > 2 for s in bob),
            "alice_status": dict(Counter(s.get("status") for s in alice)),
            "no_owner_status": dict(Counter(s.get("status") for s in anyone)),
            "bob_claim_results": dict(
                Counter(
                    c.get("refused") or ("claimed" if c.get("claimed") else "?") for c in bob_claims
                )
            ),
            "bob_claim_wins": sum(bool(c.get("claimed")) for c in bob_claims),
            "anonymous_status_leaks": sum(s.get("status") != "unknown" for s in nobody),
            "anonymous_claim_wins": sum(bool(c.get("claimed")) for c in nobody_claims),
            "status_after_bob_claims": dict(Counter(s.get("status") for s in after)),
            "alice_claim_wins": sum(bool(c.get("claimed")) for c in alice_claims),
        },
    )


@scenario
async def claim_race(src: str) -> dict[str, Any]:
    """50 completed uploads per store, then 20 concurrent claims on each record. Exactly
    one claim per record may win. Run on the memory store and the SQLite store."""
    result: dict[str, Any] = {"supported": True}
    for store in ("memory", "sqlite"):
        stack = start(src, store=store)
        caps = await capabilities(stack)
        if missing := lacking(caps, "claim"):
            return unsupported(stack, missing)
        tickets = [await issue(stack) for _ in range(50)]
        replies = await asyncio.gather(
            *(send(stack, t, file_body(4096, seed=i)[0]) for i, t in enumerate(tickets))
        )
        winners: Counter[int] = Counter()
        refusals: Counter[str] = Counter()
        for t in tickets:
            claims = await asyncio.gather(*(claim(stack, t["id"]) for _ in range(20)))
            winners[sum(bool(c.get("claimed")) for c in claims)] += 1
            refusals.update(c["refused"] for c in claims if "refused" in c)
        statuses = Counter([(await status_of(stack, t["id"])).get("status") for t in tickets])
        result[store] = finish(
            stack,
            {
                "upload_outcomes": outcomes(list(replies)),
                "records_by_winner_count": {str(k): v for k, v in sorted(winners.items())},
                "total_wins": sum(k * v for k, v in winners.items()),
                "refusals": dict(refusals),
                "status_after": dict(statuses),
            },
        )
    return result


@scenario
async def abandoned_after_crash(src: str) -> dict[str, Any]:
    """A slow upload is mid-stream when the gateway is SIGKILLed. A new gateway on the
    same SQLite file (upload_timeout 2 s, destination timeout 5 s) reads the record right
    away and again until redeemed_at plus both and 30 s has passed. The first gateway runs
    with a 60 s upload_timeout so its own watchdog cannot end the upload before the kill."""
    db = os.path.join(tempfile.mkdtemp(), "tickets.db")
    first = start(src, store="sqlite", db=db, upload_timeout=60)

    async def slow() -> AsyncIterator[bytes]:
        yield part_head("slow.bin")
        chunk = b"s" * (128 * 1024)
        for _ in range(60):
            yield chunk
            await asyncio.sleep(2)
        yield TAIL

    ticket = await issue(first)
    t0 = time.monotonic()
    task = asyncio.create_task(send(first, ticket, slow, timeout=120))
    await asyncio.sleep(3)
    upstream = (await backend(first))["concurrent"]
    before_kill = await status_of(first, ticket["id"])
    first.gateway.kill()
    first.gateway.wait(5)
    client = await task
    second = start(src, store="sqlite", db=db, upload_timeout=2, dest_timeout=5)
    right_after = await status_of(second, ticket["id"])
    # redeemed_at is a moment after t0. Up to 1.5.1 the destination's 5 s did not count, so
    # poll from before that.
    await asyncio.sleep(max(0.0, t0 + 2 + 30 + 1 - time.monotonic()))
    after_wait = await status_of(second, ticket["id"])
    for _ in range(8):
        if after_wait.get("status") != "redeemed":
            break
        await asyncio.sleep(1)
        after_wait = await status_of(second, ticket["id"])
    commits = (await backend(first))["commits"]
    finish(first, {})
    return finish(
        second,
        {
            "backend_requests_open_at_kill": upstream,
            "status_before_kill": before_kill,
            "client_saw": {"http": client.status, "error": client.error, "body": client.body},
            "status_right_after_restart": right_after,
            "status_after_wait": after_wait,
            "waited_s": round(time.monotonic() - t0, 1),
            "backend_committed": ticket["id"] in commits,
        },
    )


@scenario
async def error_details(src: str) -> dict[str, Any]:
    """Three refusals, and the machine-readable ``details`` each one carries: an
    oversize upload (max_size 1 MiB), a text file into the image destination, and a
    declared digest that does not match (where supported)."""
    stack = start(src, max_size=MB)
    caps = await capabilities(stack)
    cases: dict[str, Any] = {}

    async def run(name: str, issue_kw: dict[str, Any], body: Body) -> None:
        ticket = await issue(stack, **issue_kw)
        if "path" not in ticket:
            cases[name] = {"issue": ticket}
            return
        reply = await send(stack, ticket, body)
        stored = await status_of(stack, ticket["id"])
        cases[name] = {
            "http": reply.status,
            "error": reply.body.get("error"),
            "details": reply.body.get("details", "none returned"),
            "status_details": stored.get("details", "none returned"),
        }

    await run("oversize", {}, file_body(2 * MB, seed=1)[0])
    await run(
        "wrong_media_type",
        {"destination": "images"},
        named_body(b"just text", "notes.txt", "text/plain"),
    )
    if caps.get("expected_digest"):
        wrong = b64url_of(hashlib.sha256(b"something else").hexdigest())
        await run("digest_mismatch", {"expected_digest": wrong}, named_body(b"hello", "h.txt"))
    else:
        cases["digest_mismatch"] = {"supported": False}
    return finish(stack, cases)


@scenario
async def digest_format(src: str) -> dict[str, Any]:
    """The digest a completed upload reports: hex or base64url, and does it decode to the
    SHA-256 of the bytes sent."""
    stack = start(src)
    body, digest = file_body(100 * 1024, seed=5)
    reply = await upload(stack, body)
    value = str(reply.body.get("file", {}).get("digest", {}).get("value", ""))
    is_hex = bool(re.fullmatch(r"[0-9a-f]{64}", value))
    is_b64 = bool(re.fullmatch(r"[A-Za-z0-9_-]{43}", value))
    matches = digest_matches(value, digest)
    return finish(
        stack,
        {
            "outcome": reply.body.get("status") or reply.body.get("error"),
            "digest": reply.body.get("file", {}).get("digest"),
            "format": "hex" if is_hex else "base64url" if is_b64 else "other",
            "matches_sha256_of_bytes_sent": matches,
        },
    )


@scenario
async def filename_hygiene(src: str) -> dict[str, Any]:
    """Names the gateway passes on: a right-to-left override, a 300-character name in a
    two-byte script, and a decomposed accent."""
    stack = start(src)
    names = {
        "rtl_override": "invoice‮gpj.exe",
        "long_multibyte": "é" * 300 + ".txt",
        "decomposed": "café.txt",
    }
    result: dict[str, Any] = {}
    for key, name in names.items():
        reply = await upload(stack, named_body(b"data", name))
        got = reply.body.get("file", {}).get("name")
        entry: dict[str, Any] = {"outcome": reply.body.get("status") or reply.body.get("error")}
        if isinstance(got, str):
            entry |= {
                "name": got if len(got) < 40 else got[:12] + "..." + got[-8:],
                "chars": len(got),
                "utf8_bytes": len(got.encode()),
                "has_u202e": "‮" in got,
                "is_nfc": unicodedata.is_normalized("NFC", got),
            }
        result[key] = entry
    return finish(stack, result)


@scenario
async def sqlite_migration(src: str) -> dict[str, Any]:
    """A database written by the old release (``--old-src``), then opened by ``src``: the
    old completed record must still read completed, an old unused ticket must still
    redeem, and a new upload must work in the same file."""
    if OLD_SRC is None:
        return {"supported": False, "reason": "no --old-src given"}
    db = os.path.join(tempfile.mkdtemp(), "tickets.db")
    old = start(OLD_SRC, store="sqlite", db=db)
    old_body, old_digest = file_body(50_000, seed=11)
    old_reply = await upload(old, old_body)
    spare = await issue(old)
    finish(old, {})
    with contextlib.closing(sqlite3.connect(db)) as conn:
        old_columns = [row[1] for row in conn.execute("PRAGMA table_info(tickets)")]
    new = start(src, store="sqlite", db=db)
    caps = await capabilities(new)
    with contextlib.closing(sqlite3.connect(db)) as conn:
        new_columns = [row[1] for row in conn.execute("PRAGMA table_info(tickets)")]
    old_status = await status_of(new, old_reply.body["id"])
    spare_body, spare_digest = file_body(30_000, seed=12)
    spare_reply = await send(new, spare, spare_body)
    new_body, new_digest = file_body(40_000, seed=13)
    new_reply = await upload(new, new_body)
    new_status = await status_of(new, new_reply.body["id"])
    claimed = await claim(new, old_reply.body["id"]) if caps.get("claim") else None
    commits = (await backend(new))["commits"]
    return finish(
        new,
        {
            "trivial": Path(OLD_SRC).resolve() == Path(src).resolve(),
            "old_upload": old_reply.body.get("status") or old_reply.body.get("error"),
            "columns_before": old_columns,
            "columns_added": [c for c in new_columns if c not in old_columns],
            "old_record_status_in_new": old_status.get("status"),
            "old_record_size_ok": old_status.get("file", {}).get("size") == 50_000,
            "old_unused_ticket_in_new": spare_reply.body.get("status")
            or spare_reply.body.get("error"),
            "old_ticket_bytes_ok": commits.get(spare["id"], {}).get("sha256") == spare_digest,
            "new_upload": new_reply.body.get("status") or new_reply.body.get("error"),
            "new_record_status": new_status.get("status"),
            "new_bytes_ok": commits.get(new_reply.body["id"], {}).get("sha256") == new_digest,
            "claim_old_record": claimed if claimed is not None else "claim unsupported",
            "old_record_digest_ok": digest_matches(
                str(old_status.get("file", {}).get("digest", {}).get("value", "")), old_digest
            ),
        },
    )


# ----- 0.5.0: small client chunks, store-backed uploads, replicas, the completion hook -----
#
# The replica scenarios run two gateway processes in front of one backend and one shared
# store. Redis scenarios use a fresh key prefix per run and delete only their own keys.

REDIS_URL = "redis://localhost:56379/0"  # set by --redis-url


# macOS caps the accept queue at 128 (kern.ipc.somaxconn), so a burst of connections
# can be reset before the gateway accepts them. The new scenarios retry a connection the
# kernel refused, which is safe because nothing reached the gateway, and report how
# often that happened as ``connect_retries``. Latency includes the retries.
CONNECT_RETRIES: Counter[str] = Counter()


async def http_rc(port: int, method: str, path: str, **kw: Any) -> Reply:
    t0 = time.perf_counter()
    for attempt in range(40):
        reply = await http(port, method, path, **kw)
        if reply.status or not (reply.error or "").startswith("connect:"):
            break
        CONNECT_RETRIES["total"] += 1
        await asyncio.sleep(min(0.05 * (attempt + 1), 0.5))
    reply.elapsed = time.perf_counter() - t0
    return reply


async def issue_rc(stack: Stack, **kw: Any) -> dict[str, Any]:
    reply = await http_rc(
        stack.gateway_port,
        "POST",
        "/_issue",
        headers={"Content-Type": "application/json"},
        body=json.dumps(kw).encode(),
    )
    if "path" not in reply.body:
        return {"issue_failed": reply.status or reply.error, **reply.body}
    return reply.body


async def send_rc(stack: Stack, ticket: dict[str, Any], body: Body, **kw: Any) -> Reply:
    reply = await http_rc(stack.gateway_port, "POST", ticket["path"], headers=CT, body=body, **kw)
    reply.body.setdefault("id", ticket.get("id"))
    return reply


async def upload_rc(stack: Stack, body: Body, *, retries: int = 0, **kw: Any) -> Reply:
    """``upload`` with connection retries. Fails loudly if the ticket cannot be issued."""
    ticket = await issue_rc(stack)
    if "path" not in ticket:
        return Reply(0, ticket, 0.0, 0, "issue failed")
    for attempt in range(retries + 1):
        reply = await send_rc(stack, ticket, body, **kw)
        if reply.status != 503 or attempt == retries:
            break
        await asyncio.sleep(0.25 + random.random() * 0.5)
    return reply


async def status_rc(stack: Stack, record_id: str) -> dict[str, Any]:
    return (await http_rc(stack.gateway_port, "GET", f"/_status/{record_id}")).body


async def claim_rc(stack: Stack, record_id: str) -> dict[str, Any]:
    return (await http_rc(stack.gateway_port, "POST", f"/_claim/{record_id}")).body


def redis_prefix(tag: str) -> str:
    return f"mcp_upload_stress:{tag}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def redis_cleanup(prefix: str) -> int:
    """Delete every key under ``prefix`` and return how many there were."""
    import redis

    client = redis.Redis.from_url(REDIS_URL)
    try:
        keys = list(client.scan_iter(match=f"{prefix}:*", count=1000))
        for i in range(0, len(keys), 500):
            client.delete(*keys[i : i + 500])
        return len(keys)
    finally:
        client.close()


def redis_args(prefix: str) -> dict[str, Any]:
    return {"store": "redis", "redis_url": REDIS_URL, "prefix": prefix}


def wrong_bytes(replies: list[Reply], digests: list[str], commits: dict[str, Any]) -> int:
    """Completed uploads whose backend commit is missing or has other bytes."""
    return sum(
        1
        for r, d in zip(replies, digests, strict=True)
        if r.body.get("status") == "completed" and commits.get(r.body["id"], {}).get("sha256") != d
    )


@scenario
async def throughput_small_chunks(src: str) -> dict[str, Any]:
    """The client sends 16 KiB chunked frames, as many clients and proxies do: one 512 MiB
    upload, then 100 concurrent 8 MiB uploads (cap 256). Throughput, the gateway's and
    the backend's CPU seconds, and integrity."""
    stack = start(src, max_in_flight=256)
    try:
        body, digest = file_body(512 * MB, chunk=16 * 1024)
        g0, b0 = cpu_seconds(stack.gateway), cpu_seconds(stack.backend)
        reply = await upload_rc(stack, body)
        g1, b1 = cpu_seconds(stack.gateway), cpu_seconds(stack.backend)
        commits = (await backend(stack))["commits"]
        single = {
            "outcome": reply.body.get("status") or reply.body.get("error") or reply.error,
            "mib_per_s": round(512 / reply.elapsed),
            "gateway_cpu_s": round(g1 - g0, 2),
            "backend_cpu_s": round(b1 - b0, 2),
            "integrity_ok": commits.get(reply.body.get("id"), {}).get("sha256") == digest,
        }
        bodies = [file_body(8 * MB, chunk=16 * 1024, seed=i) for i in range(100)]
        g0, b0 = cpu_seconds(stack.gateway), cpu_seconds(stack.backend)
        t = time.perf_counter()
        replies = await asyncio.gather(*(upload_rc(stack, b, retries=20) for b, _ in bodies))
        wall = time.perf_counter() - t
        g1, b1 = cpu_seconds(stack.gateway), cpu_seconds(stack.backend)
        commits = (await backend(stack))["commits"]
        concurrent = {
            "outcomes": outcomes(replies),
            "aggregate_mib_per_s": round(100 * 8 / wall),
            "p99_latency_s": round(pct([r.elapsed for r in replies], 99), 2),
            "gateway_cpu_s": round(g1 - g0, 2),
            "backend_cpu_s": round(b1 - b0, 2),
            "integrity_violations": wrong_bytes(replies, [d for _, d in bodies], commits),
        }
    finally:
        stop(stack)
    return finish(stack, {"single_512mib": single, "concurrent_100x8mib": concurrent})


@scenario
async def store_backed_uploads(src: str) -> dict[str, Any]:
    """400 tickets issued at once, then 400 concurrent 64 KiB uploads, through the SQLite
    store and then the Redis store. Issue rate, upload rate, latency, integrity.

    Redis runs with a BlockingConnectionPool of 64, and once more with the client the
    README shows, ``Redis.from_url(url)``, whose pool (redis-py 6 and later) raises past
    100 connections. Failed issues are counted and those tickets skipped."""
    result: dict[str, Any] = {}
    for store in ("sqlite", "redis", "redis_default_client"):
        prefix = redis_prefix("store") if store.startswith("redis") else None
        args = redis_args(prefix) if prefix else {"store": "sqlite"}
        if store == "redis_default_client":
            args["redis_pool"] = "default"
        stack = start(src, max_in_flight=512, **args)
        try:
            t = time.perf_counter()
            issued = await asyncio.gather(*(issue_rc(stack) for _ in range(400)))
            issue_wall = time.perf_counter() - t
            tickets = [tk for tk in issued if "path" in tk]
            bodies = [file_body(64 * 1024, seed=i) for i in range(len(tickets))]
            g0 = cpu_seconds(stack.gateway)
            t = time.perf_counter()
            replies = await asyncio.gather(
                *(send_rc(stack, tk, b) for tk, (b, _) in zip(tickets, bodies, strict=True))
            )
            wall = time.perf_counter() - t
            g1 = cpu_seconds(stack.gateway)
            commits = (await backend(stack))["commits"]
            latencies = [r.elapsed for r in replies]
            result[store] = {
                "issue_per_s": round(400 / issue_wall),
                "issue_failures": dict(
                    Counter(str(tk["issue_failed"]) for tk in issued if "path" not in tk)
                ),
                "outcomes": outcomes(replies),
                "uploads_per_s": round(len(tickets) / wall) if tickets else 0,
                "p50_latency_ms": round(pct(latencies, 50) * 1000, 1),
                "p99_latency_ms": round(pct(latencies, 99) * 1000, 1),
                "gateway_cpu_s": round(g1 - g0, 2),
                "integrity_violations": wrong_bytes(replies, [d for _, d in bodies], commits),
                "backend_commits": len(commits),
            }
        finally:
            stop(stack)
            if prefix:
                result.setdefault(store, {})["redis_keys_removed"] = redis_cleanup(prefix)
        result[store] = finish(stack, result[store])
    return result


async def two_replicas(src: str, store_args: dict[str, Any]) -> dict[str, Any]:
    """Replica A issues 200 tickets. 100 are uploaded to replica B alone, and 100 are
    posted to A and B at the same moment (one winner each, the loser refused). Every
    record's status is read on both replicas. Then every completed record gets 20
    concurrent claims, 10 on each replica, and exactly one may win."""
    a = start(src, max_in_flight=512, **store_args)
    b = replica(src, a, max_in_flight=512, **store_args)
    try:
        caps = await capabilities(a)
        if missing := lacking(caps, "claim"):
            stop(b)
            return unsupported(a, missing)
        size = 256 * 1024
        tickets = list(await asyncio.gather(*(issue_rc(a) for _ in range(200))))
        if failed := [t for t in tickets if "path" not in t]:
            raise RuntimeError(f"{len(failed)} issues failed on A, first: {failed[0]}")
        bodies = [file_body(size, chunk=64 * 1024, seed=3000 + i) for i in range(200)]

        order = random.Random(17)

        async def race(t: dict[str, Any], body: Body) -> tuple[Reply, Reply]:
            # Which replica's request is started first alternates at random, so neither
            # side wins just by being scheduled first.
            if order.random() < 0.5:
                ra, rb = await asyncio.gather(send_rc(a, t, body), send_rc(b, t, body))
            else:
                rb, ra = await asyncio.gather(send_rc(b, t, body), send_rc(a, t, body))
            return ra, rb

        solo_task = asyncio.gather(*(send_rc(b, tickets[i], bodies[i][0]) for i in range(100)))
        race_task = asyncio.gather(*(race(tickets[i], bodies[i][0]) for i in range(100, 200)))
        solo, races = await asyncio.gather(solo_task, race_task)
        await asyncio.sleep(0.5)
        commits = (await backend(a))["commits"]

        expected: dict[str, str] = {}  # record id -> "completed" or what a loser left
        solo_wrong = 0
        for i, r in enumerate(solo):
            if r.body.get("status") == "completed":
                expected[tickets[i]["id"]] = "completed"
                if commits.get(tickets[i]["id"], {}).get("sha256") != bodies[i][1]:
                    solo_wrong += 1
        winners: Counter[int] = Counter()
        winner_side: Counter[str] = Counter()
        loser: Counter[str] = Counter()
        race_wrong = 0
        for j, (ra, rb) in enumerate(races):
            i = 100 + j
            wins = [
                side for side, r in (("A", ra), ("B", rb)) if r.body.get("status") == "completed"
            ]
            winners[len(wins)] += 1
            winner_side.update(wins)
            for r in (ra, rb):
                if r.body.get("status") != "completed":
                    loser[f"{r.status} {r.body.get('error') or r.error}"] += 1
            if wins:
                expected[tickets[i]["id"]] = "completed"
                if commits.get(tickets[i]["id"], {}).get("sha256") != bodies[i][1]:
                    race_wrong += 1

        async def check_status(stack: Stack) -> dict[str, Any]:
            got = await asyncio.gather(*(status_rc(stack, t["id"]) for t in tickets))
            wrong = 0
            for t, s, (_, d) in zip(tickets, got, bodies, strict=True):
                if expected.get(t["id"]) == "completed":
                    file = s.get("file", {})
                    ok = (
                        s.get("status") == "completed"
                        and file.get("size") == size
                        and digest_matches(str(file.get("digest", {}).get("value", "")), d)
                    )
                    wrong += not ok
            return {"statuses": dict(Counter(s.get("status") for s in got)), "wrong": wrong}

        status_a = await check_status(a)
        status_b = await check_status(b)

        claim_winners: Counter[int] = Counter()
        claim_side: Counter[str] = Counter()
        refusals: Counter[str] = Counter()
        for rid, state in expected.items():
            if state != "completed":
                continue
            sides = ["A"] * 10 + ["B"] * 10
            order.shuffle(sides)
            claims = await asyncio.gather(
                *(claim_rc(a if side == "A" else b, rid) for side in sides)
            )
            claim_winners[sum(bool(c.get("claimed")) for c in claims)] += 1
            claim_side.update(
                side for side, c in zip(sides, claims, strict=True) if c.get("claimed")
            )
            refusals.update(c.get("refused", "?") for c in claims if not c.get("claimed"))
        after = await asyncio.gather(*(status_rc(a, rid) for rid in expected))
        result = {
            "supported": True,
            "solo_on_b": outcomes(list(solo)),
            "solo_integrity_violations": solo_wrong,
            "race_tickets_by_winner_count": {str(k): v for k, v in sorted(winners.items())},
            "race_winner_replica": dict(winner_side),
            "race_loser_replies": dict(loser),
            "race_integrity_violations": race_wrong,
            "backend_commits": len(commits),
            "status_on_a": status_a,
            "status_on_b": status_b,
            "claim_records_by_winner_count": {str(k): v for k, v in sorted(claim_winners.items())},
            "claim_winner_replica": dict(claim_side),
            "claim_refusals": dict(refusals),
            "status_after_claims_on_a": dict(Counter(s.get("status") for s in after)),
        }
    finally:
        stop(b)
        stop(a)
    finish(b, {})
    result["replica_b_peak_rss_mb"] = round(b.watch.peak_mb)
    return finish(a, result)


@scenario
async def redis_two_replicas(src: str) -> dict[str, Any]:
    """Two gateway processes sharing one Redis under one prefix. See ``two_replicas``."""
    prefix = redis_prefix("replicas")
    try:
        result = await two_replicas(src, redis_args(prefix))
    finally:
        removed = redis_cleanup(prefix)
    result["redis_keys_removed"] = removed
    return result


@scenario
async def sqlite_two_processes(src: str) -> dict[str, Any]:
    """Two gateway processes sharing one SQLite file. See ``two_replicas``."""
    db = os.path.join(tempfile.mkdtemp(), "tickets.db")
    return await two_replicas(src, {"store": "sqlite", "db": db})


@scenario
async def on_complete_hook(src: str) -> dict[str, Any]:
    """200 concurrent uploads, 150 good (256 KiB) and 50 oversize (2 MiB against a 1 MiB
    limit), with an on_complete hook that sleeps 50 ms and counts by final status, and
    the same load on a twin without the hook. Three rounds each, alternating. The hook
    must see 150 completed and 50 failed, and must not add to upload latency."""
    probe = start(src)
    caps = await capabilities(probe)
    if missing := lacking(caps, "on_complete"):
        return unsupported(probe, missing)
    stop(probe)

    async def one_round(hook: bool, seed: int) -> dict[str, Any]:
        stack = start(src, max_size=MB, max_in_flight=256, hook=hook, hook_delay=0.05)
        try:
            kinds = ["good"] * 150 + ["oversize"] * 50
            random.Random(seed).shuffle(kinds)
            bodies = [
                file_body(256 * 1024 if k == "good" else 2 * MB, seed=seed * 1000 + i)
                for i, k in enumerate(kinds)
            ]
            replies = await asyncio.gather(*(upload_rc(stack, b) for b, _ in bodies))
            await asyncio.sleep(1)
            hooks = await get_json(stack.gateway_port, "/_hooks") if hook else None
            commits = (await backend(stack))["commits"]
            good = [r for k, r in zip(kinds, replies, strict=True) if k == "good"]
            bad = [r for k, r in zip(kinds, replies, strict=True) if k == "oversize"]
            good_digests = [d for k, (_, d) in zip(kinds, bodies, strict=True) if k == "good"]
            return {
                "good_outcomes": outcomes(good),
                "oversize_outcomes": outcomes(bad),
                "good_p50_ms": round(pct([r.elapsed for r in good], 50) * 1000, 1),
                "good_p99_ms": round(pct([r.elapsed for r in good], 99) * 1000, 1),
                "integrity_violations": wrong_bytes(good, good_digests, commits),
                "hooks": hooks,
            }
        finally:
            stop(stack)

    with_hook: list[dict[str, Any]] = []
    without: list[dict[str, Any]] = []
    for n in range(3):
        if n % 2 == 0:
            with_hook.append(await one_round(True, n))
            without.append(await one_round(False, n))
        else:
            without.append(await one_round(False, n))
            with_hook.append(await one_round(True, n))
    counts = [(r["hooks"] or {}).get("counts", {}) for r in with_hook]
    return {
        "supported": True,
        "hook_counts_per_round": counts,
        "hook_counts_exact": all(c == {"completed": 150, "failed": 50} for c in counts),
        "median_good_p50_ms_with_hook": statistics.median(r["good_p50_ms"] for r in with_hook),
        "median_good_p50_ms_without": statistics.median(r["good_p50_ms"] for r in without),
        "median_good_p99_ms_with_hook": statistics.median(r["good_p99_ms"] for r in with_hook),
        "median_good_p99_ms_without": statistics.median(r["good_p99_ms"] for r in without),
        "rounds_with_hook": with_hook,
        "rounds_without": without,
    }


# ----- 0.6.0 features: function destinations, the filesystem sink, raw uploads ----------
#
# Like the 0.4.0 scenarios, each asks the gateway for its capabilities first and
# reports ``{"supported": false}`` on a version that lacks the feature.


async def sink_stats(stack: Stack) -> dict[str, Any]:
    return await get_json(stack.gateway_port, "/_sink_stats")


def raw_file_body(size: int, *, seed: int = 0, chunk: int = 256 * 1024) -> tuple[Body, str]:
    """A streamed raw body of ``size`` pseudo-random bytes and its SHA-256."""
    block = random.Random(seed).randbytes(min(chunk, max(size, 1)))
    digest = hashlib.sha256()
    left = size
    while left:
        n = min(len(block), left)
        digest.update(block[:n])
        left -= n

    async def gen() -> AsyncIterator[bytes]:
        left = size
        while left:
            n = min(len(block), left)
            yield block[:n]
            left -= n

    return gen, digest.hexdigest()


def failed_but_kept(results: list[tuple[str, Reply, str | None]], commits: dict[str, Any]) -> int:
    return sum(
        1
        for _, reply, _ in results
        if reply.body.get("status") != "completed" and reply.body.get("id") in commits
    )


def results_wrong_bytes(
    results: list[tuple[str, Reply, str | None]], commits: dict[str, Any]
) -> int:
    return sum(
        1
        for _, reply, digest in results
        if reply.body.get("status") == "completed"
        and commits.get(reply.body.get("id"), {}).get("sha256") != digest
    )


def by_kind(results: list[tuple[str, Reply, str | None]]) -> dict[str, dict[str, int]]:
    counts: dict[str, Counter[str]] = {}
    for kind, reply, _ in results:
        counts.setdefault(kind, Counter())[
            reply.body.get("error") or reply.body.get("status") or reply.error or str(reply.status)
        ] += 1
    return {k: dict(v) for k, v in counts.items()}


@scenario
async def sink_integrity(src: str) -> dict[str, Any]:
    """50 concurrent uploads of up to 4 MiB into a function destination, once into an
    in-process memory sink and once into the filesystem sink. Every completed upload
    must be committed with exactly its bytes, and no temporary file may remain."""
    result: dict[str, Any] = {"supported": True}
    for kind, cap in (("memory", "sink"), ("filesystem", "filesystem_sink")):
        stack = start(src, sink=kind, max_in_flight=100)
        caps = await capabilities(stack)
        if missing := lacking(caps, cap):
            result[kind] = unsupported(stack, missing)
            result["supported"] = False
            continue
        rng = random.Random(7)
        bodies = [file_body(rng.randint(1, 4 * MB), seed=300 + i) for i in range(50)]
        t = time.perf_counter()
        replies = await asyncio.gather(*(upload(stack, b, retries=10) for b, _ in bodies))
        wall = time.perf_counter() - t
        await asyncio.sleep(0.5)
        stats = await sink_stats(stack)
        results = [("honest", r, d) for r, (_, d) in zip(replies, bodies, strict=True)]
        result[kind] = finish(
            stack,
            {
                "sink_active": caps.get("sink_active"),
                "outcomes": outcomes(list(replies)),
                "committed": len(stats["commits"]),
                "completed_but_wrong_or_missing_bytes": results_wrong_bytes(
                    results, stats["commits"]
                ),
                "temp_files_left": stats.get("temp_files", 0),
                "wall_s": round(wall, 1),
            },
        )
    return result


@scenario
async def sink_mixed_failures(src: str) -> dict[str, Any]:
    """Into the filesystem sink, max_size 4 MiB, at once: 20 honest uploads, 10 clients
    that vanish mid-body, 10 oversize bodies, 10 declared digests that do not match.
    No failed upload may leave a file, and no temporary file may remain."""
    stack = start(src, sink="filesystem", max_size=4 * MB, max_in_flight=100)
    caps = await capabilities(stack)
    if missing := lacking(caps, "filesystem_sink"):
        return unsupported(stack, missing)
    rng = random.Random(11)

    async def honest(i: int) -> tuple[str, Reply, str | None]:
        body, digest = file_body(rng.randint(1, 3 * MB), seed=500 + i)
        return "honest", await upload(stack, body, retries=10, timeout=60), digest

    async def vanish(i: int) -> tuple[str, Reply, str | None]:
        body, _ = file_body(3 * MB, seed=600 + i)
        cut = rng.randint(256 * 1024, 2 * MB)
        return "vanish", await upload(stack, body, retries=10, abort_after=cut), None

    async def oversize(i: int) -> tuple[str, Reply, str | None]:
        body, _ = file_body(6 * MB, seed=700 + i)
        return "oversize", await upload(stack, body, retries=10, timeout=60), None

    async def wrong_digest(i: int) -> tuple[str, Reply, str | None]:
        body, _ = file_body(2 * MB, seed=800 + i)
        ticket = await issue(stack, expected_digest=b64url_of(hashlib.sha256(b"no").hexdigest()))
        return "wrong_digest", await send(stack, ticket, body, timeout=60), None

    kinds = [honest] * 20 + [vanish] * 10 + [oversize] * 10 + [wrong_digest] * 10
    rng.shuffle(kinds)
    results = await asyncio.gather(*(k(i) for i, k in enumerate(kinds)))
    # A vanished client is noticed when its next read fails, and a write still running
    # in a thread is cleaned up after it returns, so give both a moment.
    await asyncio.sleep(1.5)
    stats = await sink_stats(stack)
    commits = stats["commits"]
    vanished = [
        (await status_of(stack, reply.body["id"])).get("error")
        for kind, reply, _ in results
        if kind == "vanish"
    ]
    return finish(
        stack,
        {
            "supported": True,
            "outcomes_by_kind": by_kind(list(results)),
            "vanished_records": dict(Counter(vanished)),
            "files_committed": len(commits),
            "honest_completed": sum(
                k == "honest" and r.body.get("status") == "completed" for k, r, _ in results
            ),
            "completed_but_wrong_or_missing_bytes": results_wrong_bytes(list(results), commits),
            "failed_but_file_present": failed_but_kept(list(results), commits),
            "temp_files_left": stats["temp_files"],
        },
    )


@scenario
async def raw_uploads(src: str) -> dict[str, Any]:
    """Raw-body uploads, max_size 4 MiB, to the HTTP backend: 30 honest ones (POST and
    PUT, filename from Content-Disposition or the query), then refusals: declared length
    over the limit, chunked bodies over it, wrong declared digests, a wrong media type,
    URL-encoded forms and clients that vanish. Checks the bytes, the names, which
    refusals left the ticket unspent, and that nothing refused was committed."""
    stack = start(src, raw_uploads=True, max_size=4 * MB, max_in_flight=100)
    caps = await capabilities(stack)
    if missing := lacking(caps, "raw_uploads"):
        return unsupported(stack, missing)
    rng = random.Random(13)
    port = stack.gateway_port

    async def honest(i: int) -> tuple[str, Reply, str | None]:
        body, digest = raw_file_body(rng.randint(0, 2 * MB), seed=900 + i)
        ticket = await issue(stack)
        name = f"raw {i}.bin"
        headers = {"Content-Type": "application/octet-stream"}
        path = ticket["path"]
        if i % 2:
            path += f"?filename=raw%20{i}.bin"
        else:
            headers["Content-Disposition"] = f"attachment; filename*=UTF-8''raw%20{i}.bin"
        method = "PUT" if i % 3 else "POST"
        reply = await http(port, method, path, headers=headers, body=body, timeout=60)
        reply.body.setdefault("id", ticket["id"])
        reply.body["name_ok"] = reply.body.get("file", {}).get("name") == name
        return "honest", reply, digest

    async def refused(
        kind: str, body: Body | bytes, headers: dict[str, str], **issue_kw: Any
    ) -> tuple[str, Reply, str | None]:
        ticket = await issue(stack, **issue_kw)
        reply = await http(port, "PUT", ticket["path"], headers=headers, body=body, timeout=60)
        reply.body.setdefault("id", ticket["id"])
        reply.body["record_after"] = (await status_of(stack, ticket["id"])).get("status")
        return kind, reply, None

    octet = {"Content-Type": "application/octet-stream"}
    jobs: list[Awaitable[tuple[str, Reply, str | None]]] = [honest(i) for i in range(30)]
    jobs += [refused("declared_oversize", b"x" * (5 * MB), octet) for _ in range(5)]
    jobs += [refused("chunked_oversize", raw_file_body(6 * MB, seed=i)[0], octet) for i in range(5)]
    wrong = b64url_of(hashlib.sha256(b"not this").hexdigest())
    jobs += [
        refused("wrong_digest", raw_file_body(MB, seed=i)[0], octet, expected_digest=wrong)
        for i in range(5)
    ]
    jobs += [
        refused("text_into_images", b"hello", {"Content-Type": "text/plain"}, destination="images")
        for _ in range(3)
    ]
    form = {"Content-Type": "application/x-www-form-urlencoded"}
    jobs += [refused("urlencoded", b"file=hello", form) for _ in range(3)]

    async def vanish(i: int) -> tuple[str, Reply, str | None]:
        ticket = await issue(stack)
        body, _ = raw_file_body(3 * MB, seed=950 + i)
        cut = rng.randint(256 * 1024, 2 * MB)
        reply = await http(port, "PUT", ticket["path"], headers=octet, body=body, abort_after=cut)
        reply.body.setdefault("id", ticket["id"])
        return "vanish", reply, None

    jobs += [vanish(i) for i in range(5)]
    results = await asyncio.gather(*jobs)
    await asyncio.sleep(1)
    commits = (await backend(stack))["commits"]
    records_after: dict[str, Counter[str]] = {}
    for kind, reply, _ in results:
        if kind == "vanish":
            reply.body["record_after"] = (await status_of(stack, reply.body["id"])).get("error")
        if kind != "honest":
            records_after.setdefault(kind, Counter())[str(reply.body.get("record_after"))] += 1
    return finish(
        stack,
        {
            "supported": True,
            "outcomes_by_kind": by_kind(list(results)),
            "http_status_by_kind": {
                kind: dict(Counter(r.status for k, r, _ in results if k == kind))
                for kind in dict.fromkeys(k for k, _, _ in results)
            },
            "record_after_refusal": {k: dict(v) for k, v in records_after.items()},
            "honest_names_ok": sum(
                bool(r.body.get("name_ok")) for k, r, _ in results if k == "honest"
            ),
            "completed_but_wrong_or_missing_bytes": results_wrong_bytes(list(results), commits),
            "failed_but_committed": failed_but_kept(list(results), commits),
            "backend_commits": len(commits),
        },
    )


# ----- bearer tokens, headless uploads and destination choice (1.1.0) --------------------

# The stress gateway's and stress MCP server's token format, ``tok.<user>.<mac>``. The
# harness mints tokens itself rather than importing them, so it never imports the
# library under test.
TOKEN_KEY = b"stress-harness-token-key"
EXT = "me.imaadkhan/upload-ticket"


def token_for(user: str) -> str:
    mac = hmac.new(TOKEN_KEY, user.encode(), hashlib.sha256).hexdigest()[:32]
    return f"tok.{user}.{mac}"


def forged(user: str) -> str:
    """A token for ``user`` with its last character changed, so its MAC fails."""
    good = token_for(user)
    return good[:-1] + ("0" if good[-1] != "0" else "1")


async def send_as(stack: Stack, ticket: dict[str, Any], body: Body, token: str | None) -> Reply:
    headers = dict(CT)
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    reply = await http_rc(stack.gateway_port, "POST", ticket["path"], headers=headers, body=body)
    reply.body.setdefault("id", ticket.get("id"))
    return reply


async def bearer_mode(src: str, mode: str, store_args: dict[str, Any]) -> dict[str, Any]:
    """One gateway in ``mode`` (ticket_bearer or bearer): 100 honest uploads by ten
    owners with their own tokens, then 30 refusals (10 with no token, 10 with a forged
    one, 10 with another user's valid token), each followed by the owner uploading to
    the same ticket, then 10 records each hit by 50 concurrent uploads with the owner's
    token."""
    stack = start(src, auth=mode, max_in_flight=1024, **store_args)
    caps = await capabilities(stack)
    if missing := lacking(caps, "authenticate"):
        return unsupported(stack, missing)
    if caps.get("auth_mode") != mode:
        return unsupported(stack, [f"auth_mode {mode}"])
    rng = random.Random(41)
    users = [f"user{i}" for i in range(10)]

    tickets = list(
        await asyncio.gather(*(issue_rc(stack, owner=users[i % 10]) for i in range(100)))
    )
    bodies = [
        file_body(rng.randint(1, 256 * 1024), chunk=64 * 1024, seed=5000 + i) for i in range(100)
    ]
    honest = await asyncio.gather(
        *(send_as(stack, t, bodies[i][0], token_for(users[i % 10])) for i, t in enumerate(tickets))
    )
    url_has_secret = sum(not t["path"].rsplit("/", 1)[1].startswith("up_") for t in tickets)

    kinds = [("missing", None), ("invalid", forged("alice")), ("other_owner", token_for("bob"))]
    refused_tickets = [
        (kind, token, await issue_rc(stack, owner="alice"))
        for kind, token in kinds
        for _ in range(10)
    ]
    refused = await asyncio.gather(
        *(
            send_as(stack, t, file_body(4096, seed=6000 + i)[0], token)
            for i, (_, token, t) in enumerate(refused_tickets)
        )
    )
    after = [await status_rc(stack, t["id"]) for _, _, t in refused_tickets]
    commits_before = (await backend(stack))["commits"]
    refused_but_committed = sum(t["id"] in commits_before for _, _, t in refused_tickets)
    owner_bodies = [file_body(32 * 1024, seed=7000 + i) for i in range(len(refused_tickets))]
    owner_after = await asyncio.gather(
        *(
            send_as(stack, t, owner_bodies[i][0], token_for("alice"))
            for i, (_, _, t) in enumerate(refused_tickets)
        )
    )

    race_tickets = [await issue_rc(stack, owner="alice") for _ in range(10)]
    winners: Counter[str] = Counter()
    race_http: Counter[str] = Counter()
    for i, t in enumerate(race_tickets):
        body, _ = file_body(16 * 1024, seed=8000 + i)
        replies = await asyncio.gather(
            *(send_as(stack, t, body, token_for("alice")) for _ in range(50))
        )
        winners[str(sum(r.status == 200 for r in replies))] += 1
        race_http.update(str(r.status or r.error) for r in replies)

    await asyncio.sleep(0.5)
    commits = (await backend(stack))["commits"]
    by_kind_http: dict[str, Counter[str]] = {}
    by_kind_error: dict[str, Counter[str]] = {}
    by_kind_after: dict[str, Counter[str]] = {}
    for (kind, _, _), reply, status in zip(refused_tickets, refused, after, strict=True):
        by_kind_http.setdefault(kind, Counter())[str(reply.status)] += 1
        by_kind_error.setdefault(kind, Counter())[
            reply.body.get("error") or reply.body.get("status") or reply.error or "?"
        ] += 1
        by_kind_after.setdefault(kind, Counter())[str(status.get("status"))] += 1
    return finish(
        stack,
        {
            "mode": mode,
            "store": caps.get("store"),
            "honest_outcomes": outcomes(list(honest)),
            "completed_but_wrong_or_missing_bytes": wrong_bytes(
                list(honest), [d for _, d in bodies], commits
            ),
            "urls_with_a_secret": url_has_secret,
            "refusal_http_by_kind": {k: dict(v) for k, v in by_kind_http.items()},
            "refusal_outcomes_by_kind": {k: dict(v) for k, v in by_kind_error.items()},
            "record_after_refusal_by_kind": {k: dict(v) for k, v in by_kind_after.items()},
            "refused_but_committed": refused_but_committed,
            "owner_after_refusal_outcomes": outcomes(list(owner_after)),
            "owner_after_refusal_wrong_bytes": wrong_bytes(
                list(owner_after), [d for _, d in owner_bodies], commits
            ),
            "race_tickets_by_winner_count": dict(winners),
            "race_http": dict(race_http),
        },
    )


async def bearer_race(src: str, store_args: dict[str, Any]) -> dict[str, Any]:
    """Bearer-only, on one store: 20 records, each hit by 50 concurrent uploads carrying
    the owner's token. The URL holds no secret, so single use rests on the store."""
    stack = start(src, auth="bearer", max_in_flight=1024, **store_args)
    caps = await capabilities(stack)
    if missing := lacking(caps, "authenticate"):
        return unsupported(stack, missing)
    winners: Counter[str] = Counter()
    race_http: Counter[str] = Counter()
    digests: dict[str, str] = {}
    for i in range(20):
        t = await issue_rc(stack, owner="alice")
        body, digest = file_body(16 * 1024, seed=9000 + i)
        digests[t["id"]] = digest
        replies = await asyncio.gather(
            *(send_as(stack, t, body, token_for("alice")) for _ in range(50))
        )
        winners[str(sum(r.status == 200 for r in replies))] += 1
        race_http.update(str(r.status or r.error) for r in replies)
    await asyncio.sleep(0.5)
    commits = (await backend(stack))["commits"]
    return finish(
        stack,
        {
            "store": caps.get("store"),
            "race_tickets_by_winner_count": dict(winners),
            "race_http": dict(race_http),
            "race_integrity_violations": sum(
                commits.get(rid, {}).get("sha256") != d for rid, d in digests.items()
            ),
        },
    )


def redis_reachable() -> bool:
    from urllib.parse import urlsplit

    parts = urlsplit(REDIS_URL)
    with socket.socket() as sock:
        sock.settimeout(1)
        return sock.connect_ex((parts.hostname or "localhost", parts.port or 6379)) == 0


@scenario
async def bearer_auth(src: str) -> dict[str, Any]:
    """Bearer tokens on the upload endpoint. With the ticket and a token, and with the
    token alone: honest uploads complete, every missing, forged or other user's token
    is refused before the ticket is spent and nothing is committed, and the owner can
    still use the ticket afterwards. Then bearer-only replay races, 50 at once per
    record, on the memory, SQLite and Redis stores (Redis when one is reachable)."""
    first = await bearer_mode(src, "ticket_bearer", {})
    if first.get("supported") is False:
        return first
    result: dict[str, Any] = {"supported": True, "ticket_bearer": first}
    result["bearer"] = await bearer_mode(src, "bearer", {})
    result["bearer_race_sqlite"] = await bearer_race(
        src, {"store": "sqlite", "db": os.path.join(tempfile.mkdtemp(), "tickets.db")}
    )
    if redis_reachable():
        prefix = redis_prefix("bearer")
        try:
            result["bearer_race_redis"] = await bearer_race(src, redis_args(prefix))
        finally:
            redis_cleanup(prefix)
    else:
        result["bearer_race_redis"] = {"skipped": f"nothing listens at {REDIS_URL}"}
    return result


def start_mcp(src: str, auth: str, *extra: str) -> Stack:
    """The stress backend and an MCP server process (``mcp_server.py``) in front of it."""
    env = {**os.environ, "PYTHONPATH": src}
    bport = free_port()
    backend_proc = subprocess.Popen([sys.executable, str(HERE / "backend.py"), str(bport)], env=env)
    wait_port(bport)
    mport = free_port()
    server = subprocess.Popen(
        [
            sys.executable,
            str(HERE / "mcp_server.py"),
            "--port",
            str(mport),
            "--backend",
            f"http://127.0.0.1:{bport}",
            "--auth",
            auth,
            *extra,
        ],
        env=env,
    )
    try:
        wait_port(mport, timeout=30)
    except RuntimeError:
        for proc in (server, backend_proc):
            proc.kill()
        raise
    watch = RssWatch(server)
    watch.base_mb = watch.sample()
    watch.start()
    return Stack(mport, bport, server, backend_proc, watch)


def b64_sha256(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


class Flows:
    """Counts passes and failures per kind of flow, with the first few errors."""

    def __init__(self) -> None:
        self.results: dict[str, dict[str, Any]] = {}

    async def run(self, kind: str, flow: Awaitable[None]) -> None:
        entry = self.results.setdefault(kind, {"flows": 0, "passed": 0, "failed": 0, "errors": []})
        entry["flows"] += 1
        try:
            await flow
            entry["passed"] += 1
        except Exception as exc:
            entry["failed"] += 1
            if len(entry["errors"]) < 3:
                entry["errors"].append(f"{type(exc).__name__}: {exc}"[:300])

    def report(self) -> dict[str, dict[str, Any]]:
        for entry in self.results.values():
            if not entry["errors"]:
                del entry["errors"]
        return self.results


@contextlib.asynccontextmanager
async def mcp_session(port: int, user: str) -> AsyncIterator[Any]:
    """An official SDK client session to the stress MCP server, as ``user``."""
    from mcp.client import Client
    from mcp.client.streamable_http import streamable_http_client
    from mcp.shared._httpx_utils import create_mcp_http_client

    http_client = create_mcp_http_client(headers={"Authorization": f"Bearer {token_for(user)}"})
    async with (
        http_client,
        Client(
            streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=http_client)
        ) as client,
    ):
        yield client.session


async def put_bytes(
    uploads: Any, target: dict[str, Any], data: bytes, token: str | None
) -> tuple[int, dict[str, Any]]:
    """Send ``data`` as the target's descriptor says, the way a harness would, with no
    help from the library: a form post for a multipart descriptor, else a raw body."""
    code, body, _ = await put_reply(uploads, target, data, token)
    return code, body


async def put_reply(
    uploads: Any, target: dict[str, Any], data: bytes, token: str | None
) -> tuple[int, dict[str, Any], Any]:
    """``put_bytes``, with the response headers too."""
    upload = target["upload"]
    headers = {"Accept": "application/json", **(upload.get("headers") or {})}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if "multipart" in upload:
        field = upload["multipart"].get("fileField", "file")
        response = await uploads.request(
            upload["method"], upload["url"], headers=headers, files={field: ("report.bin", data)}
        )
    else:
        response = await uploads.request(
            upload["method"], upload["url"], headers=headers, content=data
        )
    try:
        body = response.json()
    except ValueError:
        body = {}
    return response.status_code, body if isinstance(body, dict) else {}, response.headers


def challenge_error(headers: Any) -> str:
    """The ``error`` attribute of a Bearer challenge, or ``none``."""
    found = re.search(r'error="([^"]*)"', headers.get("www-authenticate", ""))
    return found.group(1) if found else "none"


def target_in(result: Any) -> dict[str, Any]:
    meta = getattr(result, "meta", None) or {}
    target: dict[str, Any] = meta[EXT]["targets"]["upload"]
    return target


@scenario
async def headless_flow(src: str) -> dict[str, Any]:
    """A real MCP server process with a tool that asks for a file through
    ``ask_for_upload``, guarded by a bearer token, and the official SDK client acting as
    a harness with no person: call the tool, read the upload target from the
    input_required result's ``_meta``, send the bytes with the same bearer token, retry
    with proof, and get the typed completed record. 50 such flows run at once with the
    other kinds: an early retry before uploading, a proof whose digest is wrong, and
    uploads with no token or another user's token before the right one. Bearer-only
    gateway. The backend's commits are checked against the bytes sent."""
    stack = start_mcp(src, "bearer")
    caps = await get_json(stack.gateway_port, "/_caps")
    if missing := [n for n in ("ask_target", "authenticate") if not caps.get(n)]:
        return unsupported(stack, missing)

    import httpx
    from mcp_types import ElicitResult, InputRequiredResult

    flows = Flows()
    sent: dict[str, str] = {}  # record id -> sha256 hex of the bytes that must commit
    rng = random.Random(29)
    port = stack.gateway_port
    timings: list[float] = []

    def proof(file: dict[str, Any]) -> dict[str, Any]:
        return {EXT: {"file": {"uri": file["uri"], "digest": file["digest"]}}}

    async def start_call(session: Any, data: bytes) -> InputRequiredResult:
        first = await session.call_tool(
            "fetch_report",
            {"size": len(data), "digest": b64_sha256(data)},
            allow_input_required=True,
        )
        assert isinstance(first, InputRequiredResult), f"expected input_required, got {first}"
        return first

    async def retry(
        session: Any, data: bytes, state: str | None, meta: dict[str, Any] | None = None
    ) -> Any:
        return await session.call_tool(
            "fetch_report",
            {"size": len(data), "digest": b64_sha256(data)},
            input_responses={"upload": ElicitResult(action="accept", _meta=meta)},
            request_state=state,
            allow_input_required=True,
        )

    def completed(result: Any, data: bytes) -> dict[str, Any]:
        assert not isinstance(result, InputRequiredResult), "still input_required"
        status = result.structured_content
        assert status["status"] == "completed", status
        file = status["file"]
        assert file["digest"] == {"algorithm": "sha-256", "value": b64_sha256(data)}, file
        assert file["size"] == len(data), file
        return dict(file)

    async def good(i: int, uploads: Any) -> None:
        t0 = time.perf_counter()
        data = rng.randbytes(rng.randint(1024, 256 * 1024))
        async with mcp_session(port, f"good{i}") as session:
            first = await start_call(session, data)
            target = target_in(first)
            assert target["file"]["size"] == len(data)
            assert target["file"]["digest"]["value"] == b64_sha256(data)
            assert target["upload"]["_meta"] == {EXT: {"auth": "bearer"}}
            assert "." not in target["upload"]["url"].rsplit("/", 1)[1]
            code, body = await put_bytes(uploads, target, data, token_for(f"good{i}"))
            assert code == 200, (code, body)
            file = completed(
                await retry(session, data, first.request_state, proof(body["file"])), data
            )
        sent[file["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()
        timings.append(time.perf_counter() - t0)

    async def early(i: int, uploads: Any) -> None:
        data = rng.randbytes(8192)
        async with mcp_session(port, f"early{i}") as session:
            first = await start_call(session, data)
            target = target_in(first)
            again = await retry(session, data, first.request_state)
            assert isinstance(again, InputRequiredResult), f"early retry got {again}"
            assert target_in(again) == target, "asked again for a different upload"
            code, body = await put_bytes(uploads, target, data, token_for(f"early{i}"))
            assert code == 200, (code, body)
            file = completed(await retry(session, data, again.request_state), data)
        sent[file["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()

    async def mismatch(i: int, uploads: Any) -> None:
        data = rng.randbytes(4096)
        async with mcp_session(port, f"liar{i}") as session:
            first = await start_call(session, data)
            target = target_in(first)
            code, body = await put_bytes(uploads, target, data, token_for(f"liar{i}"))
            assert code == 200, (code, body)
            lie = {
                "uri": body["file"]["uri"],
                "digest": {"algorithm": "sha-256", "value": b64_sha256(b"other")},
            }
            result = await retry(session, data, first.request_state, {EXT: {"file": lie}})
        status = result.structured_content
        assert status["status"] == "failed" and status["error"] == "proof_mismatch", status
        assert "file" not in status, status
        sent[body["file"]["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()

    async def wrong_token(i: int, uploads: Any) -> None:
        data = rng.randbytes(4096)
        user = f"owner{i}"
        async with mcp_session(port, user) as session:
            first = await start_call(session, data)
            target = target_in(first)
            for token, expected in ((None, 401), (forged(user), 401), (token_for("mallory"), 403)):
                code, body = await put_bytes(uploads, target, data, token)
                assert code == expected, (token, code, body)
            still = await retry(session, data, first.request_state)
            assert isinstance(still, InputRequiredResult), "a refused upload spent the ticket"
            code, body = await put_bytes(uploads, target, data, token_for(user))
            assert code == 200, (code, body)
            file = completed(
                await retry(session, data, still.request_state, proof(body["file"])), data
            )
        sent[file["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()

    gate = asyncio.Semaphore(50)
    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=100), timeout=60.0) as uploads:

        async def one(kind: str, flow: Callable[[int, Any], Awaitable[None]], i: int) -> None:
            async with gate:
                await flows.run(kind, flow(i, uploads))

        jobs = [one("good", good, i) for i in range(50)]
        jobs += [
            one(kind, flow, i)
            for kind, flow in (
                ("early_retry", early),
                ("proof_mismatch", mismatch),
                ("wrong_token", wrong_token),
            )
            for i in range(10)
        ]
        random.Random(3).shuffle(jobs)
        t0 = time.perf_counter()
        await asyncio.gather(*jobs)
        wall = time.perf_counter() - t0

    await asyncio.sleep(0.5)
    stats = await backend(stack)
    commits: dict[str, Any] = stats["commits"]
    matching = sum(commits.get(rid, {}).get("sha256") == sha for rid, sha in sent.items())
    return finish(
        stack,
        {
            "supported": True,
            "flows": flows.report(),
            "concurrency": 50,
            "wall_s": round(wall, 2),
            "good_flow_p50_ms": round(statistics.median(timings) * 1000, 1) if timings else None,
            "backend_commits": len(commits),
            "expected_commits": len(sent),
            "commits_matching_sent_sha256": matching,
        },
    )


@scenario
async def bearer_resource(src: str) -> dict[str, Any]:
    """Tokens issued for another service (RFC 8707 audience binding). A real MCP server
    process with the SDK's ``validate_token_resource=True``, in ticket-and-bearer and in
    bearer-only mode. Per mode, 50 honest flows (tool call, upload with the caller's
    token) and 50 flows where the caller's ticket is first tried with a token that the
    shared verifier accepts for the same user but reports as issued for another
    resource. Those tickets declare no size or digest, so the token is all that guards
    them. The MCP endpoint refuses that token; the upload route must refuse it too, with
    401 before the ticket is spent, commit none of its bytes, and leave the ticket to
    its owner's own token. Raw counts are reported, so a version that accepts the token
    shows how many it let through.

    The settings also require the scope ``files``, and 50 more flows per mode try the
    caller's ticket first with the caller's own valid token minus that scope, on the
    upload route and on the MCP endpoint. The SDK's MCP endpoint answers 403
    ``insufficient_scope`` (RFC 6750 section 3.1); the upload route must give the same
    status and error code, before the ticket is spent, and commit nothing."""
    result: dict[str, Any] = {}
    for mode in ("ticket_bearer", "bearer"):
        part = await resource_mode(src, mode)
        if part.get("supported") is False:
            return part
        result[mode] = part
    return {"supported": True, **result}


async def resource_mode(src: str, mode: str, n: int = 50) -> dict[str, Any]:
    stack = start_mcp(src, mode, "--validate-resource", "--required-scope", "files")
    caps = await get_json(stack.gateway_port, "/_caps")
    if missing := lacking(caps, "ask_target", "authenticate"):
        return unsupported(stack, missing)

    import httpx
    from mcp_types import InputRequiredResult

    port = stack.gateway_port
    rng = random.Random(37 if mode == "bearer" else 41)
    sent: dict[str, str] = {}  # record id -> sha256 hex of the bytes that must commit
    foreign_bytes: set[str] = set()  # sha256 hex of every body sent with a refused token
    honest: Counter[str] = Counter()
    foreign_http: Counter[str] = Counter()
    foreign_reason: Counter[str] = Counter()
    after_refusal: Counter[str] = Counter()
    owner_after: Counter[str] = Counter()
    mcp_foreign: Counter[str] = Counter()
    scope_upload: Counter[str] = Counter()
    scope_reason: Counter[str] = Counter()
    scope_challenge: Counter[str] = Counter()
    scope_after: Counter[str] = Counter()
    scope_owner_after: Counter[str] = Counter()
    scope_mcp: Counter[str] = Counter()
    scope_same: list[bool] = []
    errors: list[str] = []

    async def ask(session: Any, data: bytes | None, state: str | None = None) -> Any:
        declared = {} if data is None else {"size": len(data), "digest": b64_sha256(data)}
        return await session.call_tool(
            "fetch_report", declared, request_state=state, allow_input_required=True
        )

    def label(code: int, body: dict[str, Any]) -> str:
        return str(body.get("status") or body.get("error") or code)

    async def honest_flow(i: int, uploads: Any) -> None:
        user = f"honest{i}"
        data = rng.randbytes(rng.randint(1024, 64 * 1024))
        async with mcp_session(port, user) as session:
            first = await ask(session, data)
        target = target_in(first)
        code, body = await put_bytes(uploads, target, data, token_for(user))
        honest[label(code, body)] += 1
        if code == 200:
            sent[body["file"]["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()

    async def foreign_flow(i: int, uploads: Any) -> None:
        user = f"victim{i}"
        data = rng.randbytes(4096)
        stolen = rng.randbytes(4096)
        foreign_bytes.add(hashlib.sha256(stolen).hexdigest())
        async with mcp_session(port, user) as session:
            # No declared size or digest, so the token is all that guards the ticket.
            first = await ask(session, None)
            target = target_in(first)
            try:
                code, body = await put_bytes(uploads, target, stolen, token_for(f"{user}@other"))
            except httpx.TransportError:
                code, body = 0, {}
            foreign_http[str(code)] += 1
            foreign_reason[(body.get("details") or {}).get("reason") or label(code, body)] += 1
            # An early retry is answered with the same request while the ticket is
            # unspent, and with something else once it has been used.
            still = await ask(session, None, first.request_state)
            after_refusal["issued" if isinstance(still, InputRequiredResult) else "spent"] += 1
            code, body = await put_bytes(uploads, target, data, token_for(user))
            owner_after[label(code, body)] += 1
            if code == 200:
                sent[body["file"]["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()
        # The same token on the MCP endpoint, for comparison. The SDK client hides the
        # HTTP status of a refusal, so this is a plain JSON-RPC POST.
        response = await uploads.post(
            f"http://127.0.0.1:{port}/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            headers={
                "Authorization": f"Bearer {token_for(f'{user}@other')}",
                "Accept": "application/json, text/event-stream",
            },
        )
        mcp_foreign[str(response.status_code)] += 1

    async def scope_flow(i: int, uploads: Any) -> None:
        user = f"narrow{i}"
        data = rng.randbytes(4096)
        unscoped = rng.randbytes(4096)
        foreign_bytes.add(hashlib.sha256(unscoped).hexdigest())
        narrow = token_for(f"{user}+noscope")
        async with mcp_session(port, user) as session:
            first = await ask(session, None)
            target = target_in(first)
            try:
                code, body, headers = await put_reply(uploads, target, unscoped, narrow)
            except httpx.TransportError:
                code, body, headers = 0, {}, {}
            upload_answer = f"{code} {body.get('error') or label(code, body)}"
            scope_upload[upload_answer] += 1
            scope_reason[(body.get("details") or {}).get("reason") or label(code, body)] += 1
            scope_challenge[challenge_error(headers)] += 1
            still = await ask(session, None, first.request_state)
            scope_after["issued" if isinstance(still, InputRequiredResult) else "spent"] += 1
            code, body = await put_bytes(uploads, target, data, token_for(user))
            scope_owner_after[label(code, body)] += 1
            if code == 200:
                sent[body["file"]["uri"].rsplit("/", 1)[1]] = hashlib.sha256(data).hexdigest()
        response = await uploads.post(
            f"http://127.0.0.1:{port}/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            headers={
                "Authorization": f"Bearer {narrow}",
                "Accept": "application/json, text/event-stream",
            },
        )
        mcp_answer = f"{response.status_code} {challenge_error(response.headers)}"
        scope_mcp[mcp_answer] += 1
        scope_same.append(mcp_answer == upload_answer)

    async def guarded(flow: Awaitable[None]) -> None:
        try:
            await flow
        except Exception as exc:
            if len(errors) < 5:
                errors.append(f"{type(exc).__name__}: {exc}"[:300])

    gate = asyncio.Semaphore(50)
    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=100), timeout=60.0) as uploads:

        async def one(flow: Callable[[int, Any], Awaitable[None]], i: int) -> None:
            async with gate:
                await guarded(flow(i, uploads))

        jobs = [one(flow, i) for flow in (honest_flow, foreign_flow, scope_flow) for i in range(n)]
        random.Random(7).shuffle(jobs)
        t0 = time.perf_counter()
        await asyncio.gather(*jobs)
        wall = time.perf_counter() - t0

    await asyncio.sleep(0.5)
    commits: dict[str, Any] = (await backend(stack))["commits"]
    shas = [c.get("sha256") for c in commits.values()]
    return finish(
        stack,
        {
            "supported": True,
            "upload_route_takes_server_settings": caps.get("upload_route_takes_server_settings"),
            "flows_each": n,
            "wall_s": round(wall, 2),
            "honest_outcomes": dict(honest),
            "wrong_resource_upload_http": dict(foreign_http),
            "wrong_resource_upload_outcome": dict(foreign_reason),
            "ticket_after_wrong_resource": dict(after_refusal),
            "owner_after_wrong_resource": dict(owner_after),
            "mcp_endpoint_with_wrong_resource": dict(mcp_foreign),
            "missing_scope_upload": dict(scope_upload),
            "missing_scope_upload_reason": dict(scope_reason),
            "missing_scope_upload_challenge": dict(scope_challenge),
            "ticket_after_missing_scope": dict(scope_after),
            "owner_after_missing_scope": dict(scope_owner_after),
            "mcp_endpoint_with_missing_scope": dict(scope_mcp),
            "missing_scope_same_answer_as_mcp": sum(scope_same),
            "refused_but_committed": sum(sha in foreign_bytes for sha in shas),
            "backend_commits": len(commits),
            "expected_commits": len(sent),
            "commits_matching_sent_sha256": sum(
                commits.get(rid, {}).get("sha256") == sha for rid, sha in sent.items()
            ),
            "flow_errors": errors,
        },
    )


def authorize_models() -> tuple[Any, Any, Any]:
    """``files/authorizeUpload`` as the harness's own wire models, so the harness does
    not use the library's client to test the library's server."""
    from typing import Literal

    from mcp_types import Request, RequestParams, Result

    class Params(RequestParams):
        name: str | None = None
        size: int | None = None
        digest: dict[str, str] | None = None

    class AuthorizeRequest(Request[Params, Literal["files/authorizeUpload"]]):
        method: Literal["files/authorizeUpload"] = "files/authorizeUpload"

    class AuthorizeResult(Result):
        file: dict[str, Any]
        upload: dict[str, Any]

    return Params, AuthorizeRequest, AuthorizeResult


@scenario
async def destination_choice(src: str) -> dict[str, Any]:
    """``files/authorizeUpload`` with a destination named in ``_meta``, against a real MCP
    server process whose extension offers ``archive`` besides the default ``files``,
    with ``internal`` registered but not offered. At once: 20 flows naming no
    destination, 20 naming ``archive``, 10 naming ``internal`` and 5 naming a URL. The
    first two must land where they asked (the backend key says which destination), the
    rest must be refused with -32602 ``destinationNotAllowed`` and mint nothing."""
    stack = start_mcp(src, "bearer")
    caps = await get_json(stack.gateway_port, "/_caps")
    if missing := [n for n in ("destinations", "authenticate") if not caps.get(n)]:
        return unsupported(stack, missing)

    import httpx
    from mcp.shared.exceptions import MCPError

    Params, AuthorizeRequest, AuthorizeResult = authorize_models()
    flows = Flows()
    landed: dict[str, tuple[str, str]] = {}  # record id -> (expected backend key, sha256)
    port = stack.gateway_port
    rng = random.Random(31)

    async def authorize(session: Any, data: bytes, destination: str | None) -> Any:
        meta = None if destination is None else {EXT: {"destination": destination}}
        params = Params(
            name="d.bin",
            size=len(data),
            digest={"algorithm": "sha-256", "value": b64_sha256(data)},
            _meta=meta,
        )
        return await session.send_request(AuthorizeRequest(params=params), AuthorizeResult)

    async def chooses(i: int, uploads: Any, destination: str | None) -> None:
        data = rng.randbytes(rng.randint(1, 64 * 1024))
        user = f"chooser{destination}{i}"
        async with mcp_session(port, user) as session:
            authorized = await authorize(session, data, destination)
        code, body = await put_bytes(uploads, authorized.model_dump(), data, token_for(user))
        assert code == 200, (code, body)
        record_id = authorized.file["uri"].rsplit("/", 1)[1]
        key = record_id if destination is None else f"{destination}-{record_id}"
        landed[record_id] = (key, hashlib.sha256(data).hexdigest())

    async def refused(i: int, uploads: Any, destination: str) -> None:
        data = rng.randbytes(1024)
        async with mcp_session(port, f"refused{i}") as session:
            try:
                await authorize(session, data, destination)
            except MCPError as exc:
                assert exc.code == -32602, exc.code
                assert exc.data == {
                    "reason": "destinationNotAllowed",
                    "allowed": ["files", "archive"],
                }, exc.data
            else:
                raise AssertionError(f"{destination!r} was authorized")

    gate = asyncio.Semaphore(50)
    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=100), timeout=60.0) as uploads:

        async def one(kind: str, flow: Awaitable[None]) -> None:
            async with gate:
                await flows.run(kind, flow)

        jobs = [one("default", chooses(i, uploads, None)) for i in range(20)]
        jobs += [one("archive", chooses(i, uploads, "archive")) for i in range(20)]
        jobs += [one("not_offered", refused(i, uploads, "internal")) for i in range(10)]
        jobs += [one("url", refused(i, uploads, "http://127.0.0.1:9/steal")) for i in range(5)]
        random.Random(5).shuffle(jobs)
        await asyncio.gather(*jobs)

    await asyncio.sleep(0.5)
    commits: dict[str, Any] = (await backend(stack))["commits"]
    wrong_place = sum(commits.get(key, {}).get("sha256") != sha for key, sha in landed.values())
    return finish(
        stack,
        {
            "supported": True,
            "flows": flows.report(),
            "backend_commits": len(commits),
            "expected_commits": len(landed),
            "landed_elsewhere_or_wrong_bytes": wrong_place,
            "commits_to_destinations_not_offered": sum(
                not (k.startswith("up_") or k.startswith("archive-up_")) for k in commits
            ),
        },
    )


# ----- faults between the gateway and what it depends on --------------------------------


class RedisProxy:
    """Sits between the gateway and Redis. ``lose`` is the share of script calls whose
    reply it throws away, after Redis ran the script, before dropping the connection.
    ``down`` drops every connection and refuses new ones, as a restart does."""

    def __init__(self, lose: float = 0.0) -> None:
        self.lose = lose
        self.lost = 0
        self.refused = 0
        self._down = False
        self._rng = random.Random(41)
        self._open: set[asyncio.StreamWriter] = set()
        self._server: asyncio.Server | None = None

    async def __aenter__(self) -> RedisProxy:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.close()
        self.down()

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/{urlsplit(REDIS_URL).path.lstrip('/') or 0}"

    def down(self) -> None:
        self._down = True
        for writer in list(self._open):
            writer.transport.abort()

    def up(self) -> None:
        self._down = False

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._down:
            self.refused += 1
            writer.transport.abort()
            return
        real = urlsplit(REDIS_URL)
        up_reader, up_writer = await asyncio.open_connection(real.hostname, real.port)
        self._open |= {writer, up_writer}
        script = False

        async def requests() -> None:
            nonlocal script
            while data := await reader.read(1 << 16):
                script = b"EVALSHA" in data
                up_writer.write(data)

        async def replies() -> None:
            while data := await up_reader.read(1 << 16):
                if script and self._rng.random() < self.lose:
                    self.lost += 1
                    return
                writer.write(data)

        both = [asyncio.create_task(requests()), asyncio.create_task(replies())]
        try:
            await asyncio.wait(both, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in both:
                task.cancel()
            await asyncio.gather(*both, return_exceptions=True)
            for side in (writer, up_writer):
                self._open.discard(side)
                side.transport.abort()


@scenario
async def redis_outage(src: str) -> dict[str, Any]:
    """Redis goes away for 5 s just as 50 uploads end. The backend has every file by then,
    so an upload that isn't recorded is one the backend stored and no tool can see. The
    pool has no retries of its own, so this is what the gateway does by itself."""
    prefix = redis_prefix("outage")
    async with RedisProxy() as proxy:
        args = {**redis_args(prefix), "redis_url": proxy.url}
        stack = start(src, hook=True, **args)
        tickets = [await issue(stack) for _ in range(50)]
        end = asyncio.Event()

        def body(i: int) -> Body:
            async def gen() -> AsyncIterator[bytes]:
                yield part_head() + random.Random(i).randbytes(4096)
                await end.wait()
                yield TAIL

            return gen

        uploads = [asyncio.create_task(send(stack, t, body(i))) for i, t in enumerate(tickets)]
        for _ in range(100):
            states = [(await status_of(stack, t["id"])).get("status") for t in tickets]
            if set(states) == {"redeemed"}:
                break
            await asyncio.sleep(0.1)
        proxy.down()
        end.set()
        await asyncio.sleep(5)
        proxy.up()
        replies = await asyncio.gather(*uploads)
        await asyncio.sleep(0.5)
        after = [await status_of(stack, t["id"]) for t in tickets]
        commits = (await backend(stack))["commits"]
        hooks = await get_json(stack.gateway_port, "/_hooks")
        result = finish(
            stack,
            {
                "redeemed_before_outage": states.count("redeemed"),
                "connections_refused": proxy.refused,
                "upload_outcomes": outcomes(list(replies)),
                "status_after": dict(Counter(s.get("status") for s in after)),
                "backend_commits": len(commits),
                "stored_but_not_recorded": sum(
                    t["id"] in commits and s.get("status") != "completed"
                    for t, s in zip(tickets, after, strict=True)
                ),
                "hook_counts": hooks.get("counts"),
                "slowest_reply_s": round(max(r.elapsed for r in replies), 1),
            },
        )
    redis_cleanup(prefix)
    return result


@scenario
async def redis_lost_replies(src: str) -> dict[str, Any]:
    """200 uploads, each then claimed by its one caller, while one in ten Redis scripts runs
    but loses its reply. The client sends such a script again. Nobody else is after these
    tickets or files, so nobody may be refused, and a second claim must still lose."""
    prefix = redis_prefix("lost")
    async with RedisProxy(lose=0.1) as proxy:
        args = {**redis_args(prefix), "redis_url": proxy.url, "redis_pool": "retrying"}
        stack = start(src, **args)
        gate = asyncio.Semaphore(32)

        async def one(i: int) -> tuple[str, Reply, dict[str, Any], dict[str, Any]]:
            async with gate:
                ticket = await issue(stack)
                reply = await send(stack, ticket, file_body(4096, seed=i)[0])
                first = await claim(stack, ticket["id"])
                return ticket["id"], reply, first, await claim(stack, ticket["id"])

        runs = await asyncio.gather(*(one(i) for i in range(200)))
        commits = (await backend(stack))["commits"]
        result = finish(
            stack,
            {
                "replies_lost": proxy.lost,
                "upload_outcomes": outcomes([reply for _, reply, _, _ in runs]),
                "sole_uploader_refused": sum(r.status != 200 for _, r, _, _ in runs),
                "first_claims": dict(
                    Counter(
                        "claimed" if c.get("claimed") else str(c.get("refused"))
                        for *_, c, _ in runs
                    )
                ),
                "sole_claimer_refused": sum(
                    i in commits and not c.get("claimed") for i, _, c, _ in runs
                ),
                "second_claim_wins": sum(bool(c.get("claimed")) for *_, c in runs),
            },
        )
    redis_cleanup(prefix)
    return result


@scenario
async def expired_tickets_fill_store(src: str) -> dict[str, Any]:
    """One user takes every record a store may hold and uses none. A second after those
    tickets expire, 50 others ask for one and upload."""
    result: dict[str, Any] = {}
    gate = asyncio.Semaphore(32)
    for store in ("memory", "sqlite"):
        stack = start(src, store=store, max_records=500)

        async def take(stack: Stack = stack) -> dict[str, Any]:
            async with gate:
                return await issue(stack, ttl=4)

        taken = await asyncio.gather(*(take() for _ in range(500)))
        full = await issue(stack)
        await asyncio.sleep(5)
        tickets = [await issue(stack) for _ in range(50)]
        usable = [t for t in tickets if "path" in t]
        replies = await asyncio.gather(
            *(send(stack, t, file_body(4096, seed=i)[0]) for i, t in enumerate(usable))
        )
        result[store] = finish(
            stack,
            {
                "taken": sum("path" in t for t in taken),
                "refused_while_the_tickets_were_live": full.get("refused"),
                "refused_after_they_expired": len(tickets) - len(usable),
                "upload_outcomes": outcomes(list(replies)),
            },
        )
    return result


@scenario
async def greedy_user(src: str) -> dict[str, Any]:
    """One user against 20 others, on each store. First the greedy one asks for 400 tickets
    at once in a store that holds 300, through two gateway processes unless the store is in
    memory. Then, on a fresh gateway that runs 24 uploads at once, it sends as many slow
    uploads as it can get tickets for. What is left for the others each time?"""
    limits = {"max_in_flight": 24, "max_in_flight_per_owner": 4, "max_open_per_owner": 10}
    prefix = redis_prefix("greedy")
    folder = tempfile.mkdtemp()

    def options(store: str, part: str) -> dict[str, Any]:
        if store == "redis":
            return {**redis_args(f"{prefix}:{part}"), **limits}
        db = os.path.join(folder, f"{part}.db") if store == "sqlite" else None
        return {"store": store, "db": db, "max_records": 300, **limits}

    async def slow() -> AsyncIterator[bytes]:  # but fast enough that nothing cuts it off
        yield part_head()
        for _ in range(8):
            yield b"x" * 32 * 1024
            await asyncio.sleep(0.5)
        yield TAIL

    async def ask_all(stacks: list[Stack], owners: list[str]) -> list[dict[str, Any]]:
        gate = asyncio.Semaphore(64)

        async def ask(i: int, owner: str) -> dict[str, Any]:
            async with gate:
                return await issue_rc(stacks[i % len(stacks)], owner=owner)

        return list(await asyncio.gather(*(ask(i, owner) for i, owner in enumerate(owners))))

    others = [f"user{i}" for i in range(20)]

    async def tickets(store: str) -> dict[str, Any]:
        a = start(src, **options(store, "tickets"))
        stacks = [a] if store == "memory" else [a, replica(src, a, **options(store, "tickets"))]
        greedy = await ask_all(stacks, ["greedy"] * 400)
        honest = await ask_all(stacks, others)
        for extra in stacks[1:]:
            stop(extra)
        return finish(
            a,
            {
                "greedy_given": sum("path" in t for t in greedy),
                "greedy_refused": dict(Counter(t["refused"] for t in greedy if "path" not in t)),
                "others_given": sum("path" in t for t in honest),
            },
        )

    async def uploads(store: str) -> dict[str, Any]:
        stack = start(src, **options(store, "uploads"))
        honest = await ask_all([stack], others)
        greedy = [t for t in await ask_all([stack], ["greedy"] * 40) if "path" in t]
        attack = [asyncio.create_task(send_rc(stack, t, slow)) for t in greedy]
        await asyncio.sleep(1)
        replies = await asyncio.gather(
            *(send_rc(stack, t, file_body(65536, seed=i)[0]) for i, t in enumerate(honest))
        )
        attacked = await asyncio.gather(*attack)
        # A refusal must leave the ticket usable, and an upload that ended must free its slot.
        left = [t for t, r in zip(greedy, attacked, strict=True) if r.status in (429, 503)]
        again = [await send_rc(stack, t, file_body(4096)[0]) for t in left]
        return finish(
            stack,
            {
                "greedy": outcomes(attacked),
                "others": outcomes(list(replies)),
                "greedy_refused_then_retried": outcomes(again),
                "greedy_asks_again": "path" in (await ask_all([stack], ["greedy"]))[0],
            },
        )

    result: dict[str, Any] = {}
    stores = ["memory", "sqlite"]
    if redis_reachable():
        stores.append("redis")
    else:
        result["redis"] = {"skipped": f"nothing listens at {REDIS_URL}"}
    try:
        parts = [f(store) for store in stores for f in (tickets, uploads)]
        done = await asyncio.gather(*parts)
    finally:
        if "redis" in stores:
            redis_cleanup(prefix)
    for i, store in enumerate(stores):
        result[store] = {"tickets": done[2 * i], "uploads": done[2 * i + 1]}
    return result


@scenario
async def stuck_sink(src: str) -> dict[str, Any]:
    """Four 8 MiB uploads fill the cap of 4 and their sink hangs after one chunk. The
    destination's timeout is 2 s and upload_timeout 20 s. How long until someone else can
    upload?"""
    stack = start(src, sink="memory", max_in_flight=4, dest_timeout=2, upload_timeout=20)
    data = bytes(8 * MB)
    tickets = [await issue(stack) for _ in range(4)]
    stuck = [asyncio.create_task(send(stack, t, named_body(data, "stuck.bin"))) for t in tickets]
    await asyncio.sleep(0.5)
    began = time.monotonic()
    ticket = await issue(stack)
    while True:
        reply = await send(stack, ticket, file_body(MB)[0])
        if reply.status not in (0, 503) or time.monotonic() - began > 40:
            break
        await asyncio.sleep(0.25)
    waited = time.monotonic() - began
    await asyncio.gather(*stuck)
    # From the records: a client still sending when it is refused may lose the answer.
    ended = [await status_of(stack, t["id"]) for t in tickets]
    return finish(
        stack,
        {
            "stuck_outcomes": dict(Counter(str(s.get("error") or s["status"]) for s in ended)),
            "honest_outcome": outcomes([reply]),
            "honest_waited_s": round(waited, 1),
        },
    )


@scenario
async def long_filenames(src: str) -> dict[str, Any]:
    """20 files whose names are 255 bytes, the longest the gateway lets through, into the
    filesystem sink under its default name, which adds the record id."""
    directory = tempfile.mkdtemp()
    stack = start(src, sink="filesystem", sink_dir=directory, sink_template="{id}-{filename}")
    tickets = [await issue(stack) for _ in range(20)]
    name = "n" * 251 + ".pdf"
    replies = await asyncio.gather(*(send(stack, t, named_body(b"hello", name)) for t in tickets))
    stored = os.listdir(directory)
    return finish(
        stack,
        {
            "upload_outcomes": outcomes(list(replies)),
            "files_named_after_their_record": sum(
                any(f.startswith(t["id"]) and f.endswith(".pdf") for f in stored) for t in tickets
            ),
            "longest_stored_name": max((len(f.encode()) for f in stored), default=0),
        },
    )


@scenario
async def shutdown_mid_upload(src: str) -> dict[str, Any]:
    """The gateway gets SIGTERM with uploads in progress, one or 20 of them, to a backend or
    a sink, and stops waiting for them after a second. What does the next process, on the
    same SQLite file, say about them?"""
    shapes = [(sink, n) for sink in (None, "memory") for n in (1, 20)]
    results = [await _shutdown_mid_upload(src, sink, n) for sink, n in shapes]
    return {f"{sink or 'backend'}_{n}": r for (sink, n), r in zip(shapes, results, strict=True)}


async def _shutdown_mid_upload(src: str, sink: str | None, n: int) -> dict[str, Any]:
    db = os.path.join(tempfile.mkdtemp(), "tickets.db")
    options = {"sink": sink} if sink else {}
    first = start(src, store="sqlite", db=db, graceful_timeout=1, **options)

    async def slow() -> AsyncIterator[bytes]:
        yield part_head("slow.bin")
        for _ in range(60):
            yield b"s" * (128 * 1024)
            await asyncio.sleep(0.5)
        yield TAIL

    tickets = [await issue(first) for _ in range(n)]
    uploads = [asyncio.create_task(send(first, t, slow, timeout=60)) for t in tickets]
    await asyncio.sleep(1)
    before = [(await status_of(first, t["id"])).get("status") for t in tickets]
    first.gateway.terminate()
    code = await asyncio.to_thread(first.gateway.wait, 20)
    await asyncio.gather(*uploads)
    second = replica(src, first, store="sqlite", db=db)
    after = [await status_of(second, t["id"]) for t in tickets]
    commits = (await backend(second))["commits"]
    finish(first, {})
    return finish(
        second,
        {
            "exit_code": code,
            "status_before": dict(Counter(before)),
            "status_after_restart": dict(
                Counter(s.get("error") or str(s.get("status")) for s in after)
            ),
            "still_redeemed_after_shutdown": sum(s.get("status") == "redeemed" for s in after),
            "backend_commits": len(commits),
        },
    )


# ----- main -----------------------------------------------------------------------------


async def main() -> None:
    global OLD_SRC, REDIS_URL
    parser = argparse.ArgumentParser()
    parser.add_argument("--src", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--only", default="")
    parser.add_argument("--old-src", default=None, help="older tree, for sqlite_migration")
    parser.add_argument("--label", default=None, help="name this run instead of __version__")
    parser.add_argument("--redis-url", default=REDIS_URL, help="a real Redis, for redis_*")
    args = parser.parse_args()
    src = str(Path(args.src).resolve())
    OLD_SRC = str(Path(args.old_src).resolve()) if args.old_src else None
    REDIS_URL = args.redis_url
    version = subprocess.run(
        [
            sys.executable,
            "-c",
            "import mcp_upload as m;"
            "print(m.__version__ + ('+claim' if hasattr(m, 'ClaimRefused') else ''))",
        ],
        env={**os.environ, "PYTHONPATH": src},
        capture_output=True,
        text=True,
    ).stdout.strip()
    if args.label:
        version = f"{args.label} ({version})"
    names = [n for n in args.only.split(",") if n] or list(SCENARIOS)
    results: dict[str, Any] = {"version": version, "src": src, "old_src": OLD_SRC, "scenarios": {}}
    for name in names:
        print(f"[{version}] {name} ...", flush=True)
        t = time.perf_counter()
        try:
            result = await SCENARIOS[name](src)
        except Exception as exc:
            result = {"harness_error": repr(exc)}
        if CONNECT_RETRIES["total"]:
            result["connect_retries"] = CONNECT_RETRIES["total"]
            CONNECT_RETRIES.clear()
        result["scenario_wall_s"] = round(time.perf_counter() - t, 1)
        results["scenarios"][name] = result
        print(f"    {json.dumps(result)}", flush=True)
        Path(args.out).write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
