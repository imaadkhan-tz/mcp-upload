"""The browser page: a plain form, enhanced by one nonce'd script.

The policy must allow exactly that script and nothing else, and the form must still
work as a plain POST for a browser with scripts off.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from starlette.applications import Starlette

from mcp_upload import (
    ERROR_STATUS,
    Constraints,
    Destination,
    MemoryStore,
    Outcome,
    Registry,
    Status,
    UploadGateway,
    page,
)
from mcp_upload.tickets import hash_secret
from tests.conftest import multipart


def policy(response: httpx.Response) -> dict[str, str]:
    directives = response.headers["content-security-policy"].split(";")
    return {d.strip().split(" ", 1)[0]: d.strip().partition(" ")[2] for d in directives}


async def test_form_carries_a_script_with_the_policy_nonce(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await gateway.issue("files")
    first = await client.get(issued.upload_url)
    second = await client.get(issued.upload_url)
    nonces = []
    for response in (first, second):
        scripts = re.findall(r'<script nonce="([^"]+)">', response.text)
        assert len(scripts) == 1
        assert response.text.count("<script") == 1
        rules = policy(response)
        assert rules["script-src"] == f"'nonce-{scripts[0]}'"
        assert rules["default-src"] == "'none'"
        assert rules["connect-src"] == "'self'"
        assert rules["form-action"] == "'self'"
        assert rules["style-src"] == "'unsafe-inline'"
        assert "unsafe-eval" not in response.headers["content-security-policy"]
        nonces.append(scripts[0])
    assert nonces[0] != nonces[1]
    assert len(nonces[0]) >= 22


async def test_form_has_no_inline_handlers_or_external_resources(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await gateway.issue("files")
    html = (await client.get(issued.upload_url)).text
    assert not re.search(r"\son[a-z]+\s*=", html)
    assert "src=" not in html
    assert "http:" not in html and "https:" not in html
    assert "innerHTML" not in html


async def test_form_still_posts_without_scripts(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await gateway.issue("files")
    html = (await client.get(issued.upload_url)).text
    form = re.search(r"<form[^>]*>", html)
    assert form is not None
    assert 'method="post"' in form.group(0)
    assert f'action="{httpx.URL(issued.upload_url).path}"' in form.group(0)
    assert 'enctype="multipart/form-data"' in form.group(0)
    assert re.search(r'<input type="file" name="file" required>', html)
    # What a browser with scripts off sends: the form body, asking for HTML.
    body, content_type = multipart([("file", "a.txt", b"hi", "text/plain")])
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": content_type, "Accept": "text/html"},
    )
    assert response.status_code == 200
    assert "Upload complete" in response.text
    assert "You can close this page and go back to the app that gave you the link." in response.text


async def test_what_the_script_sends_gets_json(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    # The script posts the same form body with Accept: application/json.
    issued = await gateway.issue("files")
    body, content_type = multipart([("file", "a.txt", b"hi", "text/plain")])
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": content_type, "Accept": "application/json"},
    )
    assert response.json()["status"] == "completed"


async def test_other_pages_have_no_script_and_the_strict_policy(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    assert "<script" not in page.message("t", "x")
    assert "<script" not in page.result("t", [("a", "b")])
    unknown = await client.get("/upload/nope")
    assert "<script" not in unknown.text
    assert "script-src" not in unknown.headers["content-security-policy"]
    assert "connect-src" not in unknown.headers["content-security-policy"]


def test_form_without_a_nonce_has_no_script() -> None:
    html = page.form(action="/u/x", field_name="file", accept=(), max_size=None, expires_at="t")
    assert "<script" not in html


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_script_is_valid_javascript(tmp_path: Path) -> None:
    target = tmp_path / "page.js"
    target.write_text(page._SCRIPT)
    result = subprocess.run(["node", "--check", str(target)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


async def test_form_posts_to_the_public_path_behind_a_path_prefix() -> None:
    # A proxy serves the app under /tools and strips it, so the path the app sees is
    # not the one the browser has to post to.
    gateway = UploadGateway(
        base_url="https://mcp.example.com/tools",
        registry=Registry(Destination(name="files", url="http://backend.test/{id}")),
        store=MemoryStore(),
    )
    issued = await gateway.issue("files")
    app = Starlette(routes=gateway.routes())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as inside:
        html = (await inside.get(f"http://app.internal/upload/{issued.secret}")).text
    assert f'action="/tools/upload/{issued.secret}"' in html
    await gateway.aclose()


async def _used(gateway: UploadGateway, secret: str, record_id: str, end: Outcome | None) -> None:
    now = datetime.now(UTC)
    await gateway._store.redeem(hash_secret(secret), now)
    if end is not None:
        status = Status.FAILED if end.error else Status.COMPLETED
        await gateway._store.finish(record_id, status, end, now)


DONE = Outcome(size=5, filename="secret-plan.pdf", media_type="application/pdf", sha256="0" * 64)


@pytest.mark.parametrize(
    ("end", "state", "text"),
    [
        (
            None,
            {"status": "redeemed"},
            "This link has been used. The server has no result for the upload yet.",
        ),
        (DONE, {"status": "completed"}, "This link has been used, and the file arrived."),
        (
            Outcome(
                error="size_mismatch",
                size=5,
                filename="secret-plan.pdf",
                details={"expected": 5, "actual": 7},
            ),
            {"status": "failed", "error": "size_mismatch"},
            "This link has been used, but the upload failed. This isn't the file that was "
            "asked for. (size_mismatch) Ask for a new link.",
        ),
    ],
)
async def test_a_used_link_says_how_the_upload_ended_and_nothing_about_the_file(
    client: httpx.AsyncClient,
    gateway: UploadGateway,
    end: Outcome | None,
    state: dict[str, str],
    text: str,
) -> None:
    # The page asks for this when an answer got lost, for example because a proxy gave up
    # waiting. A ticket must not become a way to read anything back.
    issued = await gateway.issue("files")
    ask = {"Accept": "application/json"}
    assert (await client.get(issued.upload_url, headers=ask)).json() == {"status": "issued"}
    await _used(gateway, issued.secret, issued.record.id, end)
    response = await client.get(issued.upload_url, headers=ask)
    assert response.json() == state
    assert response.headers["cache-control"] == "no-store"
    shown = await client.get(issued.upload_url)
    assert shown.status_code == 410
    assert shown.text == page.message("Link already used", text)
    if end is DONE:  # taken by the tool, which is nothing to the person who sent it
        await gateway.claim(issued.record.id)
        assert (await client.get(issued.upload_url, headers=ask)).json() == state
        assert (await client.get(issued.upload_url)).text == shown.text


async def test_the_state_of_a_link_that_never_worked_or_no_longer_does(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    ask = {"Accept": "application/json"}
    unknown = await client.get("/upload/nope", headers=ask)
    assert (unknown.status_code, unknown.json()) == (404, {"status": "unknown"})
    issued = await gateway.issue("files", ttl=timedelta(microseconds=1))
    assert (await client.get(issued.upload_url, headers=ask)).json() == {"status": "expired"}
    shown = await client.get(issued.upload_url)
    assert shown.status_code == 410
    assert shown.text == page.message("Link expired", "Ask for a new upload link.")


async def test_an_error_page_explains_itself_and_keeps_the_code(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await gateway.issue("files", max_size=1)
    body, content_type = multipart([("file", "a.txt", b"hi", "text/plain")])
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": content_type, "Accept": "text/html"},
    )
    assert response.status_code == 413
    assert "The file is larger than this link allows." in response.text
    assert "too_large" in response.text


def test_every_explanation_is_for_a_code_that_exists() -> None:
    known = set(ERROR_STATUS) | {"abandoned", "connection", "HTTP 413"}
    assert set(page.EXPLAIN) <= known


def test_the_form_tells_the_script_its_size_limit() -> None:
    def form(max_size: int | None) -> str:
        return page.form(
            action="/u/x", field_name="file", accept=(), max_size=max_size, expires_at="t"
        )

    assert 'data-max-size="1000"' in form(1000)
    assert "data-max-size" not in form(None)


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_the_script_accepts_the_types_the_server_does() -> None:
    # The page refuses a file before sending it, by a copy of the server's rule.
    rule = re.search(r"  function accepted\(type\) \{.*?\n  \}\n", page._SCRIPT, re.DOTALL)
    assert rule is not None
    lists = [(), ("image/*",), ("application/pdf",), ("*/*",), ("Text/CSV", "image/*"), ("image",)]
    types = ["", "image/png", "IMAGE/PNG", "application/pdf", "text/csv", "text/csv; charset=x"]
    types += ["imagex/png", "image", "application/octet-stream", "application/pdfx"]
    cases = [[",".join(accept), given] for accept in lists for given in types]
    program = (
        f"const cases = {json.dumps(cases)}; let input; {rule.group(0)}"
        "console.log(JSON.stringify(cases.map(([accept, type]) => "
        "{ input = {accept}; return accepted(type); })))"
    )
    ran = subprocess.run(["node", "-e", program], capture_output=True, text=True, check=True)
    # A browser declares application/octet-stream for a file whose type it doesn't know.
    server = [
        Constraints(accept=accept).allows(given or "application/octet-stream")
        for accept in lists
        for given in types
    ]
    assert json.loads(ran.stdout) == server
    assert True in server and False in server
