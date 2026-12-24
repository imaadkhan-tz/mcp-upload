"""The upload endpoint, request by request.

Most of these encode one rule: nothing that can be judged from the headers may cost
the ticket, and nothing that fails validation may reach the backend as a committed
upload.
"""

from __future__ import annotations

import base64
import hashlib
import inspect
import logging
import unicodedata
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any, Literal

import httpx
import pytest
from starlette.applications import Starlette

from mcp_upload import (
    ANY_OWNER,
    ClaimRefused,
    Destination,
    FileReferenceError,
    IncomingFile,
    Issued,
    MemoryStore,
    Record,
    Registry,
    Status,
    UnknownDestination,
    UploadGateway,
    resolve_file,
)
from mcp_upload.multipart import parse_content_type, sanitize_filename
from mcp_upload.telemetry import Telemetry
from tests.conftest import BASE_URL, Upstream, multipart

FILE = ("file", "a.txt", b"hello", "text/plain")
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


async def issue(gateway: UploadGateway, destination: str = "files", **kw: object) -> Issued:
    return await gateway.issue(destination, **kw)  # type: ignore[arg-type]


async def post(
    client: httpx.AsyncClient,
    url: str,
    parts: list[tuple[str, str | None, bytes, str | None]],
    *,
    content_type: str | None = None,
    boundary: str | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    body, default_type = multipart(parts, boundary)
    sent = {"Content-Type": content_type or default_type, **(headers or {})}
    return await client.post(url, content=body, headers=sent)


# ----- the happy path -------------------------------------------------------------------


async def test_upload_streams_to_the_destination_and_records_the_outcome(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    data = b"hello upload" * 10
    response = await post(client, issued.upload_url, [("file", "report.txt", data, "text/plain")])

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "completed"
    assert body["id"] == issued.record.id
    assert body["file"]["name"] == "report.txt"
    assert body["file"]["mimeType"] == "text/plain"
    assert body["file"]["size"] == len(data)
    assert body["file"]["digest"] == {
        "algorithm": "sha-256",
        "value": base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode(),
    }
    assert body["file"]["uri"] == f"mcp-file://test/{issued.record.id}"

    assert len(upstream.requests) == 1
    sent = upstream.requests[0]
    assert sent.method == "PUT"
    assert str(sent.url) == "http://backend.test/files/report.txt"
    assert sent.headers["content-type"] == "text/plain"
    assert upstream.bodies[0] == data

    status = await gateway.status(issued.record.id)
    assert status["status"] == "completed"
    assert status["file"]["size"] == len(data)


async def test_multipart_destination_reencodes_the_file(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, "images")
    response = await post(client, issued.upload_url, [("file", "a.png", PNG, "image/png")])
    assert response.status_code == 200, response.text

    sent = upstream.requests[0]
    assert sent.method == "POST"
    assert str(sent.url) == f"http://backend.test/images/{issued.record.id}"
    media_type, params = parse_content_type(sent.headers["content-type"])
    assert media_type == "multipart/form-data"
    boundary = params["boundary"].encode()
    body = upstream.bodies[0]
    assert body.startswith(b"--" + boundary + b"\r\n")
    assert b'name="upload"; filename="a.png"' in body
    assert b"Content-Type: image/png" in body
    assert PNG in body
    assert body.endswith(b"\r\n--" + boundary + b"--\r\n")


async def test_describe_matches_the_transfer_descriptor_shape(gateway: UploadGateway) -> None:
    issued = await issue(gateway)
    described = gateway.describe(issued)
    assert described["status"] == "awaiting_upload"
    assert described["id"] == issued.record.id
    assert described["file"] == {"uri": f"mcp-file://test/{issued.record.id}"}
    upload = described["upload"]
    assert upload["method"] == "POST"
    assert upload["transport"] == "http"
    assert upload["url"] == issued.upload_url
    assert upload["multipart"] == {"fileField": "file"}
    assert upload["expiresAt"].endswith("Z")
    assert issued.secret in issued.upload_url
    assert issued.secret not in repr(issued.record)


async def test_status_of_unknown_id(gateway: UploadGateway) -> None:
    assert await gateway.status("nope") == {"id": "nope", "status": "unknown"}


# ----- ordering: header-only failures never spend the ticket -------------------------


async def test_urlencoded_post_does_not_burn_the_ticket(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    bogus = await client.post(issued.upload_url, data={"file": "not a file"})
    assert bogus.status_code == 415
    assert bogus.json()["error"] == "not_multipart"
    assert upstream.requests == []
    assert (await gateway.status(issued.record.id))["status"] == "issued"

    real = await post(client, issued.upload_url, [("file", "a.txt", b"x", "text/plain")])
    assert real.status_code == 200, real.text


@pytest.mark.parametrize(
    ("content_type", "expected"),
    [
        ("application/json", "not_multipart"),
        ("multipart/mixed; boundary=abc", "not_multipart"),
        ("multipart/related; boundary=abc", "not_multipart"),
        ("multipart/form-data-evil; boundary=abc", "not_multipart"),
        ("multipart/form-data", "missing_boundary"),
        ("", "not_multipart"),
    ],
)
async def test_non_file_content_types_are_rejected_before_redemption(
    client: httpx.AsyncClient, gateway: UploadGateway, content_type: str, expected: str
) -> None:
    issued = await issue(gateway)
    response = await client.post(
        issued.upload_url, content=b"{}", headers={"Content-Type": content_type}
    )
    assert response.json()["error"] == expected
    assert (await gateway.status(issued.record.id))["status"] == "issued"


async def test_uppercase_content_type_is_accepted(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await issue(gateway)
    response = await post(
        client,
        issued.upload_url,
        [("file", "a.txt", b"x", "text/plain")],
        boundary="XYZ",
        content_type=" MULTIPART/FORM-DATA ; boundary=XYZ",
    )
    assert response.status_code == 200, response.text


async def test_declared_length_far_over_the_limit_is_rejected_early(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await issue(gateway)
    body, content_type = multipart([("file", "a.txt", b"x", None)])
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": content_type, "Content-Length": str(10_000_000)},
    )
    assert response.status_code == 413
    assert (await gateway.status(issued.record.id))["status"] == "issued"


# ----- single use -----------------------------------------------------------------------


async def test_replay_is_refused_and_nothing_reaches_the_backend_twice(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    first = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    assert first.status_code == 200
    second = await post(client, issued.upload_url, [("file", "a.txt", b"y", None)])
    assert second.status_code == 410
    assert second.json()["error"] == "ticket_used"
    assert len(upstream.requests) == 1


async def test_unknown_ticket(client: httpx.AsyncClient) -> None:
    response = await post(client, "/upload/not-a-ticket", [("file", "a.txt", b"x", None)])
    assert response.status_code == 404
    assert response.json() == {"status": "failed", "error": "unknown_ticket"}


async def test_expired_ticket(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, ttl=timedelta(seconds=1))
    later = issued.record.expires_at
    gateway._clock = lambda: later  # the moment of expiry, which is already too late
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    assert response.status_code == 410
    assert response.json()["error"] == "ticket_expired"
    assert upstream.requests == []
    assert (await gateway.status(issued.record.id))["status"] == "expired"


# ----- the multipart body itself --------------------------------------------------------


async def test_duplicate_file_parts_are_refused_and_not_committed(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    response = await post(
        client,
        issued.upload_url,
        [("file", "clean.txt", b"CLEAN", None), ("file", "evil.txt", b"EVIL", None)],
    )
    assert response.status_code == 400
    assert response.json()["error"] == "duplicate_file"
    # The first part streamed, but the request to the backend was never completed.
    assert upstream.requests == []
    assert (await gateway.status(issued.record.id))["status"] == "failed"


async def test_part_without_filename_in_the_file_field_is_the_file(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    # Some SEP-2631 clients send the file part with no filename parameter at all. The
    # field is the one the gateway named for the file, so the part is the file.
    data = bytes(range(256)) * 3
    issued = await issue(gateway, expected_size=len(data), expected_digest=b64(data))
    response = await post(client, issued.upload_url, [("file", None, data, None)])
    assert response.status_code == 200, response.text
    file = response.json()["file"]
    assert (file["name"], file["mimeType"], file["size"]) == (
        "upload",
        "application/octet-stream",
        len(data),
    )
    assert file["digest"]["value"] == b64(data)
    assert upstream.bodies == [data]
    assert str(upstream.requests[0].url) == "http://backend.test/files/upload"


async def test_a_name_given_at_issue_replaces_the_one_in_the_upload(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, filename='../say "hi".txt')
    response = await post(client, issued.upload_url, [("file", "other.txt", b"x", "text/plain")])
    assert response.status_code == 200, response.text
    assert response.json()["file"]["name"] == 'say "hi".txt'
    assert upstream.requests[0].url.path == '/files/say "hi".txt'


@pytest.mark.parametrize("nothing", ["", "  ", "..", "\u200b"])
async def test_an_unusable_name_at_issue_leaves_the_one_in_the_upload(
    client: httpx.AsyncClient, gateway: UploadGateway, nothing: str
) -> None:
    issued = await issue(gateway, filename=nothing)
    response = await post(client, issued.upload_url, [("file", "own.txt", b"x", "text/plain")])
    assert response.json()["file"]["name"] == "own.txt"


async def test_part_with_an_empty_filename_is_not_a_file(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    # An empty filename is what a browser sends for a file input with nothing chosen.
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "", b"", None)])
    assert response.status_code == 400
    assert response.json()["error"] == "missing_file"
    assert upstream.requests == []


@pytest.mark.parametrize(
    "parts",
    [
        [("token", None, b"just text", None)],
        [("file", None, b"the file", None), ("token", None, b"smuggled", None)],
    ],
)
async def test_part_without_filename_under_another_name_is_still_refused(
    client: httpx.AsyncClient,
    gateway: UploadGateway,
    upstream: Upstream,
    parts: list[tuple[str, str | None, bytes, str | None]],
) -> None:
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, parts)
    assert response.status_code == 400
    assert response.json()["error"] == "unexpected_part"
    assert upstream.requests == []


async def test_two_parts_without_filename_are_a_duplicate(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    response = await post(
        client, issued.upload_url, [("file", None, b"one", None), ("file", None, b"two", None)]
    )
    assert response.status_code == 400
    assert response.json()["error"] == "duplicate_file"
    assert upstream.requests == []


async def test_unexpected_part_is_refused(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    response = await post(
        client,
        issued.upload_url,
        [("file", "a.txt", b"x", None), ("token", None, b"smuggled", None)],
    )
    assert response.status_code == 400
    assert response.json()["error"] == "unexpected_part"
    assert upstream.requests == []


async def test_body_with_no_file_part(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [])
    assert response.status_code == 400
    assert response.json()["error"] in ("missing_file", "bad_multipart")
    assert upstream.requests == []


async def test_size_limit_is_enforced_on_the_bytes_not_the_header(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, max_size=100)
    body, content_type = multipart([("file", "big.bin", b"z" * 200, None)])
    # Lie about the length: small enough to pass the header pre-check.
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": content_type, "Content-Length": "50"},
    )
    assert response.status_code == 413
    assert response.json()["error"] == "too_large"
    assert upstream.requests == []
    status = await gateway.status(issued.record.id)
    assert status["status"] == "failed"
    assert status["error"] == "too_large"


async def test_per_ticket_limit_can_only_tighten(gateway: UploadGateway) -> None:
    looser = await issue(gateway, max_size=10_000)
    assert looser.record.constraints.max_size == 1000
    tighter = await issue(gateway, max_size=10)
    assert tighter.record.constraints.max_size == 10


async def test_accept_list_is_enforced_on_the_declared_type(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, "images")
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", "text/plain")])
    assert response.status_code == 415
    assert response.json()["error"] == "unsupported_media_type"
    assert upstream.requests == []


@pytest.mark.parametrize("declared", ["image/png\tx", "text/plain\x00evil", "a" * 300 + "/b"])
async def test_invalid_media_type_is_refused_before_anything_is_forwarded(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream, declared: str
) -> None:
    # The declared type becomes a header on the backend request and a field on the
    # record, so it has to be a real token. The parser hands these three through as-is.
    # (A value it cannot parse at all, such as one with no slash, it replaces with its
    # text/plain default before we ever see it.)
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", declared)])
    assert response.status_code == 400
    assert response.json()["error"] == "invalid_media_type"
    assert upstream.requests == []
    status = await gateway.status(issued.record.id)
    assert status["status"] == "failed"
    assert status["error"] == "invalid_media_type"


@pytest.mark.parametrize(
    "declared",
    ["text/plain; charset=utf-8", 'Text/Plain;charset="utf-8"; format=flowed', "text/csv"],
)
async def test_media_type_parameters_are_kept_as_declared(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream, declared: str
) -> None:
    data = b"col\n1\n"
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "a.txt", data, declared)])
    assert response.status_code == 200, response.text
    assert response.json()["file"]["mimeType"] == declared
    assert upstream.requests[0].headers["content-type"] == declared
    assert upstream.bodies == [data]
    assert (await gateway.status(issued.record.id))["file"]["mimeType"] == declared


async def test_media_type_parameters_reach_a_multipart_backend_and_match_on_the_base_type(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    # The images destination accepts image/* and forwards as multipart.
    issued = await issue(gateway, "images")
    declared = "image/svg+xml; charset=utf-8"
    response = await post(client, issued.upload_url, [("file", "a.svg", b"<svg/>", declared)])
    assert response.status_code == 200, response.text
    assert response.json()["file"]["mimeType"] == declared
    assert f"Content-Type: {declared}\r\n".encode() in upstream.bodies[0]

    refused = await issue(gateway, "images")
    response = await post(
        client, refused.upload_url, [("file", "a.txt", b"x", "text/plain; charset=utf-8")]
    )
    assert response.status_code == 415
    assert response.json()["details"]["mimeType"] == "text/plain"
    assert len(upstream.requests) == 1


@pytest.mark.parametrize(
    "declared",
    [
        "text/plain; charset",
        "text/plain;",
        'text/plain; charset="utf-8',
        "text/plain; charset=utf 8",
        "text/plain; charset=utf-8\x01",
        "text/plain;\r\n charset=utf-8",
        "garbage",
        "text/plain; x=" + "a" * 300,
    ],
)
async def test_malformed_media_type_parameters_are_refused(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream, declared: str
) -> None:
    # Before 1.0.2 the parameters were dropped unread. Now they are kept, so they are
    # held to a strict grammar. The last two the parser itself would have read as
    # text/plain and text/plain.
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", declared)])
    assert response.status_code == 400
    assert response.json()["error"] == "invalid_media_type"
    assert upstream.requests == []


async def test_a_part_type_the_parser_reads_differently_is_refused(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    # The gateway reads the part's Content-Type itself to keep its parameters. When
    # the parser sees no type where the gateway sees one, neither is trusted.
    issued = await issue(gateway)
    body = (
        b'--B\r\nContent-Disposition: form-data; name="file"\r\n'
        b"Content-Type : text/plain; charset=utf-8\r\n\r\nhi\r\n--B--\r\n"
    )
    response = await client.post(
        issued.upload_url,
        content=body,
        headers={"Content-Type": "multipart/form-data; boundary=B"},
    )
    assert response.status_code == 400
    assert response.json()["error"] == "invalid_media_type"
    assert upstream.requests == []


async def test_in_flight_cap_refuses_with_503_and_leaves_the_ticket_usable(
    upstream: Upstream, registry: Registry
) -> None:
    gateway = UploadGateway(
        base_url=BASE_URL,
        registry=registry,
        store=MemoryStore(),
        http=httpx.AsyncClient(transport=httpx.MockTransport(upstream.handler)),
        max_in_flight=1,
    )
    app = Starlette(routes=gateway.routes())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url=BASE_URL
    ) as client:
        issued = await issue(gateway)
        gateway._in_flight = 1  # another upload is streaming right now
        refused = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
        assert refused.status_code == 503
        assert refused.json()["error"] == "too_many_uploads"
        assert refused.headers["retry-after"] == "5"
        assert (await gateway.status(issued.record.id))["status"] == "issued"

        gateway._in_flight = 0
        accepted = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
        assert accepted.status_code == 200, accepted.text


async def test_page_sets_content_security_headers(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await issue(gateway)
    page = await client.get(issued.upload_url)
    assert page.headers["x-frame-options"] == "DENY"
    assert "default-src 'none'" in page.headers["content-security-policy"]
    assert "form-action 'self'" in page.headers["content-security-policy"]


async def test_logs_name_the_record_and_never_the_ticket(
    client: httpx.AsyncClient,
    gateway: UploadGateway,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="mcp_upload")
    issued = await issue(gateway)
    await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    assert issued.record.id in caplog.text
    assert "completed" in caplog.text
    assert "ticket_used" in caplog.text
    assert issued.secret not in caplog.text
    assert issued.upload_url not in caplog.text


async def test_filename_is_reduced_to_a_basename_before_forwarding(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway)
    response = await post(
        client, issued.upload_url, [("file", "../../../etc/passwd", b"root:x", None)]
    )
    assert response.status_code == 200
    assert response.json()["file"]["name"] == "passwd"
    assert str(upstream.requests[0].url) == "http://backend.test/files/passwd"


# ----- the destination can never be model-controlled ---------------------------------


async def test_a_url_cannot_become_a_destination(gateway: UploadGateway) -> None:
    with pytest.raises(UnknownDestination):
        await gateway.issue("http://169.254.169.254/latest/meta-data")
    with pytest.raises(UnknownDestination):
        await gateway.issue("backend.test")
    assert "url" not in inspect.signature(gateway.issue).parameters


async def test_ticket_for_one_destination_streams_only_there(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    issued = await issue(gateway, "images")
    await post(client, issued.upload_url, [("file", "a.png", PNG, "image/png")])
    assert str(upstream.requests[0].url).startswith("http://backend.test/images/")


def test_a_very_long_filename_is_cut_before_it_is_normalized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Normalizing takes time quadratic in a run of combining marks: two seconds for a name
    # of 100,000, with the event loop held. The bound is what is tested, not the time.
    seen: list[int] = []
    normalize = unicodedata.normalize

    def measured(form: Any, text: str) -> str:
        seen.append(len(text))
        return normalize(form, text)

    monkeypatch.setattr("mcp_upload.multipart.unicodedata.normalize", measured)
    name = sanitize_filename("dir/a" + "\u0301\u0316" * 5000 + ".pdf")
    assert max(seen) <= 4096
    assert name.endswith(".pdf") and len(name.encode()) <= 255


# ----- backend failures -----------------------------------------------------------------


async def test_backend_rejection_is_mapped_not_echoed(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    upstream.status_code = 500
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    assert response.status_code == 502
    assert response.json() == {
        "status": "failed",
        "error": "upstream_rejected",
        "id": issued.record.id,
    }
    assert "backend internals" not in response.text
    record = await gateway.status(issued.record.id)
    assert record["status"] == "failed"
    assert record["error"] == "upstream_rejected"


async def test_unreachable_backend(
    client: httpx.AsyncClient, gateway: UploadGateway, upstream: Upstream
) -> None:
    async def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    gateway._http = httpx.AsyncClient(transport=httpx.MockTransport(boom))  # noqa: SLF001
    issued = await issue(gateway)
    response = await post(client, issued.upload_url, [("file", "a.txt", b"x", None)])
    assert response.status_code == 502
    assert response.json()["error"] == "upstream_unreachable"


# ----- the browser path -----------------------------------------------------------------


async def test_get_renders_a_form_only_while_redeemable(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await issue(gateway, "images")
    page = await client.get(issued.upload_url)
    assert page.status_code == 200
    assert 'enctype="multipart/form-data"' in page.text
    assert 'name="file"' in page.text
    assert 'accept="image/*"' in page.text
    assert page.headers["referrer-policy"] == "no-referrer"
    assert page.headers["cache-control"] == "no-store"

    await post(client, issued.upload_url, [("file", "a.png", PNG, "image/png")])
    used = await client.get(issued.upload_url)
    assert used.status_code == 410
    assert "<form" not in used.text

    assert (await client.get("/upload/unknown")).status_code == 404


async def test_browser_post_gets_an_html_result(
    client: httpx.AsyncClient, gateway: UploadGateway
) -> None:
    issued = await issue(gateway)
    response = await post(
        client,
        issued.upload_url,
        [("file", "a.txt", b"x", None)],
        headers={"Accept": "text/html,application/xhtml+xml"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "Upload complete" in response.text
    assert "a.txt" in response.text


# ----- helpers --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("multipart/form-data; boundary=abc", ("multipart/form-data", {"boundary": "abc"})),
        (
            'MULTIPART/FORM-DATA; Boundary="abc def"',
            ("multipart/form-data", {"boundary": "abc def"}),
        ),
        ("text/plain;charset=utf-8", ("text/plain", {"charset": "utf-8"})),
        ("", ("", {})),
        (None, ("", {})),
    ],
)
def test_parse_content_type(value: str | None, expected: tuple[str, dict[str, str]]) -> None:
    assert parse_content_type(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("report.pdf", "report.pdf"),
        ("../../../etc/passwd", "passwd"),
        ("C:\\Users\\me\\Desktop\\x.txt", "x.txt"),
        ("..", "upload"),
        ("", "upload"),
        (None, "upload"),
        ("a\x00b\r\n.txt", "ab.txt"),
        ("   spaced.txt  ", "spaced.txt"),
    ],
)
def test_sanitize_filename(value: str | None, expected: str) -> None:
    assert sanitize_filename(value) == expected


async def test_record_states_are_the_documented_set() -> None:
    assert [s.value for s in Status] == ["issued", "redeemed", "completed", "failed", "claimed"]


async def test_on_complete_sees_every_terminal_record_after_the_response(
    upstream: Upstream, registry: Registry
) -> None:
    seen: list[tuple[str, Status, str | None]] = []

    async def hook(record: Record) -> None:
        seen.append((record.id, record.status, record.outcome.error if record.outcome else None))

    async def broken(record: Record) -> None:
        raise RuntimeError("hook failure must not affect the upload")

    expected: list[tuple[str, Status, str | None]] = []
    for callback in (hook, broken):
        http = httpx.AsyncClient(transport=httpx.MockTransport(upstream.handler))
        gw = UploadGateway(
            base_url=BASE_URL,
            registry=registry,
            store=MemoryStore(),
            http=http,
            on_complete=callback,
        )
        app = Starlette(routes=gw.routes())
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=BASE_URL
        ) as client:
            ok = await issue(gw)
            big = await issue(gw)
            r1 = await post(client, ok.upload_url, [("file", "a.txt", b"hello", "text/plain")])
            r2 = await post(client, big.upload_url, [("file", "b.bin", b"x" * 2000, None)])
            assert (r1.status_code, r2.status_code) == (200, 413)
        if callback is hook:
            expected = [
                (ok.record.id, Status.COMPLETED, None),
                (big.record.id, Status.FAILED, "too_large"),
            ]
        await http.aclose()
    assert seen == expected


class RecordingTelemetry(Telemetry):
    """Keeps what the gateway reports instead of sending it anywhere."""

    def __init__(self) -> None:
        super().__init__(enabled=False)
        self.finished_uploads: list[tuple[str, str, int]] = []
        self.refusals: list[str] = []

    def refused(self, code: str) -> None:
        self.refusals.append(code)

    def finished(
        self, span: object, destination: str, outcome: str, size: int, seconds: float
    ) -> None:
        self.finished_uploads.append((destination, outcome, size))


async def test_on_complete_and_telemetry_cover_sinks_and_raw_uploads(upstream: Upstream) -> None:
    async def keep(upload: IncomingFile) -> None:
        async for _ in upload:
            pass

    async def broken(upload: IncomingFile) -> None:
        raise RuntimeError("disk full")

    registry = Registry(
        Destination(name="files", url="http://backend.test/files/{id}", max_size=1000),
        Destination(name="kept", sink=keep, max_size=1000),
        Destination(name="broken", sink=broken),
    )
    seen: list[tuple[str, Status, str | None]] = []

    async def hook(record: Record) -> None:
        seen.append((record.id, record.status, record.outcome.error if record.outcome else None))

    http = httpx.AsyncClient(transport=httpx.MockTransport(upstream.handler))
    gw = UploadGateway(
        base_url=BASE_URL,
        registry=registry,
        store=MemoryStore(),
        http=http,
        on_complete=hook,
        raw_uploads=True,
    )
    telemetry = RecordingTelemetry()
    gw._telemetry = telemetry
    app = Starlette(routes=gw.routes())
    octet = {"Content-Type": "application/octet-stream"}

    async def chunked() -> AsyncIterator[bytes]:
        # No Content-Length, so the size limit is met only on the bytes.
        yield b"x" * 600
        yield b"y" * 600

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL) as c:
        sink_ok = await issue(gw, "kept")
        sink_bad = await issue(gw, "broken")
        raw_ok = await issue(gw, "files")
        raw_big = await issue(gw, "files")
        raw_sink = await issue(gw, "kept")
        unspent = await issue(gw, "files")
        statuses = [
            (await post(c, sink_ok.upload_url, [("file", "a.txt", b"abc", "text/plain")])),
            (await post(c, sink_bad.upload_url, [("file", "b.txt", b"abc", "text/plain")])),
            (await c.put(raw_ok.upload_url, content=b"raw bytes", headers=octet)),
            (await c.put(raw_big.upload_url, content=chunked(), headers=octet)),
            (await c.put(raw_sink.upload_url, content=b"into a sink", headers=octet)),
            # Refused on its headers: the ticket is not spent, so there is nothing final.
            (await c.put(unspent.upload_url, content=b"x" * 2000, headers=octet)),
        ]
    await http.aclose()
    assert [r.status_code for r in statuses] == [200, 502, 200, 413, 200, 413]
    assert seen == [
        (sink_ok.record.id, Status.COMPLETED, None),
        (sink_bad.record.id, Status.FAILED, "sink_failed"),
        (raw_ok.record.id, Status.COMPLETED, None),
        (raw_big.record.id, Status.FAILED, "too_large"),
        (raw_sink.record.id, Status.COMPLETED, None),
    ]
    assert telemetry.finished_uploads == [
        ("kept", "completed", 3),
        ("broken", "sink_failed", 3),
        ("files", "completed", 9),
        ("files", "too_large", 1200),
        ("kept", "completed", 11),
    ]
    assert telemetry.refusals == ["too_large"]


@pytest.mark.parametrize("encoding", ["raw", "multipart"])
@pytest.mark.parametrize("spelling", ["content-type", "CONTENT-TYPE"])
async def test_backend_gets_one_content_type_however_the_author_spelled_theirs(
    upstream: Upstream, encoding: Literal["raw", "multipart"], spelling: str
) -> None:
    destination = Destination(
        name="files",
        url="http://backend.test/files/{id}",
        headers={spelling: "application/x-author", "X-Key": "k"},
        encoding=encoding,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(upstream.handler)) as http:
        gateway = UploadGateway(
            base_url=BASE_URL, registry=Registry(destination), store=MemoryStore(), http=http
        )
        issued = await gateway.issue("files")
        app = Starlette(routes=gateway.routes())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            files = {"file": ("a.txt", b"hello", "text/plain")}
            assert (await client.post(issued.upload_url, files=files)).status_code == 200
    sent = upstream.requests[0].headers
    expected = "text/plain" if encoding == "raw" else "multipart/form-data"
    assert [v.split(";")[0] for v in sent.get_list("content-type")] == [expected]
    assert sent["x-key"] == "k"


@pytest.mark.parametrize("call", ["status", "claim", "resume", "resolve", "resolve unclaimed"])
async def test_no_identity_is_not_every_identity(
    gateway: UploadGateway, client: httpx.AsyncClient, call: str
) -> None:
    # current_principal() is None for a call with no token. Passed on as the owner, it
    # must not open every user's files.
    owned = await issue(gateway, owner="alice")
    another = await issue(gateway, owner="alice")
    shared = await issue(gateway)
    for issued in (owned, another, shared):
        assert (await post(client, issued.upload_url, [FILE])).status_code == 200

    async def sees(issued: Issued, **owner: Any) -> bool:
        if call == "status":
            return (await gateway.status(issued.record.id, **owner))["status"] != "unknown"
        if call == "resume":
            return await gateway.resume(issued.record.id, issued.secret, **owner) is not None
        try:
            if call == "claim":
                await gateway.claim(issued.record.id, **owner)
            else:
                claim = call == "resolve"
                await resolve_file(gateway, gateway.uri(issued.record.id), claim=claim, **owner)
        except (ClaimRefused, FileReferenceError) as refused:
            assert getattr(refused.reason, "value", refused.reason) == "not_found"
            return False
        return True

    assert not await sees(owned, owner=None)
    assert not await sees(owned, owner="bob")
    assert await sees(shared, owner=None)  # it was issued without an owner
    # The server's own code, which asks for no user, says so or passes nothing.
    assert await sees(owned, owner=ANY_OWNER)
    assert await sees(another)
    if call not in ("claim", "resolve"):  # those two work once per file
        assert await sees(owned, owner="alice")
