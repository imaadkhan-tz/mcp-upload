"""The official MCP files extension, ``io.modelcontextprotocol/files``, on a gateway.

Shared by ``mcp_files`` and ``fastmcp_files``, which add the framework's own extension
base class and tool error. The wire shapes follow the extension's draft specification:
https://github.com/modelcontextprotocol/experimental-ext-file-uploads

A client that supports the extension fills a file argument with the file's metadata,
never its bytes. The tool's first run issues one ticket per file and answers with an
upload request. The client sends the bytes and repeats the call, and the tool's second
run gets the files, confirmed against the store::

    first call   -> {"resultType": "input_required", "requestState": "...",
                     "_meta": {"io.modelcontextprotocol/files": {"uploads": [target]}}}
    PUT or POST  -> the gateway's upload endpoint, straight through to the destination
    second call  -> the tool's own result

Both frameworks seal ``requestState`` and bind it to the tool name, the arguments and
the authenticated user before the tool runs, so a retry that changed any of them never
gets here. What this module puts inside is only which ticket belongs to which file.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, ClassVar, Literal, Protocol
from urllib.parse import quote, urlsplit

from mcp.shared.exceptions import MCPError
from mcp_types import (
    CLIENT_CAPABILITIES_META_KEY,
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    InputRequiredResult,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    GetJsonSchemaHandler,
    WithJsonSchema,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema
from pydantic_core.core_schema import no_info_after_validator_function

from ..destinations import Destination
from ..gateway import ClaimRefused, Issued, UploadGateway
from ..multipart import raw_body_allowed, sanitize_filename, split_media_type
from ..store import OwnerFull, StoreFull
from ..tickets import ClaimError, Constraints, b64url, hash_secret, sha256_hex
from ..types import FILES_EXTENSION_ID

logger = logging.getLogger("mcp_upload")

# The extension exists from this revision on. A request of an older one declares nothing.
_FIRST_REVISION = "2026-07-28"
_STATE_PREFIX = "files1:"
_EMPTY_SHA256 = hash_secret("")

# Headers the extension forbids in a target: the ones that authorize, and the ones the
# Fetch standard keeps for the client (https://fetch.spec.whatwg.org/#forbidden-request-header).
_FORBIDDEN_HEADER = re.compile(
    r"authorization|accept-charset|accept-encoding|access-control-request-.*|connection"
    r"|content-length|cookie2?|date|dnt|expect|host|keep-alive|origin|referer|set-cookie|te"
    r"|trailer|transfer-encoding|upgrade|via|x-http-method|x-http-method-override"
    r"|x-method-override|proxy-.*|sec-.*",
    re.IGNORECASE,
)
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HEADER_VALUE = re.compile(r"[!-~](?:[ -~\t]*[!-~])?")


class FileInputDigest(BaseModel):
    """``value`` is base64url without padding."""

    algorithm: Literal["sha-256"]
    value: str


class FileInput(BaseModel):
    """A file argument, as the client fills it: what it says about the file, and no
    bytes. Mark the argument with ``file_argument``. Everything here is the client's
    word. ``ReceivedFile`` holds what the server measured."""

    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(min_length=1, max_length=128)
    name: str | None = None
    mime_type: str = Field(alias="mimeType")
    size: int = Field(ge=0)
    digest: FileInputDigest | None = None
    #: The bytes, inline. Accepted here only so that a call carrying them can be
    #: refused in words. This server does not advertise inline transfer.
    data: str | None = Field(default=None, repr=False)


class _FileArgument(WithJsonSchema):
    """``WithJsonSchema`` that keeps what the author said in a ``Field`` next to it.
    Pydantic applies that before this schema or after it, depending on how a framework
    asks. FastMCP's way is before, and ``WithJsonSchema`` then drops it."""

    def __init__(self, schema: JsonSchemaValue, *, require_digest: bool) -> None:
        super().__init__(schema)
        self._require_digest = require_digest

    def __get_pydantic_core_schema__(
        self, source: Any, handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        schema = handler(source)
        if not self._require_digest:
            return schema
        return no_info_after_validator_function(_with_digest, schema)

    def __get_pydantic_json_schema__(
        self, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = super().__get_pydantic_json_schema__(core_schema, handler)
        # The generated schema refers to FileInput's own, under anyOf if the argument is
        # optional. What the author said stands beside that.
        generated = handler(core_schema)
        if not _GENERATED.isdisjoint(generated):
            schema.update({k: v for k, v in generated.items() if k not in _GENERATED})
        return schema


_GENERATED = frozenset({"$ref", "anyOf"})


def _with_digest(file: FileInput | None) -> FileInput | None:
    # A call that also carries the bytes is left for receive to refuse. FastMCP's
    # validation errors quote the input, and those bytes must not be repeated.
    if file is not None and file.digest is None and not _inline(file):
        raise ValueError("this tool needs the file's sha-256 digest")
    return file


def file_argument(destination: Destination, *, require_digest: bool = False) -> WithJsonSchema:
    """Marks a tool argument as a file the client can attach, for uploads that go to
    ``destination``::

        ReportFile = Annotated[FileInput, file_argument(reports)]

        async def save_report(folder: str, file: ReportFile, ctx: Context) -> ...

    The client is told the destination's own ``accept`` and ``max_size``, the limits
    ``receive`` enforces. ``accept`` is held against the type the client declares, and
    nobody looks at the bytes: a tool that needs a certain type has to check them.
    ``ReportFile | None`` and ``list[ReportFile]`` work too.

    With ``require_digest`` a call that leaves out a file's SHA-256 is refused before the
    tool runs. Without it the digest is checked when the client gives one, and the size
    always is."""
    marker: dict[str, Any] = {}
    if destination.accept:
        marker["accept"] = list(destination.accept)
    if destination.max_size is not None:
        marker["maxSize"] = destination.max_size
    # Written out in full instead of generated: clients recognize a file argument by
    # exactly this shape, inline, with the marker on the object itself.
    return _FileArgument(
        {
            "type": "object",
            "x-mcp-file": marker,
            "properties": {
                "id": {"type": "string", "minLength": 1, "maxLength": 128},
                "name": {"type": "string"},
                "mimeType": {"type": "string"},
                "size": {"type": "integer", "minimum": 0},
                "digest": {
                    "type": "object",
                    "properties": {
                        "algorithm": {"const": "sha-256"},
                        "value": {"type": "string"},
                    },
                    "required": ["algorithm", "value"],
                },
            },
            "required": ["id", "mimeType", "size", *(["digest"] if require_digest else [])],
        },
        require_digest=require_digest,
    )


@dataclass(frozen=True, slots=True)
class ReceivedFile:
    """A file whose bytes reached the destination. ``size`` and ``sha256`` (hex) are
    what the gateway measured. ``name`` is the safe base name the destination got.

    ``record_id`` is the ``{id}`` in the destination's URL and an ``IncomingFile``'s
    ``record_id``, so it says where the bytes are. It is ``None`` for an empty file,
    which the extension never uploads: there is nothing at the destination for it."""

    id: str
    record_id: str | None
    name: str
    media_type: str
    size: int
    sha256: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Download:
    """A file a tool hands back, at a URL that carries its own authorization, such as
    a presigned storage URL. ``size`` must be exact, and with ``sha256`` (hex) the
    client also checks the bytes. The URL must answer a GET with the file itself, not a
    redirect. A mistake that would make clients refuse it raises ``ValueError``. Printing
    one shows neither the URL nor the headers."""

    url: str = field(repr=False)
    size: int
    media_type: str = "application/octet-stream"
    name: str | None = None
    sha256: str | None = None
    headers: Mapping[str, str] | None = field(default=None, repr=False)
    expires_at: datetime | None = None

    def __post_init__(self) -> None:
        # The URL is a credential, so no message here repeats it.
        if not re.fullmatch(r"[!-~]+", self.url) or "#" in self.url:
            raise ValueError("a download URL must be percent-encoded and have no fragment")
        parts = urlsplit(self.url)
        loopback = parts.scheme == "http" and parts.hostname in ("127.0.0.1", "::1", "localhost")
        if not parts.hostname or not (parts.scheme == "https" or loopback):
            raise ValueError("a download needs an absolute https URL")
        if parts.username is not None or parts.password is not None:
            raise ValueError("a download URL must not contain a user name or password")
        if self.size < 0:
            raise ValueError("size must not be negative")
        if split_media_type(self.media_type) is None:
            raise ValueError(f"{self.media_type!r} is not a media type")
        if self.sha256 is not None and not re.fullmatch(r"[0-9a-fA-F]{64}", self.sha256):
            raise ValueError("sha256 must be 64 hex characters")
        if self.expires_at is not None and self.expires_at.tzinfo is None:
            raise ValueError("expires_at needs a time zone")
        headers = self.headers or {}
        if len({name.lower() for name in headers}) != len(headers):
            raise ValueError("a download target must list each header once")
        for name, value in headers.items():
            if _FORBIDDEN_HEADER.fullmatch(name):
                raise ValueError(f"a download target must not list the {name} header")
            if not _HEADER_NAME.fullmatch(name) or not _HEADER_VALUE.fullmatch(value):
                raise ValueError(f"{name!r} is not a header a request can carry")

    def target(self) -> dict[str, Any]:
        target: dict[str, Any] = {
            "mimeType": self.media_type,
            "size": self.size,
            "url": self.url,
            "credentials": "omit",
        }
        if self.name is not None:
            target["name"] = sanitize_filename(self.name, "file")
        if self.sha256 is not None:
            target["digest"] = {"algorithm": "sha-256", "value": b64url(self.sha256)}
        if self.headers:
            target["headers"] = dict(self.headers)
        if self.expires_at is not None:
            target["expiresAt"] = self.expires_at.isoformat(timespec="seconds")
        return target


class FilesContext(Protocol):
    """What this module reads from a tool's context. The official SDK's ``Context``
    and FastMCP's both have it."""

    @property
    def request_state(self) -> Any: ...

    @property
    def input_responses(self) -> Any: ...

    @property
    def request_context(self) -> Any: ...


class FilesFlow:
    """The part of ``FilesExtension`` that is the same on both frameworks."""

    identifier = FILES_EXTENSION_ID

    #: The framework's exception for a failure the model should read. Raising it gives
    #: a result with ``isError: true``.
    tool_error: ClassVar[type[Exception]]

    def __init__(
        self,
        gateway: UploadGateway,
        *,
        state_ttl: timedelta = timedelta(minutes=10),
        max_files: int = 10,
    ) -> None:
        """``state_ttl`` is how long the server's request state lives, and has to be
        the ``ttl`` of its ``RequestStateSecurity``. The default is the SDK's own. An
        upload has to start within two thirds of it, which leaves the rest for the
        transfer and the second call. Claude asks for an hour, or two for several files.

        ``max_files`` caps the files in one call, since each one takes a ticket."""
        if state_ttl <= timedelta(0):
            raise ValueError("state_ttl must be positive")
        if state_ttl > gateway.retention:
            raise ValueError("state_ttl must not exceed the gateway's retention")
        if max_files < 1:
            raise ValueError("max_files must be at least 1")
        self._gateway = gateway
        self._ttl = state_ttl * 2 / 3
        self._max_files = max_files

    def settings(self) -> dict[str, Any]:
        """What the client sees at ``capabilities.extensions[identifier]``. No
        ``maxInlineBytes``: files travel out of band only."""
        return {"upload": {}}

    async def receive(
        self,
        ctx: FilesContext,
        destination: str,
        files: FileInput | Sequence[FileInput],
        *,
        owner: str | None = None,
        caller: str | None = None,
        once: bool = True,
    ) -> list[ReceivedFile] | InputRequiredResult:
        """The files behind a call's file arguments, or the upload request to return.

        On the first call it checks what the client says about each file against the
        destination's limits, issues a ticket for each, and returns an
        ``InputRequiredResult`` for the tool to return as it is. On the second it
        confirms that every file arrived whole and returns them in the order given::

            received = await files.receive(ctx, "reports", file, owner=user)
            if isinstance(received, InputRequiredResult):
                return received

        Pass every file argument of the call at once, and ask for no other input in the
        same tool: the extension allows one upload request per call, and a tool that also
        asks a question raises ``RuntimeError`` here. Do nothing that matters before this
        returns the files, since everything above it runs twice. It needs the request of
        the call, so it cannot run in a FastMCP background task.

        A file that is refused, or that never arrived, raises the framework's tool
        error. A client that did not declare uploads gets -32021. ``once`` makes the
        files usable by one call only, so a repeat of the second call gets -32602
        rather than running the tool again. Pass ``False`` for a tool that is safe to
        run twice. ``owner`` and ``caller`` are as in ``UploadGateway.issue``. A gateway
        that checks bearer tokens needs ``owner``, because without one any user's token
        would do.
        """
        given = [files] if isinstance(files, FileInput) else list(files)
        self._check(given, self._gateway.destination(destination))
        pending = [file for file in given if file.size > 0]
        if not pending:
            return [_empty(file) for file in given]
        if ctx.request_context is None:
            raise RuntimeError("receive needs the call's request, which a background task lacks")
        state = _parse_state(ctx.request_state)
        if state is not None:
            return await self._confirm(state, given, owner=owner, once=once)
        if ctx.request_state is not None or ctx.input_responses:
            raise RuntimeError("a tool that takes files must not ask for other input as well")
        if owner is None and self._gateway.authenticates:
            raise ValueError("a gateway that authenticates uploads needs an owner")
        self._require(ctx, "upload", "send files to this server")
        return await self._request(destination, pending, owner=owner, caller=caller)

    def require_downloads(self, ctx: FilesContext) -> None:
        """Refuse the call with -32021 when its client takes no downloads. For a tool
        that is no use without them, before it does any work."""
        self._require(ctx, "download", "take files from this server")

    def _require(self, ctx: FilesContext, direction: str, action: str) -> None:
        if not isinstance(_declared(ctx).get(direction), dict):
            needed: dict[str, Any] = {"extensions": {FILES_EXTENSION_ID: {direction: {}}}}
            raise MCPError(
                code=MISSING_REQUIRED_CLIENT_CAPABILITY,
                message=f"This client can't {action}, so the tool didn't run.",
                data={"requiredCapabilities": needed},
            )

    def downloads(self, ctx: FilesContext, files: Sequence[Download]) -> dict[str, Any] | None:
        """The ``_meta`` that offers ``files`` with a tool's final result, or ``None``
        when the client did not declare downloads and must not be sent any. Say in the
        result's content what the client got: the files, without their URLs, or that it
        can't take them."""
        if not files or not isinstance(_declared(ctx).get("download"), dict):
            return None
        return {FILES_EXTENSION_ID: {"downloads": [file.target() for file in files]}}

    def _check(self, files: list[FileInput], dest: Destination) -> None:
        """Everything that can be refused before any bytes move."""
        if len(files) > self._max_files:
            raise self.tool_error(f"This tool takes at most {self._max_files} files in one call.")
        if len({file.id for file in files}) != len(files):
            raise self.tool_error("Two files in this call have the same id.")
        for file in files:
            name = _name(file)
            if _inline(file):
                raise self.tool_error(f"{name}: this tool doesn't take a file's data in the call.")
            if dest.max_size is not None and file.size > dest.max_size:
                raise self.tool_error(
                    f"{name} is {file.size} bytes, over the limit of {dest.max_size}."
                )
            parsed = split_media_type(file.mime_type)
            if parsed is None or "*" in parsed[0]:
                raise self.tool_error(f"{name}: mimeType is not a media type.")
            if not Constraints(accept=dest.accept).allows(parsed[0]):
                raise self.tool_error(
                    f"{name} is {parsed[0]}. This tool takes {', '.join(dest.accept)}."
                )
            if file.digest is None:
                continue
            try:
                sha256 = sha256_hex(file.digest.value)
            except ValueError as exc:
                raise self.tool_error(f"{name}: {exc}.") from None
            if file.size == 0 and sha256 != _EMPTY_SHA256:
                raise self.tool_error(f"{name}: the digest is not that of an empty file.")

    async def _request(
        self, destination: str, files: list[FileInput], *, owner: str | None, caller: str | None
    ) -> InputRequiredResult:
        tickets: list[Issued] = []
        try:
            for file in files:
                tickets.append(
                    await self._gateway.issue(
                        destination,
                        caller=caller,
                        owner=owner,
                        ttl=self._ttl,
                        accept=(file.mime_type.split(";", 1)[0].strip().lower(),),
                        expected_size=file.size,
                        expected_digest=None if file.digest is None else file.digest.value,
                        # A form would write both a quote and a literal %22 as %22.
                        filename=file.name,
                    )
                )
        except BaseException as exc:
            # The client will never see these, and open they'd count against the owner until
            # they expire. The gateway's own tasks close them, even if this call is cancelled.
            closing = [self._gateway._withdraw(ticket) for ticket in tickets]
            if not isinstance(exc, StoreFull):
                raise
            if closing:  # or the same user asking again at once could be refused
                await asyncio.wait(closing)
            raise self._full(exc, destination, len(files), bool(tickets)) from None
        uploads = [self._target(issued, file) for issued, file in zip(tickets, files, strict=True)]
        state = [[file.id, issued.record.id] for issued, file in zip(tickets, files, strict=True)]
        return InputRequiredResult(
            request_state=_STATE_PREFIX + json.dumps(state, separators=(",", ":")),
            _meta={FILES_EXTENSION_ID: {"uploads": uploads}},
        )

    def _full(self, exc: StoreFull, destination: str, count: int, partway: bool) -> Exception:
        """The tool error for a call that couldn't get a ticket for each of its files."""
        if not isinstance(exc, OwnerFull):
            logger.warning("refused a file for %s: the ticket store is full", destination)
            return self.tool_error(
                "Too many uploads are pending, so this server can't take a file now."
            )
        logger.warning(
            "refused a file for %s: its owner is at the limit of %d unused tickets",
            destination,
            exc.limit,
        )
        if not partway:
            return self.tool_error(str(exc))
        return self.tool_error(
            f"This call has {count} files and each needs an upload link, but a user can hold only"
            f" {exc.limit} unused links at a time. Send fewer files, or wait until older links"
            " expire."
        )

    def _target(self, issued: Issued, file: FileInput) -> dict[str, Any]:
        raw = self._gateway.raw_uploads and raw_body_allowed({"content-type": file.mime_type})
        described = self._gateway.describe(
            issued, raw=raw, media_type=file.mime_type.strip() if raw else None
        )["upload"]
        target: dict[str, Any] = {
            "fileId": file.id,
            "url": described["url"],
            "method": described["method"],
            "credentials": "include" if self._gateway.authenticates else "omit",
            "expiresAt": described["expiresAt"],
        }
        if raw:
            # A raw body has no form part to name the file, so a header does.
            name = quote(_name(file), safe="")
            target["headers"] = {
                **described["headers"],
                "Content-Disposition": f"attachment; filename*=UTF-8''{name}",
            }
        else:
            target["form"] = {"fields": [], "fileField": described["multipart"]["fileField"]}
        return target

    async def _confirm(
        self, state: list[tuple[str, str]], files: list[FileInput], *, owner: str | None, once: bool
    ) -> list[ReceivedFile]:
        records = dict(state)
        if [file.id for file in files if file.size > 0] != [file_id for file_id, _ in state]:
            raise InvalidRequestState()
        received = []
        for file in files:
            if file.size == 0:
                received.append(_empty(file))
                continue
            record_id = records[file.id]
            status = await self._gateway.status(record_id, owner=owner)
            if status["status"] == "unknown":
                raise _refused(record_id, "no such record for this user")
            stored = status.get("file")
            if stored is None:
                why = status.get("error") or _NOT_ARRIVED.get(status["status"], "it never arrived")
                raise self.tool_error(f"{_name(file)}: {why}. The tool didn't run.")
            if stored["size"] != file.size:
                raise _refused(record_id, "its size is not the one in this call")
            received.append(
                ReceivedFile(
                    id=file.id,
                    record_id=record_id,
                    name=stored.get("name", _name(file)),
                    media_type=stored.get("mimeType", file.mime_type),
                    size=file.size,
                    sha256=sha256_hex(stored["digest"]["value"]),
                )
            )
        if once:
            # Only after every file is confirmed, so a missing one spends nothing. Two
            # repeats race for the first record, and the loser stops there.
            for _, record_id in state:
                try:
                    await self._gateway.claim(record_id, owner=owner)
                except ClaimRefused as refused:
                    if refused.reason is ClaimError.ALREADY_CLAIMED:
                        raise _refused(record_id, "another call has used it") from None
                    raise
        return received


_NOT_ARRIVED = {
    "redeemed": "its bytes are still arriving",
    "expired": "it never arrived, and its upload link has expired",
}


class InvalidRequestState(MCPError):
    """The answer both frameworks give for a request state they refuse themselves."""

    def __init__(self) -> None:
        super().__init__(
            code=INVALID_PARAMS,
            message="Invalid or expired requestState",
            data={"reason": "invalid_request_state"},
        )


def _refused(record_id: str, why: str) -> InvalidRequestState:
    logger.warning("refused a second call for %s: %s", record_id, why)
    return InvalidRequestState()


def _inline(file: FileInput) -> bool:
    """Whether the call carries the file's bytes. ``data: null`` counts, and an empty
    string for an empty file does not, as the extension says."""
    return "data" in file.model_fields_set and not (file.size == 0 and file.data == "")


def _name(file: FileInput) -> str:
    return sanitize_filename(file.name)


def _empty(file: FileInput) -> ReceivedFile:
    return ReceivedFile(
        id=file.id,
        record_id=None,
        name=_name(file),
        media_type=file.mime_type,
        size=0,
        sha256=_EMPTY_SHA256,
    )


def _declared(ctx: FilesContext) -> Mapping[str, Any]:
    """What this request's client declared for the extension, or nothing. A revision
    of the extension this library does not know counts as not declared."""
    request = ctx.request_context
    if request is None or request.protocol_version < _FIRST_REVISION:
        return {}
    found: Any = request.meta
    for key in (CLIENT_CAPABILITIES_META_KEY, "extensions", FILES_EXTENSION_ID):
        found = found.get(key) if isinstance(found, Mapping) else None
    return found if isinstance(found, Mapping) and "revision" not in found else {}


def _parse_state(state: Any) -> list[tuple[str, str]] | None:
    """The file and record ids in a state this module minted. Any other state belongs
    to something else the tool does, and says nothing about an upload."""
    if not isinstance(state, str) or not state.startswith(_STATE_PREFIX):
        return None
    try:
        pairs = json.loads(state[len(_STATE_PREFIX) :])
        return [(str(file_id), str(record_id)) for file_id, record_id in pairs]
    except (TypeError, ValueError):
        raise InvalidRequestState() from None
