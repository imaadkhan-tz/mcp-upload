"""File uploads for MCP servers using short-lived upload tickets.

MCP tool arguments are JSON, and by default the model generates every value in them
token by token. That makes inline file transfer impractical: a 126 KB image costs
roughly 120,000 output tokens as base64, and the reference Python SDK rejects request
bodies over 4 MiB before it even parses them. The core protocol has no file input type.
The official files extension adds one for clients that support it, and
``mcp_upload.adapters.mcp_files`` and ``fastmcp_files`` serve it from the same gateway.

This package gives a server a working upload path without changing the protocol.
A tool issues a ticket, which is a random single-use string naming a short-lived
record on the server. The upload URL carries that ticket. Whoever holds the bytes
posts them to the URL over plain HTTPS. The server redeems the ticket atomically,
streams the bytes straight through to the destination backend without buffering
them, and keeps the record so the outcome can be checked afterwards. Only a small
reference ever travels through MCP.
"""

from .destinations import Destination, Registry, UnknownDestination
from .gateway import ERROR_STATUS, ClaimRefused, Issued, UploadError, UploadGateway
from .resolve import FileReferenceError, resolve_file
from .sinks import IncomingFile, Sink, UploadAborted
from .store import MemoryStore, OwnerFull, SqliteStore, Store, StoreFull
from .tickets import (
    ANY_OWNER,
    AnyOwner,
    ClaimError,
    Constraints,
    Outcome,
    Record,
    RedeemError,
    Status,
)
from .types import (
    AwaitingUpload,
    FileDigest,
    FileTransferDescriptor,
    FileValue,
    UploadStatus,
    UploadTarget,
)

__version__ = "1.5.2"

__all__ = [
    "ANY_OWNER",
    "ERROR_STATUS",
    "AnyOwner",
    "AwaitingUpload",
    "ClaimError",
    "ClaimRefused",
    "Constraints",
    "Destination",
    "FileDigest",
    "FileReferenceError",
    "FileTransferDescriptor",
    "FileValue",
    "IncomingFile",
    "Issued",
    "MemoryStore",
    "Outcome",
    "OwnerFull",
    "Record",
    "RedeemError",
    "Registry",
    "Sink",
    "SqliteStore",
    "Status",
    "Store",
    "StoreFull",
    "UnknownDestination",
    "UploadAborted",
    "UploadError",
    "UploadGateway",
    "UploadStatus",
    "UploadTarget",
    "__version__",
    "resolve_file",
]
