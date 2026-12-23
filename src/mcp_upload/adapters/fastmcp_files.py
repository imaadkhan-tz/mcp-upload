"""The official files extension, ``io.modelcontextprotocol/files``, for FastMCP 4.

The same extension as ``mcp_files``, on FastMCP's own base class::

    from fastmcp import Context, FastMCP
    from fastmcp.tools import ToolResult
    from mcp_types import InputRequiredResult
    from mcp_upload.adapters.fastmcp import attach
    from mcp_upload.adapters.fastmcp_files import FileInput, FilesExtension, file_argument

    files = FilesExtension(gateway)
    mcp = FastMCP("example")
    mcp.add_extension(files)
    attach(mcp, gateway)

    ReportFile = Annotated[FileInput, file_argument(reports)]

    @mcp.tool
    async def save_report(
        folder: str, file: ReportFile, ctx: Context
    ) -> ToolResult | InputRequiredResult:
        received = await files.receive(ctx, "reports", file, owner=current_user())
        if isinstance(received, InputRequiredResult):
            return received
        return ToolResult(content=f"Saved {received[0].name} to {folder}.")
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from fastmcp.exceptions import ToolError
from fastmcp.server.extensions import ServerExtension

from ._files import (
    Download,
    FileInput,
    FilesFlow,
    InvalidRequestState,
    ReceivedFile,
    file_argument,
)


# Where fastmcp is absent, type checking sees ServerExtension as Any.
class FilesExtension(FilesFlow, ServerExtension):  # type: ignore[misc,unused-ignore]
    """See ``mcp_files.FilesExtension``; everything but the framework is the same."""

    tool_error = ToolError

    async def intercept_tool_call(
        self, params: Any, ctx: Any, call_next: Callable[[], Awaitable[Any]]
    ) -> Any:
        """FastMCP turns a protocol error raised in a tool into an ordinary error
        result. The extension requires the error itself for a spent request state."""
        try:
            return await call_next()
        except ToolError as error:
            if isinstance(error.__cause__, InvalidRequestState):
                raise error.__cause__ from None
            raise


__all__ = ["Download", "FileInput", "FilesExtension", "ReceivedFile", "file_argument"]
