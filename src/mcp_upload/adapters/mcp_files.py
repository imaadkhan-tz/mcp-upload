"""The official files extension, ``io.modelcontextprotocol/files``, for the official SDK.

A client that supports it lets the user attach a file to a tool call, and sends the
bytes to the gateway itself::

    from typing import Annotated

    from mcp.server.mcpserver import Context, MCPServer
    from mcp_types import CallToolResult, InputRequiredResult, TextContent
    from mcp_upload.adapters.mcp import attach
    from mcp_upload.adapters.mcp_files import FileInput, FilesExtension, file_argument

    files = FilesExtension(gateway)
    server = MCPServer("example", extensions=[files])
    attach(server, gateway)

    ReportFile = Annotated[FileInput, file_argument(reports)]

    @server.tool()
    async def save_report(
        folder: str, file: ReportFile, ctx: Context
    ) -> CallToolResult | InputRequiredResult:
        received = await files.receive(ctx, "reports", file, owner=current_user())
        if isinstance(received, InputRequiredResult):
            return received
        text = f"Saved {received[0].name} to {folder}."
        return CallToolResult(content=[TextContent(type="text", text=text)])

The request state has to outlive the upload, so set its lifetime in both places:
``MCPServer(request_state_security=RequestStateSecurity(keys=[key], ttl=3600))`` and
``FilesExtension(gateway, state_ttl=timedelta(hours=1))``. A server running as more
than one process also needs that shared key, and a shared store.

``current_user()`` stands for however your server identifies the caller.
"""

from __future__ import annotations

from mcp.server.extension import Extension
from mcp.server.mcpserver.exceptions import ToolError

from ._files import Download, FileInput, FilesFlow, ReceivedFile, file_argument


class FilesExtension(FilesFlow, Extension):
    """Advertises the extension, and gives a tool the files its call names with
    ``receive`` and a way to hand files back with ``downloads``."""

    tool_error = ToolError


__all__ = ["Download", "FileInput", "FilesExtension", "ReceivedFile", "file_argument"]
