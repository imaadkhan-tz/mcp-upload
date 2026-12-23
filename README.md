# mcp-upload

File uploads for MCP servers, using short-lived upload links.

A tool that needs a file returns a single-use link. Whoever has the file sends it there:
a person in a browser, an agent with `curl`, or a client that lets users attach files.
Your server streams it to the backend you already have, and the tool gets back its name,
size and SHA-256. The file never goes through the model.

![How a file reaches an MCP tool with mcp-upload](assets/upload-link.svg)

Keeping it out matters because a model writes tool arguments token by token. To pass a
file as an argument it has to type out the whole thing, and a 126 KB image costs about
120,000 output tokens. [Why it exists](guide/why.md) has
the numbers and the alternatives, and
[the article](https://imaadkhan.me/writing/the-file-shaped-hole-in-mcp.html) has the full
story.

## Install

```
pip install "mcp-upload[mcp]"        # official SDK, mcp 2.x
pip install "mcp-upload[fastmcp]"    # FastMCP 4.x
```

Pick the one your server uses. Python 3.11 or later.

## Quickstart

Say where uploads may go, attach the gateway to your server, and return the link.

```python
from mcp.server.mcpserver import MCPServer
from mcp_upload import Destination, MemoryStore, Registry, UploadGateway
from mcp_upload.adapters.mcp import attach
from mcp_upload.types import AwaitingUpload, UploadStatus

reports = Destination(
    name="reports",
    url="https://api.internal/reports/{id}/{filename}",  # {id} keeps two uploads apart
    max_size=50 * 1024 * 1024,  # no limit unless you set one
)
gateway = UploadGateway(
    base_url="https://mcp.example.com",  # where clients reach the upload endpoint
    registry=Registry(reports),
    store=MemoryStore(),
    server_name="example",
)
mcp = MCPServer("example")
attach(mcp, gateway)  # serves GET and POST /upload/{ticket}


@mcp.tool()
async def request_upload() -> AwaitingUpload:
    """Ask for a report. Returns a single-use upload URL valid for fifteen minutes. The
    user can open it in a browser and choose the file there."""
    issued = await gateway.issue("reports", owner=current_user())
    return gateway.describe(issued)


@mcp.tool()
async def check_upload(id: str) -> UploadStatus:
    return await gateway.status(id, owner=current_user())


app = mcp.streamable_http_app()
```

`current_user()` stands for however your server identifies the caller. With FastMCP the
only differences are `from fastmcp import FastMCP`,
`from mcp_upload.adapters.fastmcp import attach`, and `app = mcp.http_app()`.

Files can also go to
[a function or a folder](guide/destinations.md#function-destinations)
instead of a URL. `MemoryStore` is for a single process. With more than one, use
[`SqliteStore` or `RedisStore`](guide/ticket.md#the-stores).

Most settings have a default you can change, such as how long a link lasts or how many
uploads can run at once. [Settings](guide/settings.md)
lists them all.

Anyone who opens the link in a browser gets this page:

![The upload page](assets/upload-page.gif)

## Which way to use

- **Any client:** the link above. A person opens it, or an agent with a shell runs
  `curl -F file=@path <url>`.
- **Files that users attach in Claude:** the official
  [files extension](guide/usage.md#the-official-files-extension).
  Claude supports it for connectors added from its directory, and not for
  [ones you add yourself](https://support.claude.com/en/articles/18534325-send-files-to-connected-apps-and-save-files-from-them).
  One tool can offer both this and the link.
- **A program or a scheduled job:** it can
  [send the file itself](guide/usage.md#a-harness-with-no-person),
  with a [bearer token](guide/usage.md#requiring-a-bearer-token)
  if your server needs one.

The older `files/authorizeUpload` request from SEP-2631
[still works](guide/usage.md#filesauthorizeupload-sep-2631).

## What you can rely on

- A link works once, and expires after 15 minutes unless you change that.
- A completed upload has exactly the bytes that were sent.
- A file that is too big, or that doesn't match its declared size or checksum, is refused
  before your backend gets the end of it.
- With an `owner` set, another user can't see or claim the file. You can also
  [limit each user's links and uploads](guide/usage.md#limits-for-each-user).
- A tool picks a destination by name. It can never supply a URL, host or path.

[What was attacked, and the results](guide/testing.md#what-was-attacked-and-the-results)
has the measurements. A nightly job repeats most of them.

## Limits

- Uploads only. A tool can offer a download at a URL of your own, but the gateway doesn't
  serve files.
- One file per link, and an upload that breaks off can't be resumed.
- The list of accepted types is checked against what the client declares. The bytes aren't
  inspected.

The full list is in
[Limits and non-goals](guide/why.md#limits-and-non-goals).

## Guide

- [Why it exists](guide/why.md): the problem, and the alternatives compared
- [Using it](guide/usage.md): every way to ask for a file, with examples
- [Settings](guide/settings.md): every option and its default
- [Where the bytes go](guide/destinations.md): backends, functions and folders
- [The ticket and the endpoint](guide/ticket.md): stores, refusals and error codes
- [Deploying it](guide/deploying.md): TLS, limits, logs and replicas
- [Testing it](guide/testing.md): the test suite and the stress harness
- [Security](SECURITY.md): the threat model, and how to report a problem

## Stability

The library follows semantic versioning. The files extension is still a draft, so that
part can change in a minor release.
[Stability](guide/usage.md#stability) says exactly
what is covered.

## Credits

The design comes from systems I built and ran, in C# on ASP.NET Core, and rebuilt here
in Python. The code, the tests, this README and the guide were written
with AI assistance (Claude Code) under my direction and review.

The first wire shapes followed
[SEP-2631](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2631) by
Casey Chow (OpenAI). The files extension is the work of the MCP File Uploads Working
Group. [Others who reached the same pattern](guide/why.md#others-who-reached-the-same-pattern)
are listed in the guide.

## License

Apache 2.0. See LICENSE.
