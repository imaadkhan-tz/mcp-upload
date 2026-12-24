# Changelog

## 1.6.0 (2026-12-23)

Changes to the [files extension](guide/usage.md#the-official-files-extension) after a check
of 1.5.2 against its draft of 18 December 2026.

- **Added: `file_argument(destination, require_digest=True)`** refuses a call that leaves out
  a file's SHA-256, and tells clients that it's required. The digest was only checked when
  a client gave one.
- **Added: `gateway.issue(filename=...)`** names the file in advance. That name is used
  instead of the one the upload gives. The files extension does this for a file the call
  names.
- **Fixed: on FastMCP, `Field(description=...)` on a file argument was dropped**, so the model
  never saw it. On both frameworks it was also dropped inside `list[...]`.
- **Fixed: a quote in a file's name arrived as `%22`** when the file came as a form. The tool
  and the destination now get the name from the call. Uploads through the page or a plain
  form still carry the name as the browser writes it.
- **The guide covers more of [what Claude needs](guide/usage.md#the-official-files-extension)**:
  when not to use the user's token, a lower `timeout` for the destination, and how long to
  keep staged files.

## 1.5.2 (2026-12-23)

Fixes from a review of everything since 1.2.1.

- **Fixed: with `raw_uploads=True`, a HEAD request used up the link.** Link checkers in mail
  and chat apps can send one. It was taken as an empty file, so the tool saw a completed
  upload of 0 bytes and the person's own upload was refused. HEAD is now answered like GET
  and changes nothing.
- **Fixed: an upload that ended after `retention` was reported as `not_recorded`** although
  the backend had the file. This was new in 1.3.0 and needed a `retention` shorter than
  the slowest upload; the default of 24 hours is far from it. A record now stays for at least
  as long as `upload_timeout` and the destination's `timeout` give an upload.
- **Fixed: a slow upload could be reported as `abandoned` and then complete.** The server
  running an upload no longer says that of it. Other replicas now give the destination its
  `timeout` to finish in first. They can still be wrong about a backend that answers in
  several slow steps, or whose `timeout` has no limit.
- **Fixed: a request cancelled while the store was answering left its ticket behind.** An
  upload stayed `redeemed`, and a new link stayed open and counted against
  `max_open_per_owner` until it expired. The notes for 1.3.0 and 1.5.0 said both were closed,
  and now they are, also at shutdown and when the store takes longer than 15 seconds.
- **Fixed: Redis could refuse a user who was within `max_open_per_owner`** while they used
  links very fast: 10 of 33,000 requests with 40 at a time, and none now.
- **Fixed: an `httpx.Timeout` as a destination's `timeout`** turned a backend's timeout into
  `internal` (500) in 1.5.1. It is `upstream_unreachable` (502) again.
- **Fixed: `Retry-After` was missing when a browser got the refusal as a page.**
- **Corrected in the guide: [what to do after `not_recorded`](guide/usage.md#after-an-upload).**
  Keep the file if the status later says `claimed`, not only `completed`. A tool has it. And
  `unknown` only means that the record is gone.

Check these when upgrading:

- With a `retention` shorter than 77 minutes, records now stay longer than you set: until
  `ttl`, `upload_timeout`, the destination's `timeout` and 30 seconds have passed. That is 77
  minutes with the defaults. A store with `max_records` fills sooner for it.
- If the server is killed mid-upload, `abandoned` is reported later than before, by the
  destination's `timeout` (60 seconds by default).

## 1.5.1 (2026-12-23)

- **The log now says why a backend failed.** It used to give only a code such as
  `upstream_unreachable`. It now names the destination, with the HTTP status or the network
  error: `backend for reports refused up_… with HTTP 503`. What the backend answered and
  your credentials stay out of it, and the uploader still sees only the code. A sink that
  returns too early or runs out of time is logged as that.
- A destination whose URL can't be read now fails uploads as `upstream_unreachable`, not
  `internal`. The traceback logged before could show part of a password in the URL.
- **Printing an `Issued` no longer shows the link**, so logging one by accident gives nobody
  a working ticket. Printing a `Destination` or a `Download` leaves out its URL, its headers
  and, for a destination, its sink, since each can hold a credential.

## 1.5.0 (2026-12-23)

[Limits for each user](guide/usage.md#limits-for-each-user), so one can't use up what
everybody shares. Both are off until you set them, and both need an `owner`.

- **Added: `max_open_per_owner`** on all three stores. It limits the links a user can hold
  unused, across every process that shares the store. Another raises `OwnerFull`, which is a
  `StoreFull`.
- **Added: `max_in_flight_per_owner`** on the gateway. It limits the uploads a user can have
  running. Another gets 429 `too_many_for_owner`, and its link still works.
- `files/authorizeUpload` answers a user over the limit with `{"reason": "ownerFull"}`.
- **Fixed: a call that asked for several files and failed partway** left the links it had
  already made open until they expired. They are now closed, and a full store reuses their
  places.
- A refused `files/authorizeUpload` request is now logged when the store is full.

Live, one user asked for 400 tickets at once and sent slow uploads, against 20 others:

| | 1.4.1 | 1.5.0, with limits of 10 and 4 |
|---|---|---|
| Others given a ticket, when the store holds 300 | 0 of 20 | 20 of 20 |
| Others whose upload got in, with 24 at once | 0 of 20 | 20 of 20 |

## 1.4.1 (2026-12-23)

Found by testing with Claude, as a connector added by its URL.

- **Fixed: continuing before the upload showed the same request again**, with no hint that
  the file was missing. `ask_for_upload` now says that no file has arrived yet, or that it
  is still arriving. The link and the ticket stay the same.
- After an upload the page tells people they can go back to the app.
- The guide says how to serve the official SDK
  [on a public host name](guide/deploying.md#what-to-supply). By default it refuses every
  request there with 421.
- The example tools in the README and guide tell the model that the link opens in a browser.
  Without that, Claude wasn't sure it did.

## 1.4.0 (2026-12-23)

The upload page, tested in Chrome, Firefox and WebKit behind nginx and Caddy.

- **Fixed: a wrong file used up the link.** Dropping two files, or picking one of the wrong
  type or slightly over the limit, failed only after the ticket was spent. In WebKit so did
  a file saved again after it was chosen. The page now checks before it sends.
- **Fixed: the page said an upload had failed when it had not.** If a proxy gave up waiting
  for the answer, the page showed "HTTP 504" while the file arrived. After any failure it
  now asks the server what became of the link.
- **Fixed: the form went away after failures that leave the link usable**, such as a busy
  server or a proxy's own size limit. The person can now try again on the same page.
- The page explains errors in a sentence, and asks before you leave it mid-upload. A used
  link says how its upload ended.
- **Added:** a `GET` on the upload URL that accepts only `application/json` returns the
  link's state. It says nothing about the file.
- The guide has the [settings nginx needs](guide/deploying.md#what-to-supply).

## 1.3.0 (2026-12-23)

Reliability fixes for when the store, a sink or the server itself fails mid-upload, and a
security fix for servers that pass `owner=None`. Figures are from the stress harness, on
1.2.1 and on this version.

- **Security fix: `owner=None` skipped the owner check.** `current_principal()` returns
  `None` for a call without a token. Passed on to `status`, `claim`, `resume` or
  `resolve_file`, that meant "check nothing", so a caller with no identity could read and
  claim any file whose record id it knew. Such a caller claimed 50 of 50 files that
  belonged to someone else on 1.2.1, and none now. `None` now sees only records issued
  without an owner. Leaving `owner` out still checks nothing, and the new `ANY_OWNER` says
  so explicitly.
- **Fixed: an upload's outcome was lost when the store failed as it ended.** The backend
  had the file, the uploader got a bare 500, `on_complete` never ran and the record stayed
  `redeemed`. The gateway now keeps trying for 15 seconds. With Redis gone for 5 s as 50
  uploads ended, 1.2.1 recorded none of them and this version all 50. If the store stays
  down, the answer is the new error `not_recorded` (500), and `on_complete` gets the
  record so you can [find the file](guide/usage.md#after-an-upload).
- **Fixed: a lost Redis reply could refuse the only uploader or claimer.** redis-py sends
  a command again when the connection drops before the reply, and the second run found the
  ticket used. With one script reply in ten lost, 36 of 200 callers were refused on 1.2.1,
  none now. The pool shown in [the guide](guide/ticket.md) had no retries of its own, so it
  now sets them.
- **Fixed: expired tickets nobody used filled the store for 24 hours.** A full store now
  drops them to make room.
- **Fixed: a sink that hung mid-upload kept its slot until `upload_timeout`**, an hour by
  default. `Destination.timeout` now also bounds the time a sink takes over one chunk.
  Waiting for the client isn't counted.
- **Fixed: uploads cut off by a shutdown stayed `redeemed`** for an hour by default. When
  the server cancels them they are now recorded as `abandoned`, and `gateway.aclose()` waits
  for that. Call it [before closing the store](guide/deploying.md#what-to-supply).
- **Fixed: the filesystem sink failed on filenames of about 240 bytes or more**, because it
  adds the record id. The filename's part is now cut to fit.
- **Fixed: `bearer_authenticator(resource=...)` needed pydantic, which wasn't declared.**
  It is a dependency now. Both frameworks already install it.
- Corrected in the docs: what an expired ticket costs, how soon a crashed upload is
  reported, when records are swept, and that a filename template needs `{id}`.

Check these when upgrading:

- If you pass `owner=None` to mean "anyone", leave it out or pass `ANY_OWNER`.
- If your sink can spend more than 60 seconds on one chunk, raise the destination's
  `timeout`.
- If you wrote your own store, `finish` must change only a record that is `issued` or
  `redeemed`, and return any other as it stands. It must return the record: `None` now means
  the record is gone, and the upload fails as `not_recorded`. The gateway now calls `finish`
  again after an error.
- If your monitoring catches exceptions from the upload route: an unexpected error while
  forwarding is now logged with its traceback and answered as `internal`, so it no longer
  reaches your middleware.

## 1.2.1 (2026-12-22)

Documentation only. The code is the same as 1.2.0.

- The README is about a third of its old length, with one example and a simpler diagram.
  What it no longer covers is in
  [guide/](guide).
- New: [Settings](guide/settings.md), a page with every option and its default.

## 1.2.0 (2026-12-22)

Support for the official MCP files extension, and a security fix that affects every
gateway. Nothing in the public API is removed or renamed.

- **Security fix: a very long filename could freeze the server.** Normalizing a filename
  takes time quadratic in a run of combining marks, and nothing bounded its length.
  Against a real server process, one upload with a 200 KB filename made every other
  client wait 2.1 s on 1.1.2, and 0.03 s now. It takes a valid ticket to do this. The
  library now reads only the last 4,096 characters of a filename.
- **Added: the official files extension, `io.modelcontextprotocol/files`**, in
  `mcp_upload.adapters.mcp_files` and `mcp_upload.adapters.fastmcp_files`. A client that
  supports it lets the user attach a file to a tool call and sends the bytes itself.
  `file_argument(destination)` marks the argument, `FilesExtension.receive` answers the
  first call with upload targets on the gateway and gives the tool its files on the
  second. `FilesExtension.downloads` offers files at your own URLs, and
  `require_downloads` refuses a client that can't take them. The extension is a draft. Over real sockets, 130 of 130 flows passed on each framework, with PUT and
  with form targets, and every commit at the backend matched the bytes sent.
- Not included: serving downloads from the gateway, and file data inside a call.
- The upload page, `ask_for_upload` and `files/authorizeUpload` still work. SEP-2631,
  which `files/authorizeUpload` comes from, closed in October 2026 in favor of the
  extension.
- `UploadGateway` gains the read-only properties `raw_uploads` and `retention`.
- **Fixed: the upload page behind a proxy that strips a path prefix.** With
  `base_url="https://example.com/tools"` and a proxy that removes `/tools`, the form
  posted to a path without the prefix. Over real sockets that got 404 on 1.1.2 and gets
  200 now. `curl` and other clients that post to the upload URL were not affected.
- **Fixed: two `Content-Type` headers at the backend** when a destination's own headers
  spelled it any other way than `Content-Type`. The backend now gets one, the file's.

## 1.1.2 (2026-10-05)

Consistency fix for gateways that check bearer tokens on uploads (`authenticate=`).
Ticket-only gateways, the default, are not affected.

- **Fixed: a valid token without a required scope got a different answer on the
  upload route.** The official SDK's MCP endpoint answers such a token with 403 and
  `WWW-Authenticate: Bearer error="insufficient_scope"` (RFC 6750 section 3.1). The
  upload route answered 401 `invalid_token`. It now answers 403 `insufficient_scope`
  with `WWW-Authenticate: Bearer error="insufficient_scope", error_description="Required scope: <first missing>", scope="<every required scope>"`
  and `details: {"reason": "insufficientScope", "required": [...]}`, still before the
  record is looked up or the ticket spent. In the `bearer_resource` stress scenario,
  against a real MCP server process whose settings require a scope, 50 uploads per
  bearer mode with the caller's own token minus that scope got 401 `invalid_token` on
  1.1.1 while the MCP endpoint gave the same tokens 403 `insufficient_scope`. On 1.1.2
  all 100 got 403 `insufficient_scope` from both routes. On both versions every one of
  those tickets stayed unspent, none of those bytes were committed, and the owners'
  uploads then completed.
- `mcp_upload.auth.InsufficientScope(required, missing=())`, a subclass of
  `TokenRefused`, is what `bearer_authenticator` now raises for a missing scope, and
  any authenticator can raise it. `TokenRefused(reason)` still answers 401
  `invalid_token`. A missing token is still 401 `auth_required`, a refused or expired
  token or one for another resource still 401 `invalid_token`, and another user's
  token still 403 `forbidden`. `ERROR_STATUS` gains `insufficient_scope: 403`.
- FastMCP 4.0.10's `JWTVerifier` and `StaticTokenVerifier` refuse a token without a
  required scope inside `verify_token`, so with them both routes answer 401
  `invalid_token`, as before. With a provider that leaves scopes to FastMCP's
  middleware, both routes now answer 403 `insufficient_scope`.
- The challenge carries no `resource_metadata`, as the gateway's other challenges do
  not, because the gateway is not told the protected resource metadata URL. The SDK's
  endpoint adds one built from `resource_server_url`.

## 1.1.1 (2026-10-05)

Security fix for gateways that check bearer tokens on uploads (`authenticate=`).
Ticket-only gateways, the default, are not affected.

- **Fixed: the upload route accepted tokens issued for another resource.** `mcp` 2.2
  added `AccessToken.resource` and `AuthSettings.validate_token_resource`, with which
  the MCP endpoint refuses a token issued for another resource (RFC 8707 audience
  binding). The upload authenticator in 1.1.0 called the same verifier but never
  compared the resource, so a token the MCP endpoint refused could still upload. In
  the new `bearer_resource` stress scenario, against a real MCP server process with
  `validate_token_resource=True` and 50 such uploads per bearer mode, 1.1.0 completed
  all 50 in both modes: their bytes reached the backend, each spent the owner's
  ticket, and the owner's own upload then failed. With a declared digest the bytes
  were refused (422) but the ticket was still spent. 1.1.1 refused all 100 with 401
  before the ticket was spent, committed none of their bytes, and the owners' uploads
  then completed.
- `authenticator(verifier, auth=settings)` in `mcp_upload.adapters.mcp` takes the
  server's `AuthSettings`, so the upload route is never looser than the MCP endpoint:
  `required_scopes` defaults to the settings' own, and with
  `validate_token_resource=True` a token whose `resource` is not `resource_server_url`,
  or that has none, is refused with 401 `invalid_token` and
  `{"reason": "wrongResource"}`. The URL comparison is the SDK's. `resource="https://..."`
  binds to another URL and `resource=False` turns the check off. Without `auth` the
  behaviour is as in 1.1.0.
- `bearer_authenticator(..., resource=...)` and FastMCP's `authenticator(..., resource=...)`
  take the binding explicitly. FastMCP's own default is unchanged, because its MCP
  route leaves the audience to the provider's `verify_token`, which the upload route
  already calls.
- On `mcp` 2.1, whose settings and tokens have neither field, nothing is bound by
  default, and an explicit `resource` refuses every token whose verifier does not
  report one.
- `mcp_upload.auth.TokenRefused(reason)` lets any authenticator answer 401
  `invalid_token` with its own reason.
- The tests and the stress MCP server set `validate_token_resource` explicitly, so the
  suite runs without the SDK's `MCPDeprecationWarning`. `bearer_resource` runs in the
  nightly stress job.

## 1.1.0 (2026-10-04)

Three features for the pattern the MCP Files Working Group is converging on, where a
tool returns an upload target and the client moves the bytes. An existing server
behaves as on 1.0.2 unless it opts in, with one fix to `ask_for_upload` noted below.

- **Bearer tokens on the upload endpoint.** `UploadGateway(authenticate=...)` checks a
  credential on every upload, before the record is looked up or the ticket spent. No
  token is 401 with `WWW-Authenticate: Bearer`, a refused or expired one is 401
  `invalid_token`, and another user's is 403 `forbidden`, each with a `reason` in
  `details`. With `ticket_in_url=False` the token is the only credential: the URL
  names the record by its id, every ticket needs an `owner`, and single use is enforced
  by the same atomic redemption through the hash the record stores, in all three
  stores. `mcp_upload.auth.bearer_authenticator` builds an authenticator from any
  `verify_token` verifier. `authenticator()` and `current_principal()` in both
  adapters tie it to the official SDK's `TokenVerifier` or FastMCP's auth provider, so
  an upload needs the same token as a tool call. Descriptors from such a gateway carry
  `"_meta": {"me.imaadkhan/upload-ticket": {"auth": "bearer"}}` and never a token. The
  upload page explains that a program sends the file instead of showing a form.
- **A machine-readable target for harnesses.** `ask_for_upload` still returns a
  URL-mode elicitation for a person, and its `input_required` result now also carries
  `{"me.imaadkhan/upload-ticket": {"targets": {"upload": {file, upload}}}}` in `_meta`,
  the same pair `files/authorizeUpload` returns. It sits on the result because the
  2026-07-28 schema gives URL elicitation params no `_meta`, and the official SDK drops
  it there. `ask_for_upload` takes `name`, `media_type`, `expected_size`,
  `expected_digest` and `raw` to declare the file first. An answer may prove the upload
  with the file's URI and digest in the `ElicitResult`'s `_meta`, and a mismatch returns
  `failed` with `proof_mismatch`. The same helper is now in
  `mcp_upload.adapters.fastmcp`. `mcp_upload.client` adds `upload_targets`,
  `send_file` and `upload_proof`, and `upload_file` takes `bearer` and `destination`.
- **Destination choice on `files/authorizeUpload`.**
  `UploadTicketExtension(..., destinations=[...])` lets a client name one of the listed
  destinations in the request's `_meta`. Any other name, a URL included, is -32602 with
  `{"reason": "destinationNotAllowed", "allowed": [...]}` and mints nothing. The list
  is advertised in the extension's settings. Without it, settings are unchanged.
- **Fixed:** a client that retried `ask_for_upload` before the upload finished got
  status `issued` and nothing to act on. It now gets the same request again for the
  same ticket. The request state carries the ticket for that, checked against the
  stored hash before use. Both frameworks seal request state with AES-GCM by default.
- **Also new:** `UploadGateway.resume`, the `authenticates` and `ticket_in_url`
  properties, the `UploadTarget` type, error codes `auth_required`, `invalid_token` and
  `forbidden`, and -32603 `ownerRequired` when a bearer-only gateway has no owner for
  an authorize request.

Live, with three new scenarios in `stress/run.py`. `bearer_auth`, in both bearer modes:
100 of 100 uploads with the owners' tokens completed with the right bytes, and 30
uploads with no token, a forged token or another user's token were refused before the
ticket was spent, with nothing committed, after which the owner completed all 30.
Bearer-only replay races of 50 concurrent uploads per record had one winner each, on
10 records in the memory store and 20 in SQLite. `headless_flow`, a real MCP server
process driven by the official SDK client as a harness with the same bearer token, 50
at once: 50 of 50 good flows, 10 of 10 early retries asked again, 10 of 10 wrong proofs
refused, 10 of 10 wrong tokens refused before the right one completed, and 80 of 80
backend commits matching the bytes sent. `destination_choice`: 40 of 40 uploads landed
in the destination asked for, and 15 of 15 requests for a destination not offered or a
URL were refused. Redis was not available for these runs, so the Redis race ran only on
fakeredis in the test suite.

Against 1.0.2 on the same harness, the full suite (Redis scenarios not run) and 3,000
fuzzed multipart bodies hold every invariant, the SEP-2631 flows pass 90 of 90 on
both versions (and on FastMCP for 1.1.0), and medians of three alternating throughput runs are unchanged: one 1 GiB
upload 886 and 880 MiB/s, 200 concurrent 735 and 739 MiB/s, one 512 MiB upload in
16 KiB frames 708 and 711 MiB/s.

## 1.0.2 (2026-10-04)

Two interop fixes, found by driving an independent SEP-2631 gateway, waygate 1.1.0,
against this library.

- **Fixed:** a file part sent with no `filename` parameter was refused with
  `missing_file`. waygate never sends one, and RFC 7578 says a filename SHOULD be
  sent, not MUST. A part under the file field with no filename is now the file, named
  `upload`. A part under any other name is still `unexpected_part`, two file parts are
  still `duplicate_file`, and an empty `filename=""`, which is what a browser sends
  when no file was chosen, is still `missing_file`.
- **Fixed:** media type parameters were dropped. `text/plain; charset=utf-8` was
  recorded, forwarded and returned as `text/plain`, so a client that compares the
  `mimeType` it gets back with the one it declared saw it change. The declared value
  is now kept as sent, in `mimeType`, in the Content-Type forwarded to the backend and
  in the `files/authorizeUpload` result. The accept list still matches on
  `type/subtype` alone. Parameters are held to a strict grammar (`token=token` or
  `token="quoted"`, printable ASCII only, 255 characters in all), and a value that
  fails it is `invalid_media_type`, or `invalidMimeType` on `files/authorizeUpload`.
- **Docs:** the guide notes that `files/authorizeDownload` is not served, so a tool
  whose results may reach a host that tries to download `mcp-file://` URIs should
  return file metadata without the `uri`.

Live against waygate 1.1.0, with no filename shim: 1 KB text, 16 KB binary with no
declared type, 1 MiB, 20 MiB and a `text/plain; charset=utf-8` upload each failed on
1.0.1 and completed on 1.0.2, with the stored bytes' SHA-256 equal to the source's.
Against 1.0.1 on the same harness, the full stress suite (Redis scenarios not run) and
3,000 fuzzed multipart bodies hold every invariant, and medians of three alternating
throughput runs are unchanged: one 1 GiB upload 888 and 888 MiB/s, 200 concurrent
750 and 748 MiB/s, one 512 MiB upload in 16 KiB frames 717 and 728 MiB/s.

## 1.0.1 (2026-10-03)

- **Fixed:** the upload page showed an empty progress bar before an upload started.
  The bar's style set it visible, which overrode the attribute that hid it.
- **Docs:** the README is now a short introduction with a diagram of both upload paths,
  a recording of the upload page and a table of what was tested and how. The reference
  material moved, unchanged in substance, into
  [guide/](guide). PyPI shows the
  README from the package metadata, so it updates only with a release.

## 1.0.0 (2026-10-03)

SEP-2631's `files/authorizeUpload`, a client, and a stability promise. The API is now
under semantic versioning; see "Stability" in the README.

- **`files/authorizeUpload`.** `UploadTicketExtension(gateway, destination=...,
  owner=...)` answers the proposal's method on the official SDK, and a twin in
  `mcp_upload.adapters.fastmcp_extension` does on FastMCP 4. The declared size, digest
  and type become the ticket's exact limits, and violations return -32602 with the
  proposal's machine-readable data. Without arguments the extension behaves as before.
- **`mcp_upload.client.upload_file`** hashes a file, authorizes it, streams it to the
  descriptor and returns the file URI. **`resolve_file`** turns that URI, in a tool
  argument, into a completed, owned and claimed upload.
- **`UploadGateway.destination(name)`**, a public accessor for adapters.
- **Fixed:** with `RedisStore(server_clock=True)`, a replica whose clock ran ahead still
  refused tickets with its own clock before Redis could judge them. The gateway now
  leaves expiry to such a store.
- **Nightly stress job** (`.github/workflows/stress.yml`) runs the end-to-end scenarios,
  the multipart fuzz and the SEP-2631 flows against real sockets and a real Redis, and
  `stress/check.py` fails it on any broken invariant.
- **Docs:** a threat model in `SECURITY.md`, and the measurements below.

Live, on both frameworks: 50 concurrent authorize, upload and tool-call flows completed
with the right SHA-256, and every mismatched, oversize, repeated or other-owner flow
was refused, 90 of 90 per framework. Against 0.6.0 the full suite shows no regression.

**Since 0.3.0**, measured on one machine with the same harness, medians of three
alternating runs where marked:

| | 0.3.0 | 1.0.0 |
|---|---|---|
| 64 MiB part header, `max_size` 1 MiB | completed, gateway at 4,305 MB | refused after 2 MiB, 56 MB |
| 32 slow clients vs 40 honest uploads | 0 honest completed, slots held forever | 28 completed, slow clients cut at 35 s |
| Burst against `max_in_flight=8` | 64 at the backend at once | 8 |
| 3,000 randomized multipart bodies | 389 completed with wrong bytes | 0 |
| 100 uploads with an epilogue | 0 completed | 100 |
| Declared digest, owners, claim, crash recovery | not available | 0 wrong bytes, 0 leaks, 1 winner per claim, abandoned after 33 s |
| SQLite-backed uploads, 400 at once | 175/s, p99 2,268 ms | 745/s, p99 534 ms |
| SQLite ticket issue | 1,655/s | 11,434/s |
| Redis round trips per upload | 7 | 3 |
| One 1 GiB upload (median) | 999 MiB/s | 878 MiB/s |
| 200 concurrent uploads (median) | 759 MiB/s | 734 MiB/s |

The throughput cost arrived in 0.3.1 with the body bounds, the slow-client watchdog
and RFC 2046 framing, and has been flat since: 884, 879, 877, 883 and 877 MiB/s from
0.3.1 to 1.0.0.

## 0.6.0 (2026-10-03)

Integration features: uploads into the server's own code, raw-body uploads, and a
browser page with progress. Nothing changes for an existing server unless it opts in.
Checked with three new end-to-end scenarios in `stress/run.py` and with headless Chrome
against the page. Against 0.5.0 the full suite shows no regression: one upload at 869
MiB/s against 868, 200 concurrent at 732 against 738, SQLite-backed uploads at 739/s
against 744, medians of three alternating runs, and every invariant held.

**Added**

- **Function destinations.** `Destination(name=..., sink=fn)` registers an async
  function instead of a `url`; exactly one of the two is required. The function gets an
  `IncomingFile` (record id, sanitized filename, checked media type, declared size and
  digest) and iterates it for the bytes. Iteration ends normally only after the whole
  request validated, including the declared size and digest. On any failure the next
  read raises `UploadAborted` with the error code, so a sink that commits after its
  loop cannot commit a bad upload. A sink that raises fails the upload as `sink_failed`
  (502, never echoed); one that returns before the end fails it as
  `upstream_closed_early`. Once the body has stopped arriving, the sink has the
  destination's `timeout` to return. Live: 50 of 50 concurrent uploads of up to 4 MiB
  committed with the exact bytes into an in-process sink.
- **Filesystem sink.** `mcp_upload.sinks.filesystem(directory, name_template=...,
  overwrite=False, fsync=True)` writes to a `.upload-*.part` file in the directory
  (mode 0600), syncs it, and links or renames it into place only after a normal end,
  then syncs the directory. On any failure the temporary file is deleted. It never
  replaces an existing file unless asked, refuses names outside its directory, and does
  its file work on its own thread pool. Live: 50 of 50 concurrent uploads written with
  the exact bytes; in a mixed run of 20 honest uploads, 10 clients that vanished
  mid-body, 10 oversize bodies and 10 wrong declared digests, the 20 honest files were
  written correctly, none of the 30 failures left a file, and no temporary file
  remained.
- **Raw-body uploads.** `UploadGateway(raw_uploads=True)` also accepts a POST or PUT
  whose body is the file. The media type is the Content-Type, held to the same token
  grammar and accept list, and checked before the ticket is spent. The filename comes
  from `Content-Disposition` (RFC 8187 `filename*` first) or a `filename` query
  parameter. Every existing limit applies, and the declared length is held to
  `max_size` exactly. URL-encoded forms are never taken as files. Off by default, with
  the old behaviour unchanged. `describe(issued, raw=True)` returns a PUT transfer
  descriptor with no `multipart` key. Live: 30 of 30 raw uploads completed with the
  right bytes and names; oversize, wrong-digest, wrong-type, URL-encoded and vanished
  uploads were all refused, the header-only refusals left their tickets unspent, and
  nothing refused was committed.
- **Upload page progress.** The form now has drag and drop, a progress bar and an
  in-place result, from one inline script admitted by a per-response CSP nonce. The
  policy is otherwise unchanged apart from `connect-src 'self'`, there are no inline
  handlers, and the plain form still posts with scripts off. In headless Chrome the
  script ran with no CSP violation, reported progress through a throttled 24 MiB
  upload, and showed both a completed upload and a `too_large` refusal.
- **`sink_failed`** in `ERROR_STATUS`. `IncomingFile`, `UploadAborted` and `Sink` are
  exported from the package root.

**Changed**

- `Destination.url` is now optional (it is `None` for a sink). Positional construction
  as `Destination(name, url)` still works.
- The SQLite statements are plain string literals, which clears a static-scan false
  positive that failed CI on the 0.5.0 commit. The statements are byte-identical.

## 0.5.0 (2026-10-03)

Speed and scale in the stores, and hooks for what happens after an upload. Measured
against 0.4.0 with the end-to-end harness, which gained scenarios for small client
frames, store-backed upload rates, two gateway processes sharing one Redis or one
SQLite file, and the completion hook. Every invariant held on both versions.

**Upgrading a fleet:** `RedisStore` has a new key layout. It reads records written by
0.4.0, but 0.4.0 cannot read records written by 0.5.0. During a rolling upgrade, run
the new replicas with `legacy_layout=True` until no 0.4.0 replica is left. Live: with
the flag, uploads, status and claims worked 20 of 20 in both directions between a
0.4.0 and a 0.5.0 replica; without it, tickets issued on 0.5.0 are unknown to 0.4.0.

- **SQLite store.** One connection per thread on a small pool of its own, pragmas set
  once, writes serialized within a process, and the record cap kept by a trigger
  instead of a `COUNT(*)` on every insert. Issuing runs at 11,648 tickets/s against
  1,627, and 64 concurrent redemptions at 24,799/s against 6,191. Through the gateway,
  400 concurrent uploads backed by SQLite completed at 744/s against 500, with p99
  latency 534 ms against 794 and a third of the gateway CPU. New `aclose()`.
- **Redis store.** Looking up, redeeming and finishing an upload are one round trip
  each, three per upload against six. Every script touches one key, so the layout
  suits Redis Cluster (not tested on a cluster). `server_clock=True` checks expiry
  against Redis's clock for replicas whose clocks drift. Two gateway processes on one
  Redis: 200 tickets issued on one and uploaded to the other all completed, 100
  simultaneous posts of one ticket to both had one winner each, and so did claims. A
  status lookup on a replica that never saw the record now takes two round trips.
- **`on_complete`** is awaited with the final record of every redeemed upload after
  the response has gone out. Live: 150 completed and 50 failed uploads produced
  exactly 150 and 50 calls, and a hook taking 50 ms did not change upload latency.
- **OpenTelemetry** traces and metrics when the API is installed and an SDK is
  configured. No-ops otherwise. New `otel` extra.
- **README:** the Redis example now uses a blocking connection pool. With redis-py's
  default pool, 300 of 400 simultaneous uploads failed with 500 on every version.

Throughput is unchanged: one upload at 875 MiB/s against 887, and 200 concurrent at
738 against 737, medians of three alternating runs. Joining small reads before
forwarding was tried during development and dropped: no gain with 16 KiB client
frames, and 30 to 45 percent more memory.

## 0.4.0 (2026-10-03)

Conformance with SEP-2631's shapes, and the pieces a multi-user server needs. Measured
against 0.3.1 with the end-to-end harness, which gained eight scenarios for this
release. None of the existing scenarios regressed: one upload streams at 858 MiB/s
against 878, and 200 concurrent ones at 740 against 747, within run-to-run noise.

**Breaking**

- **Digests are base64url.** `FileValue.digest.value` was hex. SEP-2631 specifies
  base64url without padding, and a client following it saw a mismatch.
- **`Store` gained `claim`.** A custom store must implement it.

**Added**

- **Declared size and digest.** `issue(expected_size=..., expected_digest=...)` takes
  what `files/authorizeUpload` carries. Bytes that do not match are refused with
  `size_mismatch` or `digest_mismatch` (422) before the backend sees the end of the
  body. Live: 100 of 100 wrong digests and 50 of 50 wrong sizes refused, none
  committed, and 100 of 100 matching uploads completed with the right bytes.
- **Owners.** `issue(owner=...)` binds a record to a user, and `status` and `claim`
  with a different owner report it as unknown. Live: 50 of 50 lookups by another user
  saw nothing, and none of their claims won.
- **`claim`.** Takes a completed upload for use exactly once, atomically in every
  store. Live: 20 concurrent claims on each of 50 records produced exactly one winner
  per record on the memory and SQLite stores, and 50 concurrent claims produced one
  winner on a real Redis 8.
- **Machine-readable `details`** on every failure that has them, in the response and
  in status, for example `{"reason": "maxSizeExceeded", "maxSize": 1000}`.
- **`abandoned`.** A record left `redeemed` by a process that died now reads as
  `failed` with error `abandoned` once `upload_timeout` plus 30 seconds has passed.
  Live: a gateway killed mid-upload left its record `redeemed` forever on 0.3.1, and
  `abandoned` 33 seconds after restart on 0.4.0.

**Fixed**

- **Redis `finish` could recreate a swept record** as a key with no TTL. The check and
  the write are now one Lua script.
- **Filenames** are normalized to NFC, lose invisible format characters such as the
  right-to-left override that made `invoice\u202egpj.exe` display as
  `invoiceexe.jpg`, and are cut to 255 bytes of UTF-8, not 255 characters, keeping a
  short extension.
- **SQLite databases from earlier versions** gain the new columns on open. Live: a
  0.3.1 database kept its completed record, and its unused ticket redeemed correctly.

## 0.3.1 (2026-10-03)

Security, integrity and robustness fixes, each measured against 0.3.0 on the same
machine with the new end-to-end harness and framing fuzz in `stress/`. Upgrading is
recommended.

- **Uploads could complete with the wrong bytes.** When the text after the closing
  delimiter repeated the delimiter, and for some binary epilogues, the extra bytes were
  appended to the file sent to the backend while the upload reported success, with a
  digest of the wrong bytes. In 3,000 randomized bodies, 398 completed this way on
  0.3.0 and none on 0.3.1.
- **Part headers are bounded.** The multipart parser buffers a part's headers whole, at
  a cost that grows faster than their size, and `max_size` only counted file bytes. One
  holder of a valid ticket could send a 64 MiB header with no `Content-Length` and take
  the gateway past 4 GB of memory while the upload reported success. Non-file data in
  the body is now capped at 512 KiB (`part_headers_too_large`).
- **Slow clients are cut off.** A client sending a byte every few seconds held its slot
  and a backend connection indefinitely, so 32 of them shut out every honest upload.
  An upload is now refused with `too_slow` when it delivers under 64 KiB within 30
  seconds of waiting on the client, and with `upload_timeout` after an hour. Time spent
  waiting on a slow backend is not counted. See `stall_timeout`, `stall_min_bytes` and
  `upload_timeout`.
- **`max_in_flight` holds under bursts.** The slot was counted after the store lookup,
  so a burst passed the check together: with a cap of 8, 100 uploads reached the
  backend at once in an unpaced burst. The slot is now taken before the first await.
  The default is now 100 instead of unlimited, and the default HTTP client is sized to
  it. Before, the client's hidden pool of 100 queued uploads after their tickets were
  spent: with a cap of 250, only 100 reached the backend at once, and now all 250 do.
- **Preambles and epilogues are accepted.** RFC 2046 allows text before the first
  delimiter and after the last. The parser rejected both, so an upload followed by a
  single trailing CRLF failed as `truncated`: 100 of 100 such uploads failed on 0.3.0,
  none on 0.3.1. The epilogue is now ignored, read to at most 64 KiB.
- **Early refusals reach the client.** A refusal sent before the body was read closed
  the socket with unread data, and the reset could destroy the response, so a client
  saw "connection reset" instead of 503 or 413. Up to 1 MiB is now read after the
  response is sent. In the slow-client run, honest uploads that ended in a connection
  error instead of a status fell from 37 of 40 to 8 of 40. Bodies much larger than
  1 MiB can still see a reset.
- **Per-ticket `accept` cannot widen the destination's list.** It replaced the list, so
  an `image/*` destination took a `.exe`. A type outside the destination's list now
  raises `ValueError`, and an empty list means the destination's own.
- **`ttl` is validated.** `ttl=timedelta(0)` silently became fifteen minutes, and a
  `ttl` longer than the retention let a record vanish while still redeemable. Both now
  raise `ValueError`, as do a negative `max_size` and nonsensical gateway settings.

The cost, on loopback: one upload streams at 911 MiB/s against 1,000 before, and 200
concurrent uploads at 760 MiB/s against 785. Most of it is the scan for the closing
delimiter, which is what makes the epilogue handling correct. Peak memory with 200
concurrent uploads is about 15% higher, because all 200 now stream at once where the
old hidden pool let 100 through.

## 0.3.0 (2026-10-03)

- **The `fastmcp` extra now requires FastMCP 4.x** (`fastmcp>=4,<5`). FastMCP 4.x builds
  on the official SDK 2.x, so the `mcp` and `fastmcp` extras can now be installed
  together. FastMCP 3.x is no longer supported.

## 0.2.0 (2026-09-09)

- **`RedisStore`**, for a server running behind a load balancer, where an upload almost
  never arrives at the replica that issued the ticket. Redemption is a Lua script,
  because no single Redis command does compare-and-swap on a hash field. Install with
  the new `redis` extra and import it explicitly from `mcp_upload.redis_store`, so
  `import mcp_upload` never requires `redis`. The key TTL is the retention window and
  never the redemption deadline, and the script writes only the status and timestamp
  fields, never the record as a whole. Its tests run against fakeredis locally and
  against a real Redis service in CI.
- **`UploadTicketExtension`**, which advertises `me.imaadkhan/upload-ticket` under
  `ServerCapabilities.extensions` so a client can discover that a server takes files.
  Reverse-DNS prefix per SEP-2133. It contributes no tools and intercepts nothing, so
  uploads behave the same whether or not it is declared.

## 0.1.3 (2026-08-31)

Documentation only. No code changes, no API changes.

- The README now separates two claims that the upload ticket pattern gets credited
  for. A backend that already issues presigned upload URLs keeps file bytes off the
  application server, which is a different hop from the tool interface this library
  addresses. A tool wrapping such a backend still takes base64 in an argument. Stated
  in the problem section and added as an entry to the alternatives comparison, along
  with the note that the gateway stays in the byte path deliberately.

## 0.1.2 (2026-08-31)

Hardening release after a security review. No API removals.

- The declared media type of the file part is validated against the RFC 7230 token
  grammar and capped in length before it becomes a backend request header or a record
  field. A bad value is refused with `invalid_media_type` (400).
- New `max_in_flight` option on `UploadGateway`. Beyond the cap a request gets
  `too_many_uploads` (503) with `Retry-After`, before its ticket is touched.
- `SqliteStore` gains `max_records` (default 100,000) with the same sweep-then-refuse
  behaviour as the in-memory store.
- The browser page sends `Content-Security-Policy` and `X-Frame-Options: DENY`.
- The library logs through the `mcp_upload` logger: record ids, destinations and
  outcome codes. Never the ticket or the upload URL, and a test asserts it.
- Supply chain: GitHub Actions pinned to commits, read-only workflow tokens, a
  committed `uv.lock` installed with `--locked` in CI, the build backend pinned,
  a known-vulnerability audit and a static security scan on every push, Dependabot
  for the lockfile and the action pins, and `SECURITY.md`.

## 0.1.1 (2026-08-31)

No code changes. The README published to PyPI now matches the repository: the
tokenizer note says Claude's counts were not measured rather than asserting they run
higher, and a provenance section carries the AI disclosure, credits SEP-2631 by Casey
Chow for the wire shapes, and names the implementers who arrived at the pattern
independently.

## 0.1.0 (2026-08-31)

First release. Targets MCP protocol revision 2026-07-28.

- Upload tickets: 256-bit secrets stored only as their SHA-256, naming a record that
  moves from issued to redeemed to completed or failed and survives redemption. Two
  clocks per record: a redemption deadline and a retention deadline.
- Stores: an in-memory store with a record cap, and a SQLite store. Both redeem
  atomically, checked with fifty concurrent redemptions and one winner. A six-method
  `Store` protocol for anything else.
- Destinations come from a registry declared by the server author. Tools pick one by
  name. No API accepts a URL from a tool argument.
- The upload endpoint. Header-only checks run before the ticket is touched, then the
  atomic flip, then the multipart body streams through a bounded queue to the
  destination with nothing on disk. Size limits are enforced on the bytes seen, not
  on `Content-Length`. Exactly one file part is accepted. The end of the upstream
  body is held until the whole request has parsed. A `GET` on the ticket URL renders
  a browser upload form.
- Wire shapes in the vocabulary of the MCP file transfer proposal (SEP-2631):
  `AwaitingUpload`, `FileTransferDescriptor`, `FileValue`, `UploadStatus`.
- Adapters for the official SDK (`mcp` 2.x) and FastMCP (`fastmcp` 3.x), one
  registration call each. `ask_for_upload` for URL-mode elicitation through the
  multi-round-trip flow on the official SDK.
- Examples: a stub backend, an MCP server with `request_upload`,
  `request_upload_interactive` and `check_upload`, and a Python client.
- Written with AI assistance (Claude Code) under human direction and review.
