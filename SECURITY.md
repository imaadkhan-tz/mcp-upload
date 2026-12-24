# Security

## Reporting a vulnerability

Use GitHub's private vulnerability reporting on this repository: the Security tab,
then "Report a vulnerability". Please do not open a public issue for anything that
could be exploited before it is fixed. You will get a first reply within a week, and a
fix or a clear answer as soon as the problem is understood.

## Supported versions

The latest release on PyPI. Fixes are not backported.

## What the library guarantees

By default the upload endpoint is protected by the ticket alone. That is safe because
the ticket is 256 bits from the operating system's random source, stored only as its
SHA-256, accepted exactly once (enforced atomically in the store), expiring in minutes,
bound to one destination the server author registered, and useless for reading the
file back. It tells its holder only whether it was used and how that ended.

A gateway built with `authenticate` also requires a bearer token, checked by the
server author's verifier before the record is looked up or the ticket spent. With
`ticket_in_url=False` the token is the only credential: the URL names the record by its
public id, every record has an owner, only a token whose principal is that owner can
upload, and single use is enforced by the same atomic redemption, through the hash the
record stores. Built from the server's auth settings, the authenticator also holds a
token to the same audience as the MCP endpoint: with the SDK's
`validate_token_resource=True`, a token issued for another resource (RFC 8707) is
refused on uploads as it is on MCP requests.

Beyond that, the library refuses requests that cannot carry a file before the ticket
is touched, enforces the size limit on the bytes it receives rather than on the
declared length, accepts exactly one file part with a valid media type and a sanitized
filename, streams to the destination without writing to disk, holds the end of the
backend request until the whole upload has validated, never echoes a backend response,
and never lets a tool argument become a URL, host or path.

## Threat model

Who can reach what, and what each of them can do:

| Actor | Has | Can | Cannot |
|---|---|---|---|
| Anyone on the network | The endpoint URL | Fetch the upload page, send requests | Guess a ticket (256 bits), learn anything from refusals beyond an error code. With `authenticate` set, learn whether a ticket or record exists without a valid token |
| Holder of a valid ticket, usually the user or an agent acting for them | One upload URL | Upload one file to the one destination the ticket names, within its size, type and digest limits | Upload twice, choose the destination, read any file back, exhaust memory with oversized part headers, keep a slot after it stalls |
| Holder of an upload URL in bearer-only mode, such as anyone who read a transcript | A record id | Nothing without the owner's token | Upload, since the URL carries no secret |
| Holder of a token issued for another service by the same authorization server, in either bearer mode | A token the shared verifier accepts, whose resource is not this server | Nothing, when the authenticator is built from settings with `validate_token_resource=True` or given `resource` | Upload or spend a ticket: 401 `invalid_token`, `wrongResource` |
| Holder of a valid token for this server without a scope it requires, in either bearer mode | A token the MCP endpoint refuses with 403 `insufficient_scope` | Nothing, when the authenticator has the server's required scopes | Upload or spend a ticket: 403 `insufficient_scope`, `insufficientScope` |
| Another authenticated user, in either bearer mode | Their own valid token, and a URL or record id | Learn from a 403 that the record exists (ids are 72 random bits) | Upload to a record owned by someone else, spend its ticket |
| Holder of the owner's token in bearer-only mode | The token and the record id | Upload one file to that record | Upload twice: fifty concurrent attempts have one winner |
| A tool caller (often the model) | Tool arguments | Ask the server for a ticket, pass a file URI to a tool | Name a URL, host or path to stream into; use another owner's file when owners are set |
| A client of `files/authorizeUpload` with `destinations` offered | Request `_meta` | Pick one of the destination names the server offers | Name any other destination, or a URL, host or path |
| Another user of the same server | Record ids seen in transcripts | Nothing, when tickets carry an `owner` | Read another owner's status or claim their file |
| The backend or a sink | The bytes it receives | Accept or refuse an upload | Have its response text echoed to the uploader |

Every defence in that table has a scenario in `stress/run.py` that attacks it over real
sockets: header bombs, slow clients, bursts past the concurrency cap, replayed and
racing tickets, mismatched digests, other owners, a gateway killed mid-upload, malformed
and randomized multipart framing, and failing clients and backends in one mixed run.
The bearer modes have their own: missing, forged and other users' tokens, tokens
issued for another resource and tokens without a required scope against a real MCP
server that refuses them, bearer-only replay races on the memory and SQLite stores and
on Redis when one is reachable, headless flows against a real MCP server process, and
destinations a client was not offered. A nightly CI job runs the ones that do not
depend on timing and checks their invariants.
The timing-based ones (slow clients, a gateway killed mid-upload, the connection pool
ceiling) run in the before-and-after comparisons for each release.

## What it does not guarantee, and what a deployment must do

- **Transport security.** The ticket travels in the URL, and in bearer modes a token
  travels in a header. Serve the endpoint over TLS only. Set `base_url` to an `https`
  origin.
- **The token verifier.** In bearer modes the gateway trusts what `authenticate`
  returns. Build it from the same verifier, required scopes and token audience that
  guard the MCP route: on the official SDK, `authenticator(verifier, auth=settings)`.
  Without the settings, or with `validate_token_resource` unset or `False`, the
  token's audience is checked only if your verifier checks it. A verifier that sets no subject makes every user of one OAuth client the same
  principal, unless you pass a `principal` function that tells them apart.
- **Rate limiting.** The library caps concurrent uploads per process with
  `max_in_flight` (100 by default) and refuses beyond it with 503. The cap is shared by
  every user. A client that stalls is cut off, but one that sends just over 64 KiB every
  30 seconds, about 2.2 kB/s, keeps its slot for up to `upload_timeout`, an hour by
  default. So someone with enough tickets can fill the cap cheaply, unless you set
  `max_in_flight_per_owner` on the gateway and `max_open_per_owner` on the store. Both are
  off by default and count only tickets issued with an `owner`, except that with
  `authenticate` a running upload without one counts for the token's user. Limits on uploads
  over time, a cap across processes and request-size limits at the reverse proxy are yours to
  configure.
- **Owners.** Pass `owner` when you issue tickets on a server with more than one user.
  Without it, anyone who learns a record id can read that file's name, size and
  digest. Pass it to `status`, `claim` and `resolve_file` too. A call that leaves it out
  checks nothing, and one that passes `None`, as for a request with no token, sees only
  records issued without an owner. Before 1.3.0 `None` also checked nothing.
- **Destinations.** A destination is an address inside your network that the server
  will stream client-supplied bytes to. Register only endpoints built to receive
  uploads. Nothing a client sends can change which destination is used, but the
  destination itself is your choice.
- **Content.** The declared media type is checked against the accept list. The bytes
  are not inspected. If the backend must not receive certain content, the backend has
  to check.
- **Resources.** Each process streams at most `max_in_flight` uploads at once, refuses
  a body with more than 512 KiB that is not file data, and cuts off clients that stall
  or run past `upload_timeout`. Limits across processes belong at your proxy.
- **Logs.** The library logs record ids, destination names, outcome codes and, when a
  backend fails, its HTTP status or the network error. It never logs the ticket, a token or
  what a backend answered. An exception your own code raises (a sink, a store, an
  authenticator, `on_complete`) is logged as it is, so keep secrets out of its text. Your
  access logs will contain the ticket URL. Scrub the path or accept that a leaked log yields
  tickets that work once and expire, in fifteen minutes by default and in up to two thirds
  of `state_ttl` for the files extension. In bearer-only mode the URL holds no secret. Keep
  `Authorization` out of your logs.

## Supply chain

Releases are published from this repository's `publish.yml` workflow through PyPI
trusted publishing, so no publishing token exists to steal, and PyPI holds provenance
attestations for every file. Actions are pinned to commit SHAs, dependencies are
resolved from a committed lockfile in CI, and every CI run audits the locked
dependencies against known-vulnerability databases.
