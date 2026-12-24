# Deploying it

What a deployment has to supply that the library cannot, what changes with bearer
tokens and destination choice, and where to report a vulnerability. Back to the
[README](../README.md).

## What to supply

What the library cannot do for you.

- **TLS.** The ticket travels in the URL, or a bearer token in a header. Serve the
  endpoint over HTTPS only and set `base_url` to the `https` origin clients will use.
- **Limits.** `max_in_flight` (100 by default) caps concurrent uploads per process.
  Each one holds a parser, a queue and a backend connection, and beyond the cap a
  request gets 503 with `Retry-After` before its ticket is touched. The default HTTP
  client is sized to the same number. If you pass your own, give its pool at least
  `max_in_flight` connections, or uploads queue for a connection after their tickets
  are spent. Slow clients are cut off by `stall_timeout` and `stall_min_bytes` and long
  ones by `upload_timeout`. Per-client rate limiting and a request size ceiling still
  belong at your reverse proxy. The cap is shared by everyone: a client that sends just
  over `stall_min_bytes` in every `stall_timeout` (about 2.2 kB/s with the defaults) keeps
  its slot until `upload_timeout`. On a server with more than one user, set
  `max_in_flight_per_owner`, see [Limits for each user](usage.md#limits-for-each-user).
- **Records.** `MemoryStore` and `SqliteStore` cap the number of records they hold
  (`max_records`). When full they delete records past [`retention`](settings.md), then
  unused tickets that expired or were withdrawn, and refuse new tickets if that frees
  nothing. A record of an upload stays until `retention` has passed. `max_open_per_owner`
  keeps one user from filling the store with unused tickets. One can still fill it with
  finished uploads, so limit how many a user can make in that time.
  `RedisStore` has no cap: each key expires after `retention`, and `maxmemory` on the
  server is the ceiling.
- **Destinations.** A destination is an address inside your network, or a function
  in your process, that the server streams client-supplied bytes to. Register only
  endpoints and sinks built to receive uploads. `Destination.headers` is where a
  backend credential goes if one is needed. It stays in memory and is never logged or
  returned. A sink runs in the server's event loop: anything blocking belongs in a
  thread, as the filesystem sink does.
- **Your public host name, on the official SDK.** `streamable_http_app()` accepts only local
  names in the `Host` header unless told otherwise. Behind a proxy or tunnel that passes
  yours on, every MCP request gets 421 `Invalid Host header`. Name it:

  ```python
  from mcp.server.transport_security import TransportSecuritySettings

  app = mcp.streamable_http_app(
      transport_security=TransportSecuritySettings(
          allowed_hosts=["mcp.example.com"],
          allowed_origins=["https://mcp.example.com"],
      )
  )
  ```

  Requests from a web page carry an `Origin`, so list the origins of any that call your
  server. The upload links don't go through this check, and FastMCP's `http_app()` accepts
  any host by default.
- **A proxy that lets uploads through.** nginx refuses bodies over 1 MB unless told
  otherwise. It also saves each upload to its own disk before the gateway sees any of it,
  so the gateway can't refuse one early or notice a slow client. Set this for the upload
  path:

  ```nginx
  client_max_body_size 0;         # no limit here, so set max_size on every destination
  proxy_request_buffering off;    # pass the bytes on as they arrive
  proxy_http_version 1.1;
  proxy_read_timeout 90s;         # longer than the destination's timeout
  ```

  Caddy needs no settings for this.
- **Shutdown.** Call `await gateway.aclose()` when the server stops, then the store's
  `aclose()` if it has one. It waits up to 15 seconds for uploads to end and be recorded.
  Set a limit on how long the server waits for uploads, such as uvicorn's
  `timeout_graceful_shutdown`, because by default uvicorn waits until each one is done.
  Put the calls in the app's lifespan. FastMCP's `run()` exits on SIGTERM before the
  lifespan you gave the server has ended, so serve `mcp.http_app()` with uvicorn yourself.
- **Logs.** The library logs through the `mcp_upload` logger: record ids, destination
  names and outcome codes, never the ticket or the upload URL. When a backend fails it
  also logs the HTTP status or the network error. What the backend answered is never
  logged, so look for the reason in the backend's own log. An exception your own code
  raises (a sink, a store, an authenticator, `on_complete`) is logged as it is, so keep
  secrets out of its text. Your access logs will hold the ticket URL, so scrub the path or
  accept that a leaked log yields tickets that work once and expire, in fifteen minutes by
  default and in two thirds of `state_ttl` for the files extension. httpx logs the full
  URL of every request to a backend at INFO, so raise the `httpx` logger to WARNING if a
  destination's URL holds a secret. Printing an `Issued`, a `Destination` or a `Download`
  leaves out what could be a credential, but what `describe` and `FilesExtension.receive`
  return can have upload URLs in it, so don't log that.

## Bearer tokens on uploads

A gateway built with `authenticate` checks a bearer token on every upload, and with
`ticket_in_url=False` the token is the only credential. See
[Requiring a bearer token](usage.md#requiring-a-bearer-token)
for the modes. What changes for a deployment:

- **Use the server's own verifier and settings.** Build the authenticator from the
  same token verifier or auth provider that guards the MCP route, with the same
  required scopes, so a token that cannot call a tool cannot upload either. On the
  official SDK, pass the server's `AuthSettings` as `authenticator(verifier, auth=...)`.
  Since 1.1.2 a valid token without a required scope gets the MCP endpoint's answer on
  the upload route too: 403 `insufficient_scope` with the required scopes in the
  challenge, before the ticket is spent. 1.1.1 answered 401 `invalid_token`.
- **The same token audience as the MCP endpoint.** With
  `validate_token_resource=True` in those settings, the MCP endpoint refuses a token
  issued for another resource (RFC 8707), and since 1.1.1 the upload route refuses it
  too, with 401 `invalid_token` and `{"reason": "wrongResource"}`, before the ticket is
  spent. On 1.1.0 the upload route accepted such a token. Set the flag explicitly:
  `mcp` 2.2 warns when it is unset, and says 3.0 will default it to `True`. If your
  verifier checks the audience itself, as FastMCP's JWT verifier does with
  `audience=`, set it to `False` and the upload route gets the same check through the
  verifier.
- **Forward the Authorization header.** A proxy or gateway in front of the upload path
  must pass `Authorization` through, as it does for the MCP route.
- **Owners are mandatory in bearer-only mode.** Issue every ticket with
  `owner=current_principal()` and give the extension an `owner` resolver. A token
  whose verifier sets no subject identifies a client app, not a user, so pass a
  `principal` function that picks a user claim in that case.
- **People cannot upload in these modes.** The upload page explains that the program
  that asked for the file sends it. Keep a ticket-only gateway for flows where a
  person opens the link.
- **Logs get simpler.** With `ticket_in_url=False` the upload URL carries the record
  id and no secret, so access logs no longer hold a usable credential. The bearer token
  travels in a header, which most access logs leave out. Check that yours do.
- **Sender-constrained tokens.** A DPoP proof is bound to a URL and method, so a token
  that requires DPoP will not verify on the upload URL unless your verifier checks a
  proof made for it. Plain bearer tokens work as they do on the MCP route.

## Letting clients choose a destination

`UploadTicketExtension(..., destinations=[...])` lets a client pick one of those names
for `files/authorizeUpload`. List only destinations that any caller of the method may
write to, since the choice is the client's. The owner check, the size and type limits
and the closed registry all still apply, and a client can only send a name.

## Several replicas

Running several replicas behind a load balancer needs `RedisStore`, and a rolling
upgrade from 0.4.0 needs `legacy_layout=True`. Both are covered in
[The stores](ticket.md#the-stores).
Why the ticket alone is enough to authorize an upload is in
[The ticket](ticket.md#the-ticket).

## Security

Vulnerabilities go through GitHub's private reporting on this repository. See
[`SECURITY.md`](../SECURITY.md), which
also has the threat model: who can reach the endpoint, what each of them can do, and
what a deployment must do.
