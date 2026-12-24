# Testing it

What was attacked and what happened, how to run the test suite, the end-to-end stress harness behind the measurements in the
changelog, the nightly job that runs it, and how to compare two versions. Back to the
[README](../README.md).

## What was attacked, and the results

Each guarantee below was attacked with [the stress harness](#the-stress-harness), mostly over
real sockets with the gateway, a backend and the load in separate processes. Measured
on one machine:

| Guarantee | Attack | Result |
|---|---|---|
| Part headers cannot exhaust memory | A 64 MiB part header, `max_size` 1 MiB | Refused after 2 MiB, gateway at 56 MB |
| A stalled client is cut off | 32 clients sending one byte every 5 s against 40 honest uploads | 28 honest uploads completed, slow clients cut at 35 s |
| The concurrency cap holds | A burst against `max_in_flight=8` | 8 at the backend at once |
| One user can't use up what the others need | One user asks for 400 tickets at once and sends 10 slow uploads, against 20 others, with both [limits](usage.md#limits-for-each-user) set | On each store the one got 10 tickets and ran 4 uploads, and the others got all 20 of theirs |
| A completed upload has exactly the bytes sent | 3,000 randomized multipart bodies | 0 completed with wrong bytes |
| Bytes that differ from a declared size or digest are never committed | 100 wrong digests and 50 wrong sizes | All refused, none committed |
| Another user cannot see or claim your file | 50 lookups by another user, and their claims | 0 leaks, no claim won |
| A ticket is redeemed once and a file is claimed once | 100 simultaneous posts of one ticket to two gateway processes sharing one Redis, and concurrent claims | One winner each |
| A crashed upload still gets an answer | A gateway killed mid-upload, with `upload_timeout` set to 2 s and the destination's `timeout` to 5 s | `abandoned` 37 s after the upload began. It takes both plus 30 s, so about an hour with the defaults |
| A finished upload is recorded even if the store is down | Redis gone for 5 s as 50 uploads end | 50 recorded, 50 `on_complete` calls |
| A lost Redis reply refuses nobody | 200 uploads and claims with one script reply in ten lost | 200 completed, 200 claimed once |
| A sink that hangs gives its slot back | 4 stuck sinks filling a cap of 4, `timeout` 2 s | The next upload got in after 1.5 s |
| The files extension works end to end | 50 concurrent good flows, plus several files per call, 8 second calls at once, altered bytes, missing bytes, changed arguments and clients without the extension | 130 of 130 on each framework, with PUT and with form uploads |
| SEP-2631 works end to end | 50 concurrent good flows, plus mismatched, oversize, repeated and other-owner flows | 90 of 90 on each framework |

The protections cost some throughput: one 1 GiB upload streams at 878 MiB/s, against
999 MiB/s on 0.3.0, medians of three alternating runs. The
[changelog](../CHANGELOG.md) records the
release each figure comes from, with the same runs against 0.3.0 for comparison.

A nightly CI job reruns most of these against real sockets and a real Redis, along
with the multipart fuzz and the flows of both extensions, and fails on any broken invariant. The
slow-client and crash runs are not in it.

## Development

```
uv venv .venv && uv pip install --python .venv/bin/python -e ".[dev,mcp]"
uv venv .venv-fastmcp && uv pip install --python .venv-fastmcp/bin/python -e ".[dev,fastmcp]"
.venv/bin/ruff check . && .venv/bin/mypy && .venv/bin/pytest
```

Two environments so each framework's adapter is tested without the other installed.
The suite includes socket-level tests that run the gateway and a backend under uvicorn
on loopback.

## The stress harness

`stress/run.py` is an end-to-end harness: the gateway, a backend and the load each run
as separate processes over real sockets, and the gateway's memory is sampled from
outside. It covers sustained throughput, hundreds of concurrent uploads, slow clients,
oversized part headers, epilogues, bursts past the concurrency cap, a mixed run
with failing clients and a flaky backend, uploads into function and filesystem sinks,
raw-body uploads, a Redis that goes away or loses replies, a full store, a user who takes
all they can get, stuck sinks, shutdown mid-upload, bearer tokens on uploads, headless MCP
flows and destination choice, and it writes JSON so two versions can be compared:

```
.venv/bin/python stress/run.py --src src --out after.json
```

The two processes are `stress/gateway.py` and `stress/backend.py`. `headless_flow`,
`bearer_resource` and `destination_choice` start `stress/mcp_server.py` in place of the
gateway: an official SDK `MCPServer` with the gateway attached, its MCP route guarded
by a bearer token verifier, a tool that asks for a file with `ask_for_upload`, and the
extension offering one destination besides the default. The harness drives it with the
official SDK client, as a headless harness would. `bearer_resource` runs it with
`validate_token_resource=True` and also sends valid tokens issued for another
resource, which the MCP route refuses, to check that uploads refuse them too. The backend commits
an upload only when the request body ended cleanly, and records the size and SHA-256
of every commit, so the harness can check that what the gateway reported is what
actually arrived. The gateway is killed if its memory passes 6,000 MB, to protect the
machine.

Each scenario is a function in `stress/run.py`, and `--only` runs some of them by name,
for example `--only header_bomb,claim_race`. The Redis scenarios, such as
`redis_two_replicas` and `redis_outage`, need a real Redis at `--redis-url`
(`redis://localhost:56379/0` by default). `bearer_auth` runs its Redis race only when
one is reachable there, and says so in its result otherwise. `sqlite_migration` needs an older tree in
`--old-src` and reports itself unsupported without one.

### The upload page in browsers

`stress/browser.py` runs the upload page's script in Chromium, Firefox and WebKit, which
the unit tests don't. It uses the page as a person would, through a cut connection, a proxy
that gives up waiting, a limit already reached and files the link refuses, and compares what
the page says with the record. It runs once a day with the rest of the harness. WebKit is
Safari's engine, not Safari itself.

```
uv run --extra dev --with playwright playwright install chromium firefox webkit
uv run --extra dev --with playwright python stress/browser.py
```

### Comparing two versions

`--src` picks which copy of the library the gateway imports, so the same harness runs
against a released tree and a working tree. Options a version does not know are
dropped, so each runs on its own defaults, and a scenario that needs a feature the
version lacks reports `{"supported": false}`. To compare a release with your working
tree:

```
git worktree add ../mcp-upload-0.3.0 v0.3.0
.venv/bin/python stress/run.py --src ../mcp-upload-0.3.0/src --out before.json
.venv/bin/python stress/run.py --src src --out after.json
```

`--label` names a run instead of its `__version__`. The throughput figures in the
changelog are medians of three alternating runs.

### Multipart fuzz

`stress/fuzz.py` builds multipart bodies with every legal variation the gateway has to
get right (a preamble, an epilogue of any content, a final CRLF or none, file data full
of near-miss delimiters) and splits each at random points, so delimiters land across
reads. Every upload must complete and deliver exactly the file's bytes to the backend.
It runs in one process, with the gateway and a mock backend in memory.

```
.venv/bin/python stress/fuzz.py --src src --n 3000 --seed 7
```

### SEP-2631 flows

`stress/sep_flow.py` checks `files/authorizeUpload` end to end over real sockets. It
starts the stress backend and an MCP server with the gateway attached, the extension
serving `files/authorizeUpload`, and one tool, `ingest(file)`, that resolves and claims
a file URI. Then it drives full flows with the official SDK client over Streamable HTTP
and prints counts and timings as JSON:

- `good`: authorize with size and digest, upload, call `ingest` with the URI, and check
  the returned size and digest, and the backend's commit, against what was sent.
- `mismatch`: authorize one digest, upload different bytes. The upload must be refused
  with 422 `digest_mismatch`, the backend must not commit, and `ingest` must fail.
- `oversize`: declare a size over the destination's limit. `files/authorizeUpload` must
  fail with -32602 and `maxSizeExceeded` data.
- `double`: upload, then call `ingest` twice. The second call must be refused.
- `other_owner`: upload as one user and call `ingest` as another. It must fail.

Each flow is a separate client with its own `x-user` header, and the server binds
tickets to that header so the owner check runs for real. A header is not an identity.
A real server would use the authenticated user from the access token.

```
.venv/bin/python stress/sep_flow.py --flows 50 --concurrency 50
.venv-fastmcp/bin/python stress/sep_flow.py --framework fastmcp
```

It imports the installed library, so run it with the interpreter of the environment
you want to test. It exits 1 when a flow fails.

### Files extension flows

`stress/files_flow.py` does the same for the official files extension. It plays the
client in plain JSON-RPC and HTTP: `good`, `several` files in one call, a `race` of eight
second calls, `altered` bytes, `missing` bytes, `changed` arguments, and a client that
left the extension `undeclared`. `--form` makes the targets form posts instead of PUTs.

```
.venv/bin/python stress/files_flow.py
.venv-fastmcp/bin/python stress/files_flow.py --framework fastmcp --form
```

### Checking invariants

`stress/check.py` reads what the other four produce and exits 1 with one line per
broken invariant. It checks only invariants that hold on any machine: bytes, counts of
winners, refusals and leftovers. Throughput, latency and memory figures vary with the
runner and are never compared.

```
.venv/bin/python stress/check.py after.json --require header_bomb,claim_race
.venv/bin/python stress/fuzz.py --src src > fuzz.txt
.venv/bin/python stress/sep_flow.py > sep_flow.json
.venv/bin/python stress/files_flow.py > files_flow.json
.venv/bin/python stress/check.py --fuzz fuzz.txt --sep-flow sep_flow.json --files-flow files_flow.json
```

A scenario, or a part of one, that reports `{"supported": false}` is skipped, unless it
is named in `--require`: a required scenario must be present and supported.

## The nightly job

[`.github/workflows/stress.yml`](../.github/workflows/stress.yml)
runs once a day and on demand. It installs from the lockfile, starts a real Redis 8 as
a service, and runs the scenarios named in its `SCENARIOS` variable, the multipart fuzz
with 3,000 bodies, the SEP-2631 flows and the files extension flows. `stress/check.py` fails the job on any broken
invariant, and the results are kept as a workflow artifact for 30 days.

The nightly list leaves out the throughput scenarios and `slowloris`, which measure
the machine (`slowloris` alone takes 90 s of wall time). `abandoned_after_crash`,
`pool_ceiling` and `sqlite_migration` are not in it either.
