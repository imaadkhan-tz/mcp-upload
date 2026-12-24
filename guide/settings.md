# Settings

Every setting, its default, and what it changes. Back to the
[README](../README.md).

You set these in Python, where you build each object. The library reads no environment
variables and no config file. Pass a value to replace a default:

```python
from datetime import timedelta

gateway = UploadGateway(
    base_url="https://mcp.example.com",
    registry=registry,
    store=store,
    ttl=timedelta(minutes=30),  # instead of 15
    max_in_flight=20,  # instead of 100
)
```

Only the person who writes the server can change them. Whoever uploads a file can't.

## The gateway

`UploadGateway` needs three things and has a default for the rest.

| Setting | Default | What it does |
|---|---|---|
| `base_url` | required | The public address clients reach the upload endpoint at |
| `registry` | required | The destinations uploads may go to |
| `store` | required | Where tickets are kept, see [Stores](#stores) |
| `ttl` | 15 minutes | How long an upload link works |
| `retention` | 24 hours | How long after issue the result can be looked up. At least as long as `ttl`. Every record is kept at least until `ttl`, `upload_timeout`, the destination's `timeout` and 30 seconds have passed, 77 minutes by default. With `upload_timeout=None`, or a destination whose `timeout` has no limit, set this longer than `ttl` plus your slowest upload |
| `max_in_flight` | 100 | How many uploads can run at once in one process. `None` removes the cap |
| `max_in_flight_per_owner` | none | How many of those can belong to one `owner`, see [Limits for each user](usage.md#limits-for-each-user) |
| `upload_timeout` | 1 hour | The longest one upload can take. `None` removes the limit |
| `stall_timeout` | 30 seconds | A client that sends less than `stall_min_bytes` in this time is cut off. `None` turns it off |
| `stall_min_bytes` | 65536 | See `stall_timeout` |
| `path` | `/upload` | The path the endpoint is served under |
| `field_name` | `file` | The form field that holds the file |
| `server_name` | `mcp-upload` | The name in file URIs, as in `mcp-file://mcp-upload/...` |
| `raw_uploads` | off | Also take a plain PUT or POST of the file, see [Raw-body uploads](destinations.md#raw-body-uploads) |
| `authenticate` | none | Also require a credential on every upload, see [Requiring a bearer token](usage.md#requiring-a-bearer-token) |
| `ticket_in_url` | on | Off makes the bearer token the only credential. Needs `authenticate` |
| `on_complete` | none | A function of yours that runs after each upload, see [After an upload](usage.md#after-an-upload) |
| `telemetry` | on | OpenTelemetry traces and metrics. They do nothing until you set up an SDK |
| `http` | none | Your own `httpx.AsyncClient`. Without one the gateway makes its own |
| `queue_size` | 4 | How many chunks can wait between the client and your backend |
| `clock` | UTC now | The time source, for tests |

## Destinations

A `Destination` needs a `name` and either a `url` or a `sink`.

| Setting | Default | What it does |
|---|---|---|
| `max_size` | none | The largest file allowed, in bytes. **There is no limit until you set one** |
| `accept` | any | The media types allowed, such as `("application/pdf", "image/*")` |
| `method` | `PUT` | The HTTP method used to send the file to `url` |
| `headers` | none | Extra headers for your backend, such as its own credential |
| `encoding` | `raw` | `multipart` sends a form instead of the bare file |
| `field_name` | `file` | The form field, with `encoding="multipart"` |
| `timeout` | 60 seconds | How long to wait on your backend at each step. For a `sink`, how long it may take over one chunk, and to finish at the end |

## Each upload

`gateway.issue` and `ask_for_upload` can set these for one upload.

| Setting | Default | What it does |
|---|---|---|
| `ttl` | the gateway's | Shorter or longer, up to the gateway's `retention` |
| `max_size` | the destination's | A larger value than the destination's has no effect |
| `accept` | the destination's | A type the destination doesn't allow is an error |
| `owner` | none | The only user who can see or claim the file. Pass it to `status` and `claim` as well |
| `expected_size` | none | The exact size the file must have |
| `expected_digest` | none | The exact SHA-256 the file must have |
| `filename` | the upload's own | What to call the file, whatever name the upload gives. `gateway.issue` only |

## The files extension

These are for `FilesExtension`, described in
[The official files extension](usage.md#the-official-files-extension).

| Setting | Default | What it does |
|---|---|---|
| `state_ttl` | 10 minutes | How long the whole call has to finish. An upload link lasts two thirds of it. Must match `RequestStateSecurity(ttl=...)` |
| `max_files` | 10 | How many files one call can carry |

**For Claude, set `state_ttl` to one hour**, or two if a call takes several files. The
default gives a link that lasts under seven minutes, and Claude asks for at least twenty.
`receive` also takes `once`, on by default, which lets one call use its files only once.
`file_argument` takes `require_digest`, off by default, which refuses a file whose SHA-256
the client didn't give.

## Stores

| Store | Setting | Default | What it does |
|---|---|---|---|
| All three | `max_open_per_owner` | none | How many unused links one `owner` can hold, see [Limits for each user](usage.md#limits-for-each-user) |
| `MemoryStore` | `max_records` | 10000 | How many uploads it remembers at once |
| `SqliteStore` | `max_records` | 100000 | The same. `None` removes the cap |
| `SqliteStore` | `timeout` | 10 seconds | How long to wait for a locked database |
| `SqliteStore` | `threads` | 2 | How many connections it keeps |
| `RedisStore` | `prefix` | `mcp_upload` | What every key starts with |
| `RedisStore` | `server_clock` | off | Check expiry against Redis's clock instead of your server's |
| `RedisStore` | `legacy_layout` | off | Keep writing the 0.4.0 key layout during a rolling upgrade |

## Saving to a folder

These are for the `filesystem` sink.

| Setting | Default | What it does |
|---|---|---|
| `name_template` | `{id}-{filename}` | What each file is called |
| `overwrite` | off | Replace a file that already has that name |
| `fsync` | on | Make sure the file is on disk before the upload counts as done |
| `max_threads` | none | How many threads write files. Without a value it depends on the machine's CPU count |

## What you can't change

The look and wording of the upload page, and a few safety caps: a filename is
cut to 255 bytes, and a form can carry at most 512 KiB besides the file.
