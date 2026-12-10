# hashtally-server

A search node for [hashtally](../README.md) catalogs over HTTP. One
process serves one catalog, a catalog directory or a snapshot file, and
swaps in a new one when the writer saves, without stopping searches.

It is deliberately thin: hyper (through axum) for HTTP/1.1, a binary
request body, and searches on a fixed set of threads that each keep their
own `Scratch`. On a laptop over loopback it adds about 60 µs to a search
at the median (`examples/overhead.rs`, below).

It only reads. Additions and removals go through the writer's
`CatalogStore`; this server picks up each `save`. Callers name references
by key: use `CatalogStore::upsert`.

## Running

```bash
cargo build --release
# The writer's directory, read in place (same host or a shared volume):
target/release/hashtally-server --dir /data/catalog --listen 0.0.0.0:8080
# A replica with its own copy, synced from the writer's directory:
target/release/hashtally-server --dir /local/catalog --sync-from /mnt/writer/catalog
# A snapshot file, reloaded when a new file is renamed over it:
target/release/hashtally-server --snapshot /data/catalog.afc
```

`--help` lists every option. The ones that matter in production:

| Option | Default | |
|---|---|---|
| `--search-threads` | one per core | threads that run searches |
| `--queue` | 8 per thread | searches that may wait; past that, 503 at once |
| `--config` | none | a TOML file of options and presets (below) |
| `--deadline-ms` | 1000 | longest a search may take, arrival to answer |
| `--min-floor` | 2 | lowest vote floor any search runs with |
| `--max-votes` | 2^26 | per-search memory cap (`SearchOptions::max_votes`) |
| `--poll-ms` | 2000 | how often the source is checked for a new catalog |
| `--drain-ms` | 0 | after SIGTERM, how long to keep answering while `/readyz` says no |
| `--verify` | off | run every check of a load instead of the trusted load |
| `--allow-keyless` | off | serve references that have no key, with `"key": null` |

## Configuration file

`--config FILE` reads a TOML file. Every option of the command line can be
set in it, under its name with underscores, and a flag overrides the file
(a flag that switches something on, such as `--verify`, cannot switch off
what the file switched on; `--dir` or `--snapshot` on the command line
replaces the file's whole source). The file also defines the presets.

The whole file is validated at start. An unknown key, a value of the wrong
type, a preset that contradicts itself (every problem found in the presets is
listed) or a `default_preset` that is not defined stops the server before it
listens.

```toml
# Server options: the flags' names with underscores. All optional.
dir            = "/data/catalog"
listen         = "0.0.0.0:8080"
search_threads = 8
deadline_ms    = 1000
min_floor      = 2
slow_search_ms = 100       # log a search this slow or slower (0: none; 250)

# The preset of a search that names none ("default" if omitted).
default_preset = "strict"

# A preset is a named set of search options; an option it does not name
# keeps the built-in value.
[presets.strict]
min_total_votes = 24       # a fixed floor on total votes ...
min_best_votes  = 16

[presets.loose]
floor_base    = 16         # ... or one proportional to the query's rows:
floor_density = 0.02       # vote_floor(rows, floor_base, floor_density)
fanout        = 0          # 0: no limit
max_times     = 0          # 0: keep every time of a query hash
```

| Preset key | Built-in | |
|---|---|---|
| `min_total_votes` | | a fixed floor on total votes (`SearchOptions::min_total_votes`); excludes the next two |
| `floor_base`, `floor_density` | 16, 0.02 | the floor is `vote_floor(rows, floor_base, floor_density)` for a query of `rows` rows |
| `min_best_votes` | 0 | floor on the best bin (`SearchOptions::min_best_votes`) |
| `fanout` | 64 | postings per `(hash, reference)` that vote; 0 lets all vote |
| `offset_tolerance` | 2 | bins around the best Δ left out of the noise |
| `min_noise_bins` | 10 | fewer noise bins report zero noise statistics |
| `max_times` | 64 | times kept per query hash; 0 keeps all |

A preset's name is 1 to 64 letters, digits, `-` or `_`. Without a file there
is one preset, `default`, with the built-in values; a file that defines a
preset called `default` replaces it. `--default-preset NAME` overrides the
file's `default_preset`. Whatever a preset or a request asks for, a floor
under `min_floor` is raised to it, and `max_votes` caps every search: they
protect the server, so they are not part of a preset.

## API

Everything is under `/v1`. Changes inside it are additive; the unversioned
`POST /search` of earlier releases is gone. Errors, from any path, have the
body `{"error": "..."}`.

### `POST /v1/search`

The body is the clip's rows: `(hash, time)` pairs, each two little-endian
`u32`s, 8 bytes a row. The query string may set `preset`, which picks a named
set of options from the configuration (the default preset without it), and
single options, which replace the preset's. An unknown parameter or preset is
a 400.

| Parameter | |
|---|---|
| `preset` | the preset to start from |
| `min_total_votes` | a fixed floor on total votes, raised to `--min-floor` |
| `min_best_votes` | floor on the best bin |
| `fanout` | postings per `(hash, reference)` that vote; 0 lets all vote |
| `offset_tolerance` | bins around the best Δ left out of the noise |
| `min_noise_bins` | fewer noise bins report zero noise statistics |
| `max_times` | times kept per query hash; 0 keeps all |

An `x-deadline-ms` header can shorten the deadline, never extend it.

```json
{
  "lsn": null,
  "generation": 7,
  "version": 3,
  "candidates": [
    {"key": "0f8fad5b-d9cb-469f-a165-70867728950e", "reference": 42,
     "total_votes": 812, "delta": 1200, "votes": 655,
     "first_time": 3, "last_time": 2980, "noise_bins": 41,
     "noise_mean": 3.1, "noise_std_dev": 1.4, "noise_max": 9}
  ]
}
```

`key` names the reference: the UUID (lowercase, hyphenated) it was added
with. `reference` is the catalog's own id for it, which callers need not
use. `lsn` is the log position the node had applied; there is no log yet, so
it is `null`. `generation` is the manifest generation searched (`null` for a
snapshot); `version` counts the loads since the server started.

| Status | When |
|---|---|
| 200 | candidates, possibly none |
| 400 | a body that is not whole pairs, an unknown parameter or preset, a value that does not parse, a bad header |
| 413 | a body over `--max-body` |
| 422 | the search refused: too many votes, or a vote total overflowed |
| 503 | not ready (starting or draining), or the queue is full; `retry-after: 1` |
| 504 | the deadline passed |

A search that panics answers 500. Tokens, and with them 401 and 403, come
in a later release.

### `GET /v1/refs/{key}`

Whether the catalog served has a live reference for the key, the key's
version and the rows it holds, from the catalog as loaded:

```json
{"key": "0f8fad5b-d9cb-469f-a165-70867728950e", "live": true,
 "version": 1765350000000, "rows": 412, "lsn": null}
```

A key that was removed is still known, at the version of its removal:
`"live": false`, `"rows": null`. `rows` counts each `(hash, time)` row once.
Status: 200, 400 for a key that is not a hyphenated UUID, 404 for a key the
catalog has never had.

The rows are counted for every reference at once, by one pass over the
catalog's postings (about 5 ns a posting on a laptop, so about 10 s at 2
billion), on the first lookup after a load, and kept at 4 bytes per
reference id. A server that has been asked counts a catalog before it
swaps it in, so no later lookup waits; one that never is asked never counts.

### Keys

A search names its candidates by the keys that references were added with
(`CatalogStore::upsert`), saved in the catalog directory. A snapshot holds no
keys, and a directory may hold references added without one; callers cannot
use such a catalog, so the server refuses to serve it, and refuses a reload that
would bring one, unless `--allow-keyless` (or `allow_keyless = true`) says to
serve it for benchmarks. Candidates without a key then have `"key": null`,
and every key is unknown to `GET /v1/refs/{key}`.

### Health and metrics

- `GET /healthz`: 200 while the process runs (liveness).
- `GET /readyz`: 200 once a catalog is loaded, 503 while draining
  (readiness).
- `GET /status`: the catalog served as JSON (generation, version,
  postings, references, segments, heap bytes, queued searches).
- `GET /metrics`: Prometheus text: searches by outcome, request and search
  latency histograms, queued searches, reloads and their failures, sync
  failures, and the catalog's gauges.

### The contract

[`openapi.json`](openapi.json) is the API above as an OpenAPI 3.1 document:
every path and method, each parameter and header with its range, every status
code with its headers, and the shape of each body. It lists what the server
serves today; the paths still to come are added with the routes.

It is written by hand and held to the server by `tests/openapi.rs`, which CI
runs (`cargo test --test openapi`). The test starts nodes on small catalogs
and sends every route the requests the document describes: every status code
it lists, each parameter and header at its example, at the ends of its range
and past them, whole rows and other lengths of body. It fails on a path,
method, parameter, header, status code or body that the document lists and the
server does not give, or that the server gives and the document leaves out.
The routes it compares come from `hashtally_server::routes()`, the list the
router is built from, and it asks of each name the server might read as a
parameter whether the document lists it. A second test makes each kind of
drift in a copy of the document and expects the first to catch it. CI also
checks the file against the OpenAPI 3.1 schema (`openapi-spec-validator`).

To add a route: add it to `ROUTES` in `src/http.rs` and to `openapi.json`
(an `example` for every parameter, a response for every status the route
gives), then add a request for each status to `scenarios()` in the test,
and, if its parameters or body need a request of their own to be tried, a
line to `base()`. `cargo test --test openapi` names what is missing. A
release that changes `version` in `Cargo.toml` changes `info.version` of the
document too.

## Logs

The server logs to its standard output, one JSON object to a line, for the
container's log driver to ship to CloudWatch. Nothing else is written there
or to the standard error once it runs; a command line it cannot read is the
one thing that goes to the standard error, with the exit code 2.

Every line has `ts` (UTC, milliseconds), `level` (`info`, `warn` or `error`)
and `event`, then the fields of the event:

| Event | Level | When | Fields |
|---|---|---|---|
| `loaded` | info | a catalog is served: at start and at each reload | `version`, `generation` (null for a snapshot), `postings`, `references`, `keys` |
| `ready` | info | readiness changes: at the end of the start, at a signal | `ready` |
| `listening` | info | the listener is bound | `addr` (the address bound), `server_version` |
| `draining` | info | a signal arrived | `drain_ms` |
| `stopped` | info | the last search is answered | |
| `slow_search` | warn | a search took `slow_search_ms` or longer, arrival to answer | `preset`, `rows`, `outcome` (as in `/metrics`), `status`, `request_us`, `search_us` (on its thread; 0 if it never ran), `candidates` |
| `reload_failed` | error | a new catalog could not be loaded; the one served stays | `kept_version`, `error` |
| `sync_failed` / `sync_recovered` | error / info | the first failed `--sync-from` sync, and the first good one after it | `error` |
| `pruned` / `prune_failed` | info / error | a replica removed files no manifest names | `files`; `path`, `error` |
| `search_panicked` | error | a search thread panicked; the thread carries on | as `slow_search` |
| `failed` | error | the server could not start, or stopped serving | `error` |

```json
{"ts":"2026-12-10T12:44:46.673Z","level":"warn","event":"slow_search","preset":"default","rows":12000,"outcome":"ok","status":200,"request_us":12933,"search_us":12095,"candidates":30}
```

A search that is not slow costs the log nothing: a comparison, no lock and
no allocation. A line is built in a buffer the log keeps and written whole,
so lines from different threads never mix.

A line holds numbers, fixed words, the names of presets as the configuration
spells them and the errors of the server's own operations on its own files.
It never holds anything from a request: not a header, a parameter, a path or a
body. A token a caller sends, in `authorization` or anywhere else, cannot
reach a log line; the tests send one everywhere and read the stream back.

## A Python client

```python
import httpx
import numpy as np

client = httpx.Client(base_url="http://search-node:8080", timeout=2.0)

def search(rows: np.ndarray, preset: str = "strict", **options) -> list[dict]:
    """rows: an (n, 2) array of (hash, time); options override the preset."""
    body = np.ascontiguousarray(rows, dtype="<u4").tobytes()
    response = client.post("/v1/search", content=body,
                           params={"preset": preset, **options},
                           headers={"x-deadline-ms": "500"})
    response.raise_for_status()
    return response.json()["candidates"]   # each has "key", a UUID string

def lookup(key: str) -> dict | None:
    """Whether the key is live, its version and its rows; None if unknown."""
    response = client.get(f"/v1/refs/{key}")
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.json()
```

Reuse the client so connections stay open, and send the rows as bytes:
JSON-encoding thousands of numbers in Python can take longer than the search.

## Reloads

Every `--poll-ms` the server looks at the catalog's `MANIFEST` (or the
snapshot file). When a save or a rename has replaced it, the new catalog
is loaded beside the one served, its references are read in
(`warm_references`), and it is swapped in. Searches already running finish
on the old one. With `--sync-from`, each check first runs
`replica::sync`, and after a swap, once the old catalog is no longer
searched, `replica::prune` removes the files no manifest names. A load
that fails is logged and counted, and the catalog served stays.

## Deploying

- Logs are on the standard output as JSON lines (see Logs); leave the
  container's log driver on, and alert on `"level":"error"`.
- Point the readiness probe at `/readyz` and the liveness probe at
  `/healthz`. Set `--drain-ms` a little longer than your load balancer
  takes to notice an unready node, so a rolling restart drops no searches.
- Keep the options and presets in a TOML file mounted into the container
  (`--config /etc/hashtally/server.toml`): a mistake in it stops the start
  instead of surfacing in a search.
- Run one process per host or container, with `--search-threads` at the
  cores it has. The async runtime (`--io-threads`, 2) only reads requests
  and writes answers.
- Give the process memory for the references and directories (see the
  library's [sizing notes](../docs/SCALING.md#sizing-a-shard)) plus a
  scratch per search thread.

## Measuring what it adds

```bash
cargo run --release --example overhead -- [refs] [postings_per_ref] [hashes] [queries] [query_rows]
```

builds a synthetic catalog, serves it on loopback, and runs the same
queries in process and over one keep-alive connection, alternately. On an
i5-1135G7 laptop (20,000 references × 500 postings, 750-row queries):

| | p50 | p90 | p99 |
|---|---|---|---|
| in process | 166 µs | 180 µs | 241 µs |
| over HTTP | 222 µs | 250 µs | 357 µs |
| empty request (parse, queue, hand-off, JSON) | 57 µs | 71 µs | 102 µs |
| `GET /healthz` (HTTP and loopback alone) | 35 µs | 44 µs | 66 µs |

The search itself takes the same time on a server thread as in process;
the rest is HTTP and TCP (about 35 µs) and the hand-off to a search thread
and back (about 20 µs). With the CPU kept busy by back-to-back requests on
a small catalog (`-- 2000 300 50000 100 500`), the whole round trip adds
25 µs at the median and `GET /healthz` takes 15 µs: much of the cost above
is threads waking from idle. The laptop's timings move by tens of percent
with its temperature.

## Container

```bash
docker build -f server/Dockerfile -t hashtally-server .     # from the repository root
docker run -p 8080:8080 -v /data/catalog:/catalog:ro hashtally-server --dir /catalog
```

The image (about 116 MB, Debian slim) runs as an unprivileged user and
listens on 0.0.0.0:8080. A directory mounted read-only can be served in
place; `--sync-from` needs the replica's directory writable.
