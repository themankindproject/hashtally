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

## Importing a catalog

`hashtally-server import` builds a catalog directory offline from an export
of bvrm's ClickHouse table, for the first load of a group (the service's
specification, "Bootstrap and cutover"). It does not need a server, reads
the export in a stream and keeps the rows of the highest `index_version` of
each `audio_id`. The directory it makes is a complete catalog: a node
serves it with `--dir`, and it is the checkpoint a group starts from. It
holds every reference's key (the UUID) and version, so `GET /v1/refs/{key}`
answers from it and writes that follow take the versions into account.

```bash
hashtally-server import --from export.rowbinary --dir /data/catalog
```

### The export

The format is ClickHouse's **`RowBinaryWithNamesAndTypes`** of the table's
four columns, in this order, ordered by `audio_id, index_version`. Export it
with `clickhouse-client`:

```bash
clickhouse-client --query "
  SELECT audio_id, hash, t_anchor, index_version
  FROM <database>.<table>
  ORDER BY audio_id, index_version
  FORMAT RowBinaryWithNamesAndTypes" > export.rowbinary
```

or straight into the import, so that 16 GB never lands on a disk (`-` is the
standard input):

```bash
clickhouse-client --query "..." | hashtally-server import --from - --dir /data/catalog
```

- **No `FINAL`, no `DISTINCT`.** The table is a `ReplacingMergeTree` that can
  still hold several versions of an `audio_id`; the import keeps the highest
  and counts the rest (`rows_superseded`), which is cheaper than asking
  ClickHouse to merge them.
- **The order is what the import relies on**, nothing else about it: the rows
  of one `audio_id` come together, and within it the versions ascend. How
  ClickHouse orders UUIDs among themselves does not matter, so any order with
  those two properties will do, whichever is cheapest for the table. If the
  table's sorting key does not begin with `audio_id`, the sort of 488 million
  rows is ClickHouse's work; `SETTINGS max_bytes_before_external_sort = ...`
  lets it spill to disk instead of stopping at its memory limit.
- **Why the header.** The format with names and types states what the file
  holds, so the import refuses an export of another column order or another
  type (a `hash` of `UInt64`, a `Nullable` UUID) with a message naming the
  column, where a headerless `RowBinary` would read as noise. The query above
  names the columns as they are in the table; if the live table's definition
  differs, alias them in the `SELECT`.

On the wire a row is 32 bytes (488 million rows are 15.6 GB, the "about 16 GB"
of the specification): the UUID, `hash` and `t_anchor` as little-endian
`u32`s and `index_version` as a little-endian `u64`. ClickHouse writes a UUID
as two little-endian `UInt64`s, so that each half of 8 bytes is backwards
([RowBinary](https://clickhouse.com/docs/interfaces/formats/RowBinary), UUID):
`61f0c404-5cb3-11e7-907b-a6006ad3dba0` is `E7 11 B3 5C 04 C4 F0 61 A0 DB D3 6A
00 A6 7B 90`. The import reads it so, and a test sends exactly that example
through the import and the HTTP API and gets that text back. The header is
described by [RowBinaryWithNamesAndTypes](https://clickhouse.com/docs/interfaces/formats/RowBinaryWithNamesAndTypes);
the import accepts only types written as text (the setting
`output_format_binary_encode_types_in_binary_format` stays at its default).

### What it refuses

A refusal exits with code 1, writes the reason to the standard error and logs a
`failed` line, and leaves no manifest in the directory, except for a catalog that
fails the verifier, which stays for inspection and must not be used. Remove the
directory and make it again after a refusal, and after an import that was killed:

- a header that is not the one above, an export that ends in the middle of a
  row, an export with no rows (a failed `clickhouse-client` leaves one);
- an `audio_id` whose rows come again after another `audio_id`'s, and a version
  that goes down within an `audio_id`, each named by its row and UUID: the
  export is not in the order above;
- an `audio_id` with more than `--max-rows` rows at one version (1,000,000, the
  limit of a write through the API, unless raised): a reference the API could
  not write is not imported silently;
- a directory that already holds a catalog.

### Options

| Option | Default | |
|---|---|---|
| `--from FILE` | | the export; `-` reads the standard input |
| `--dir DIR` | | the catalog directory to make; it must not hold a catalog |
| `--max-rows N` | 1000000 | most rows of one `audio_id` at one version |
| `--chunk-rows N` | 16777216 | rows sorted at a time: the build's memory, 12 bytes a row and the sorted chunk beside it |
| `--progress-s N` | 5 | a progress line every N seconds; 0 for none |
| `--no-verify` | off | skip the directory verifier at the end, which reads every byte of the catalog once |

### What it writes

The directory holds one segment, the keys and a manifest (the file names of a
`CatalogStore`), verified by `hashtally::verify::dir` before the command
reports success. The manifest's metadata holds what a reconciliation needs, as
a JSON object whose `import` member is [`Summary`](src/import.rs):

```json
{"import":{"source":"clickhouse-rowbinary-with-names-and-types","rows_read":488000000,
 "rows_superseded":1234,"references":119600,"versions_superseded":77,"max_version":1785010293000}}
```

`rows_read` is the rows of the export, `rows_superseded` those of versions a later
one replaced, `references` the distinct `audio_id`s and `versions_superseded` the
`(audio_id, index_version)` groups dropped. `max_version` is the highest
`index_version` of the export: the reconciliation re-sends what ClickHouse holds
above it, and compares each reference's version below it. Compare the counts with
ClickHouse's own (`SELECT count(), uniqExact(audio_id), max(index_version) FROM
<table>`, on the snapshot that was exported) before the directory is used; an
export cut short between two rows cannot be told from a shorter one. The
checkpoint has no log position yet: it stands before the first entry of the
log, which does not exist until the write path does. Other members may be added
beside `import` in the same object.

The library's `CatalogStoreBuilder::upsert` does the work: the directory is the
one `CatalogStore::upsert` makes of the same references written one by one, with
the same ids, keys, versions and search results (a test holds the import to it).

### Progress and the end

Events go to the standard output as JSON lines, as the server's do:
`import_started` (`from`, `dir`, `total_bytes`, null for a pipe),
`import_progress` every `--progress-s` seconds while rows are read (`rows`,
`references`, `bytes`, `total_bytes`, `percent`, `rows_per_s`, `elapsed_ms`),
`import_read` when the last row is read (the counts of the summary), then the build
(the chunks merged into the segment and the manifest written, which logs nothing
until it ends), and `import_finished` with `postings` (rows once their duplicates
are counted once), `files_verified`, `bytes_verified`, `build_ms`, `verify_ms`,
`elapsed_ms` and `rows_per_s`.

### Cost

**Memory** while rows are read is one chunk: the 16.8 million rows held (12 bytes
each) and the segment sorted from them, about 540 MB of heap however large the
export, with one reference's rows (8 MB at the limit) and the table of the keys
(107 bytes a key) the only other things that grow with it. **The merge that
follows holds more, and how much depends on the data**: each merge joins up to 8
chunk files and keeps 32 bytes for every distinct hash of each, so up to
8 × 32 × (distinct hashes in a chunk) bytes, at most 4.3 GB with the default chunk
if every hash is distinct. The real catalog's distinct hashes per chunk are not
known; `--chunk-rows` lowers the merge's memory in proportion (at the price of
more files to merge). The pages of the files being merged and written are the
kernel's and show in the resident size without being heap. **Disk** needs, while
the chunks are merged, about 2.6 times the finished catalog (measured), beside
the export if it is a file.

Measured on synthetic exports (`cargo run --release --example synthetic_export --
ROWS FILE [DISTINCT_HASHES]`: references of 4,000 rows on average, one in six
exported at an older version too, hashes drawn from `ROWS / 20` distinct values,
which makes a catalog of about 5 bytes a posting; the real one is 4.4), on the
8-vCPU laptop of the project, whose load average was 10 to 30 from other work
throughout, so read the times as upper bounds:

| Export | Output on | Read | Build | Verify | Total | Peak heap | Peak resident | Catalog |
|---|---|---|---|---|---|---|---|---|
| 50 M rows, 1.6 GB, 10,293 references (43.1 M kept) | tmpfs | 5.0 s | 3.3 s | 0.3 s | 8.6 s (5.8 M rows/s) | 535 MB | 800 MB | 232 MB |
| the same | NVMe, 94% full | 4.3 s | 41.7 s | 0.4 s | 46 s | 552 MB | 826 MB | 232 MB |
| 100 M rows, 3.2 GB, 20,599 references | tmpfs | 162 s (export read from the NVMe) | 4.7 s | 0.3 s | 167 s | 1.26 GB | 1.9 GB | 475 MB |
| 200 M rows, 6.4 GB, 41,226 references (172 M kept) | NVMe | 283 s | 298 s | 1.0 s | 582 s (0.34 M rows/s) | 2.6 GB | 3.9 GB | 971 MB |

The rows of the first line are the work itself: with the export in the page cache and
the output in memory the import takes 8.6 s for 50 million rows, of which reading
and parsing the rows is a small part (an export of 5 million rows was read, grouped and
handed to the builder in 0.115 s, 43 M rows/s), and the rest is the library's sort of
each chunk and the merge. The other lines show the disk: the build of the second is
a few seconds of work and a wait of 40 to 60 s for the `fsync` of the one segment
(55 s in a traced run; the file system flushes what other processes wrote with it),
and the 100 M line spent its 162 s reading an export that had left the page cache
from a disk shared with other work. At the rate of the first line 488 million rows take about 85 s; with
the disk of the 200 M line, the 10 to 15 minutes of that line, scaling with the rows,
is the more cautious figure. The heap of the 100 M and 200 M lines is the merge
(5 and 10 million distinct hashes per chunk of 16.8 million rows), as above.

## Logs

(The `import` command logs its own events in the same form: see Importing a
catalog.)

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

[`examples/client.py`](examples/client.py) is a complete client in plain
`httpx` and NumPy: a search with a preset and an override, a search with a
deadline, a lookup by key, and the retry rule (on a 503 or a connection
error, try again, on another node if there is one; not on a 504). Each step
checks its answer, so it doubles as a smoke test of a node.

```bash
pip install -r examples/requirements.txt
sh examples/run-client.sh                          # builds a small keyed catalog, starts a node, runs the client
python examples/client.py http://search-node:8080  # against a node serving that catalog (examples/demo.toml)
```

Reuse the client so connections stay open, and send the rows as bytes
(`rows.astype('<u4').tobytes()`): JSON-encoding thousands of numbers in
Python can take longer than the search. CI runs the script on Linux.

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
