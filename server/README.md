# hashtally-server

A search node for [hashtally](../README.md) catalogs over HTTP. One
process serves one catalog, a catalog directory or a snapshot file, and
swaps in a new one when the writer saves, without stopping searches.

It is deliberately thin: hyper (through axum) for HTTP/1.1, a binary
request body, and searches on a fixed set of threads that each keep their
own `Scratch`. On a laptop over loopback it adds about 60 µs to a search
at the median (`examples/overhead.rs`, below).

It runs in one of two ways. Started with `--store`, it owns its catalog and
takes writes (`PUT` and `DELETE /v1/refs/{key}`, `POST /v1/refs:batch`;
[`openapi.json`](openapi.json) describes each), alone or as a node of a
replicated group. Started with `--dir` or `--snapshot`, it only reads:
additions and removals go through the writer's `CatalogStore`, and this
server picks up each `save`. Callers name references by key: use
`CatalogStore::upsert`. Beside searches it streams the catalog's reference
digests (`GET /v1/admin/digests`), which prove that two
copies hold the same data.

The client port speaks TLS 1.3 and every route but the three probes takes a
token. There is no plaintext port and nothing turns either off (see
[Security](#security)).

## Running

```bash
cargo build --release
# A node needs a certificate, its key and a file of tokens (see Security);
# for a run on your own machine, this makes them:
cargo run --release --example dev_credentials -- creds
TLS="--tls-cert creds/node.pem --tls-key creds/node-key.pem --tokens creds/tokens"
# The writer's directory, read in place (same host or a shared volume):
target/release/hashtally-server --dir /data/catalog --listen 0.0.0.0:8080 $TLS
# A replica with its own copy, synced from the writer's directory:
target/release/hashtally-server --dir /local/catalog --sync-from /mnt/writer/catalog $TLS
# A snapshot file, reloaded when a new file is renamed over it:
target/release/hashtally-server --snapshot /data/catalog.afc $TLS
# A node that owns its catalog and takes writes (Unix only):
target/release/hashtally-server --store /data/catalog --wal /data/wal $TLS
# A node of a replicated group (Unix only; see "The peer port"):
target/release/hashtally-server --store /data/catalog --wal /data/wal $TLS \
    --node-id 1 --peer-listen 0.0.0.0:7000 --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000 \
    --peer-ca ca.pem --peer-cert node1.pem --peer-key node1-key.pem
# The directories of a node or a group, made from the archive (see "Restore"):
target/release/hashtally-server restore --archive-dir /mnt/archive --latest --store /data/catalog --wal /data/wal
# The archive restored and held to a live node, as a check (see "Restore drill"):
target/release/hashtally-server drill --archive-dir /mnt/archive --follower https://node-b:8080 --ca ca.pem \
    --admin-token-file admin-token --search-token-file search-token --scratch /data/drill
```

`--help` lists every option. The ones that matter in production:

| Option | Default | |
|---|---|---|
| `--tls-cert`, `--tls-key` | required | PEM files: the certificate the client port serves (the chain, the node's own first) and its key |
| `--tokens` | required | the file of tokens, a role and a token a line, two for each role at most |
| `--credentials-poll-ms` | 5000 | how often those three files are looked at for a change; 0 looks when the node gets `SIGHUP` only |
| `--search-threads` | one per core | threads that run searches |
| `--queue` | 8 per thread | searches that may wait; past that, 503 at once |
| `--config` | none | a TOML file of options and presets (below) |
| `--deadline-ms` | 1000 | longest a search may take, arrival to answer |
| `--header-timeout-ms`, `--body-timeout-ms`, `--write-timeout-ms` | 30000, 30000, 60000 | how long a caller has for the head of a request (also how long an idle connection is kept), for its body, and between two bytes of an answer that it does not take: see "Slow and greedy callers" |
| `--max-connections` | 1024 | connections open at once, handshakes included; one more is closed at once |
| `--max-inflight-bytes` | 268435456 | request bodies being read, together, by the length they say; past that, 503 before the body is read |
| `--min-floor` | 2 | lowest vote floor any search runs with |
| `--max-votes` | 2^26 | the votes one search may count (`SearchOptions::max_votes`) |
| `--search-memory` | a quarter of the memory the process may use | bytes that all searches together may hold for the votes they count: see "Slow and greedy callers" |
| `--poll-ms` | 2000 | how often the source is checked for a new catalog |
| `--drain-ms` | 0 | after SIGTERM, how long to keep answering while `/readyz` says no |
| `--verify` | off | run every check of a load instead of the trusted load |
| `--allow-keyless` | off | serve references that have no key, with `"key": null` |
| `--checkpoint-ms` | 300000 | with `--store`: checkpoint this long after the last checkpoint began |
| `--checkpoint-entries` | 30000 | with `--store`: checkpoint after this many operations |
| `--archive-dir`, `--archive-s3-bucket` | none | with `--store`: archive checkpoints to a directory or an S3 bucket (see "Archived checkpoints") |
| `--archive-checkpoint-ms` | 900000 | with an archive: at least this long between archived checkpoints; 0 is off |
| `--archive-log-ms` | 10000 | with an archive: ship the log (see [Log archive](#log-archive)) when a record that is not archived has waited this long |
| `--archive-log-bytes` | 16777216 | with an archive: ship it at once when this many bytes wait; the most a chunk holds |
| `--archive-keep-log-days`, `--archive-keep-daily-days`, `--archive-keep-monthly-months`, `--archive-collect-ms`, `--archive-collect-grace-ms` | 14, 35, 12, 3600000, 21600000 | with an archive: what the collector keeps and how often it runs (see [Retention and the collector](#retention-and-the-collector)) |
| `--archive-drill-ms` | 300000 | with an archive: how often the node reads the record of the last restore drill, to report it (see [Observability](#observability)) |
| `--sentry-dsn-file`, `--sentry-environment` | none, `production` | report the node's error events to Sentry: the file holds the project's DSN (a secret; never a flag or an environment variable), and the events call their environment as told. Without the file nothing is sent (see [Observability](#errors-to-sentry)) |
| `--wal-segment-bytes` | 67108864 | with `--store`: close a log segment once the next batch would pass this; the log drops whole segments, so small ones are for tests |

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
tls_cert       = "/run/hashtally/node.pem"
tls_key        = "/run/hashtally/node-key.pem"
tokens         = "/run/hashtally/tokens"   # the files, not what is in them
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
| `near_bins` | none | report each candidate's `near_votes`, its votes within this many bins of its best Δ (`SearchOptions::near_bins`) |
| `second_peak` | false | report each candidate's `second_peak` (`SearchOptions::second_peak`) |

A preset's name is 1 to 64 letters, digits, `-` or `_`. Without a file there
is one preset, `default`, with the built-in values; a file that defines a
preset called `default` replaces it. `--default-preset NAME` overrides the
file's `default_preset`. Whatever a preset or a request asks for, a floor
under `min_floor` is raised to it, and `max_votes` caps every search: they
protect the server, so they are not part of a preset.

## API

Everything is under `/v1`. Changes inside it are additive; the unversioned
`POST /search` of earlier releases is gone. Errors, from any path, have the
body `{"error": "..."}`. Every route but `/healthz`, `/readyz` and `/status` takes a
token (`authorization: Bearer TOKEN`), over TLS: [Security](#security) says which
role each route takes, and a request without the right token is a 401 or a 403
before anything else about it is looked at.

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
| `near_bins` | report `near_votes` in each candidate; a request cannot turn off what its preset asks for |
| `second_peak` | `true` or `false`: report `second_peak` in each candidate |

An `x-deadline-ms` header can shorten the deadline, never extend it.

An `x-min-lsn` header makes the search **read its writes**: it waits, up to its
deadline, until the node has applied that log position (the `lsn` a write
answered, on any node of a group) and then searches the catalog as it stands,
which holds that write and every one before it. A node that has applied the
position answers at once; a search without the header never waits and pays
nothing for it. A node still behind when the deadline passes answers 504, and the
same search sent when it has caught up (or to the node the write went to) answers.
`0` is always applied. A node that has no log (it serves a directory or a snapshot,
where `lsn` is `null`) answers 400 for any other position, at once. The waiting is
on a watch of the position the apply path publishes, after the catalog it
published, so a search that sees the position finds the catalog; no search thread
is held and nothing polls.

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
with. `reference` is the id this node's catalog gives it: it means nothing
outside this answer, for a replaced reference gets another, and a store built
anew numbers its references from 0 again. Keep the `key`. `lsn` is the log position the node had applied (`null` on a node that has no
log). `generation` is the manifest generation searched (`null` for a
snapshot); `version` counts the loads since the server started.

Asked for (`near_bins`, `second_peak`, in the query string or the preset),
each candidate also has `near_votes`, its votes within `near_bins` bins of
its best `delta`, and `second_peak`, its strongest bin more than
`offset_tolerance` from the best: `{"delta": 1450, "votes": 12,
"first_time": 40, "last_time": 2210}`, or `null` when no bin lies that far.
Not asked for, the fields are not there and cost nothing.

| Status | When |
|---|---|
| 200 | candidates, possibly none |
| 400 | a body that is not whole pairs, an unknown parameter or preset, a value that does not parse, a bad header (`x-min-lsn` is a whole number), or an `x-min-lsn` above 0 sent to a node that has no log |
| 401 | no token, one that is not `Bearer TOKEN`, or one that no role has; `www-authenticate: Bearer` |
| 403 | a valid token of another role: this route takes `search` |
| 413 | a body over `--max-body` |
| 422 | the search refused: too many votes, or a vote total overflowed |
| 503 | not ready (starting or draining), or the queue is full; `retry-after: 1` |
| 504 | the deadline passed, in the queue, or before the node had applied the position `x-min-lsn` names |

A search that panics answers 500.

### `GET /v1/refs/{key}`

Whether the catalog served has a live reference for the key, the key's
version and the rows it holds, from the catalog as loaded:

```json
{"key": "0f8fad5b-d9cb-469f-a165-70867728950e", "live": true,
 "version": 1765350000000, "rows": 412, "lsn": null}
```

A key that was removed is still known, at the version of its removal:
`"live": false`, `"rows": null`. On a node that writes, the lookup reads the
table of keys as it is, which can hold an operation that was applied and not yet
published to searches (a batch is published when it is done): the answer can be
a state ahead of its `lsn`, never behind it. `rows` counts each `(hash, time)` row once.
Status: 200, 400 for a key that is not a hyphenated UUID, 401 and 403 as for a
search (the `search` role), 404 for a key the catalog has never had.

The rows are counted for every reference at once, by one pass over the
catalog's postings (about 5 ns a posting on a laptop, so about 10 s at 2
billion), on the first lookup after a load, and kept at 4 bytes per
reference id. A server that has been asked counts a catalog before it
swaps it in, so no later lookup waits; one that never is asked never counts.

### `GET /v1/admin/digests`

The reference digests of the catalog as loaded: one line of JSON for every
live reference that has a key, sorted by key (its bytes, which is the order
of the UUID strings), streamed as `application/x-ndjson`:

```json
{"key":"0f8fad5b-d9cb-469f-a165-70867728950e","version":1765350000000,"rows":412,"checksum":"10174444404140520337"}
```

`rows` counts each `(hash, time)` row once, and `checksum` is the sum, modulo
2^64, of the XXH64 (seed 0) of each of those rows as eight bytes (the hash and
the time as little-endian `u32`s), written as a string of decimal digits
because a JSON number loses digits above 2^53 in many readers and a checksum
read wrong can read as equal. Two nodes that hold the same data answer the
same bytes, whatever their segments, merges or the order the rows came in, and
a row that differs changes its reference's line and no other: a restored node
is held against a follower with `cmp` or `diff` of two answers, and a store
against the system it was loaded from by a query on that system (ClickHouse's
`xxHash64` of the row as a `UInt64`, summed: the library's
[usage guide](../docs/USAGE.md) writes it out, and a run against ClickHouse 25.8
agreed line for line). A key that was removed, and a reference without a key,
have no line.

`x-catalog-version` (the loads since the server started) and
`x-catalog-generation` (the manifest generation; absent for a snapshot) say
which catalog the lines are of. `?threads=N` (1 to 64, 1 without it) is the
most threads the pass may take: the lines do not depend on it, and each thread
sums 16 bytes per reference id of its own, so leave the searches their cores
unless the node is idle (a restore under test, say).

The pass over the postings makes every digest before the first line is written;
it runs on a thread of its own, one at a time (a request meanwhile is a 503
with `retry-after: 1`), and takes time proportional to the catalog's postings:
on a laptop with other jobs running about 45 ns a posting on one thread with
the real catalog's 481,316 references (so about 90 s at 2 billion), 20 ns on
four and 14 ns on eight (the library's `CHANGELOG` has the measurements;
`cargo run --release --example overhead` prints the pass beside the first
`GET /v1/refs/{key}`, which counts rows in one pass of its own: on one thread
the digests took about 1.6 times as long). The lines are then written in chunks of 64 KiB, four of them
queued, so the answer is never held whole: the memory is the sums and the ids
of the references (20 bytes each) and under 400 KiB of chunks, and a caller
that reads slowly only slows the pass down. A caller that stops reading for a minute ends the
pass, which logs `stalled`; one that goes during the pass over the postings
does not cancel it, and the next request is refused until the sums are made. An answer that fails halfway ends the body as an
error, never as an answer that looks complete.

| Status | When |
|---|---|
| 200 | the digests, none for a catalog with no keyed reference |
| 400 | `threads` is not an integer from 1 to 64, or another parameter |
| 401, 403 | as for a search, the role being `admin` |
| 503 | not ready, or a pass is already running; `retry-after: 1` |

It is an admin route: it takes a token of the `admin` role, which no caller of
searches has.

### Keys

A search names its candidates by the keys that references were added with
(`CatalogStore::upsert`), saved in the catalog directory. A snapshot holds no
keys, and a directory may hold references added without one; callers cannot
use such a catalog, so the server refuses to serve it, and refuses a reload that
would bring one, unless `--allow-keyless` (or `allow_keyless = true`) says to
serve it for benchmarks. Candidates without a key then have `"key": null`,
and every key is unknown to `GET /v1/refs/{key}`.

### Health and metrics

- `GET /healthz`: 200 while the process runs (liveness). No token.
- `GET /readyz`: 200 once a catalog is loaded, 503 while draining
  (readiness). No token.
- `GET /status` (no token): the catalog served as JSON (generation, version,
  postings, references, segments, heap bytes, queued searches). A node of a
  group adds `group`: its id, its state (`leader`, `follower`, `candidate`,
  `learner`), the leader it knows, the term, the log positions it has
  appended, committed, applied, snapshotted and purged, the voters and
  learners, the log position of the entry that holds the membership in effect
  (`membership`), whether a change of it is under way (`changing`), on the leader
  how far each other member is behind (`replication`), and the address of its peer
  port. A node that is not in a group has no `group`, and its answer is what it
  was. Every node adds `release`: the release it is, the one before it that it reads, the
  level it writes at, whether the group is finalized, the formats it writes and reads and,
  in a group, the release each peer last said (see [Upgrades](#upgrades)).
- `GET /metrics` (a token of the `metrics` role): Prometheus text: searches by outcome, request and search
  latency histograms for each preset (and the work of a search: see [Observability](#observability)), queued searches, reloads and their failures, sync
  failures, the searches that carried an `x-min-lsn` and found the node behind
  it (`hashtally_min_lsn_waits_total`, `hashtally_min_lsn_timeouts_total` and the
  `hashtally_min_lsn_wait_seconds` histogram of how long they waited, which count only
  those searches), and the catalog's gauges. A node that writes adds the write
  path's: its latencies, batches, log positions and checkpoints (see
  [Write-path metrics](#write-path-metrics)), and with an archive the log
  archive's (see [Log archive](#log-archive)). Every node adds the refusals, the
  requests each token made, the reloads of the credentials and the TLS handshakes
  (see [Security](#security)), and `hashtally_release`, `hashtally_format_level` and
  `hashtally_finalized` (a group adds `hashtally_peer_release{node}` and the hellos it refused,
  see [Upgrades](#upgrades)).

### The contract

[`openapi.json`](openapi.json) is the API above as an OpenAPI 3.1 document:
every path and method, each parameter and header with its range, every status
code with its headers, and the shape of each body. It lists what the server
serves today; the paths still to come are added with the routes.

It is written by hand and held to the server by `tests/openapi.rs`, which CI
runs (`cargo test --test openapi`). The test starts nodes on small catalogs
and sends every route the requests the document describes: every status code
it lists, each parameter and header at its example, at the ends of its range
and past them, whole rows and other lengths of body (for a JSON body, its example,
the example with a member added or missing, and text that is not JSON), and each route no token, a token that is not one and a token of
each role, expecting the 401, the 403 or the answer that the `security` of its
operation says. It fails on a path,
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

## Security

The client port speaks TLS 1.3 and nothing else, and every route but three probes
takes a token. There is no plaintext port, and no flag, key of the file,
environment variable or build feature turns TLS or the tokens off: a node that is
not given a certificate, its key and tokens ends at start, before it opens its
store, with a `failed` line that says which is missing (exit code 1; a certificate
without a key, or the other way round, is a mistake of the command line, exit code
2). The peer port is mutual TLS under the group's authority (see *The peer
port*); this section is about the client port.

| Option | |
|---|---|
| `--tls-cert FILE`, `--tls-key FILE` | the PEM files of the certificate the client port serves (the chain, the node's own first) and its private key |
| `--tokens FILE` | the tokens, below |
| `--credentials-poll-ms N` | how often the three files are looked at for a change, 5000; 0 looks when the node gets `SIGHUP` only |
| `--header-timeout-ms N`, `--body-timeout-ms N`, `--write-timeout-ms N` | the clocks on a connection, 30000, 30000 and 60000 (below) |
| `--max-connections N`, `--max-inflight-bytes N` | the most connections, 1024, and the most bytes of request bodies being read at once, 268435456 (below) |

In the configuration file they are `tls_cert`, `tls_key`, `tokens`,
`credentials_poll_ms`, `header_timeout_ms`, `body_timeout_ms`, `write_timeout_ms`,
`max_connections` and `max_inflight_bytes`.

### Who reaches what

A node has two ports, and what is reachable on each is the whole of the threat
model:

| Port | Who is meant to reach it | What it gives, to whom |
|---|---|---|
| the client port (`--listen`), TLS 1.3, no client certificate | the services that search and write, a scraper, an operator: anywhere that can be reached by a caller that holds a token; keep it in the private subnets of the deployment | `GET /healthz`, `GET /readyz` and `GET /status` to anyone who can connect; everything else to the holder of a token of the role the route takes |
| the peer port (`--peer-listen`), mutual TLS | the other nodes of the group, and nothing else: a firewall or a security group of the group's own nodes | a certificate of the group's authority and the group's name, then the replication, the votes, a checkpoint and the writes that a follower forwards to the leader: a peer is trusted with the whole of the data |

A caller that reaches the client port without a token can connect, keep a
connection for as long as the clocks below allow, and read the three open routes. It
is refused with 401 on every other route, and on any path under `/v1/admin/`
whether a route is there or not (a path elsewhere that is no route is a 404 to
anyone, and the admin's token is told 404 or 405 for one under `/v1/admin/` that
is not), and before any of its body is read or kept. The `/status` of a
node in a group names the members and the address of its peer port: that is
what an operator wants to see and it is open by design, so the port that
serves it is not for the internet.

What each role can do (the four are in *Tokens*):

| Role | Routes | Can do |
|---|---|---|
| `search` | `POST /v1/search`, `GET /v1/refs/{key}` | read: find which references a sample resembles; fetch a reference's rows |
| `write` | `PUT /v1/refs/{key}`, `DELETE /v1/refs/{key}`, `POST /v1/refs:batch` | change the catalog: add, replace, remove references; no reads of rows |
| `metrics` | `GET /metrics` | read counters and gauges: the sizes of the catalog and the counts of the refusals; no data |
| `admin` | `GET /v1/admin/digests` and everything else under `/v1/admin/` (the group's members now; the routes that later releases add are the admin's by that prefix) | read the digests of every reference, and change the group's membership: a caller with it can add a node that holds all the data, or take a node out |

One token has one role, and a role is not more than its routes: the admin's
token is refused on `POST /v1/search` (403) as the search token is on the
digests. That the route table and the prefix agree is checked at build: a
test fails for a row under `/v1/admin/` that says another role, and for a
fourth route that takes no token; the router overrules such a row anyway, so
a route that is added under the prefix and forgets its role is the admin's.

### TLS

TLS 1.3 only, on rustls with ring, the provider the peer port uses (AES-128-GCM
first, ChaCha20-Poly1305 after), and the protocol the connection speaks is
HTTP/1.1. A client that speaks only TLS 1.2 is refused, and plain HTTP to the
port gets no HTTP back: the first bytes are not a handshake, so the node
answers with a TLS alert, or nothing, and closes the connection, and a probe, a
scanner or a mistaken URL learns nothing about what is behind it. The node serves one certificate whatever name the client asks
for (the server name it sends is not looked at), so the certificate names the
node as callers reach it: a DNS name or an IP address in its subject
alternative names, and a client verifies that. OpenSSL's strict verification, which
Python 3.13 and later turn on, also wants an authority key identifier in the
certificate (`authorityKeyIdentifier=keyid` among the extensions of `openssl x509
-req`). No client certificate is asked
for: a caller shows a token, and the mutual TLS is the peer port's. A handshake
that has not finished in 5 s is closed, and no more than 512 are under way at
once (a connection past that is closed at once), so connections that begin a
handshake and stop hold up no request that is being served (the tests hold forty).
After it, the clocks of *Slow and greedy callers* below are on the connection.

### Tokens

A token is an opaque string of 32 to 256 characters of the alphabet of a bearer
token (letters, digits and `-._~+/`). A caller sends it as `authorization: Bearer
TOKEN`: the scheme in any case, one space, one token, one header. There are four roles,
and a token has one:

| Role | Routes |
|---|---|
| `search` | `POST /v1/search`, `GET /v1/refs/{key}` |
| `write` | `PUT /v1/refs/{key}`, `DELETE /v1/refs/{key}`, `POST /v1/refs:batch` |
| `admin` | `GET /v1/admin/digests`, and the membership routes under `/v1/admin/members`, `GET` included |
| `metrics` | `GET /metrics` |
| none | `GET /healthz`, `GET /readyz`, `GET /status` |

The roles are exact: a token of one role is no good for a route of another, the
admin token included, so a token that leaks (the search token is in every caller)
is worth what its role is and nothing else. The three routes with no token are
what a load balancer, an orchestrator and an operator's first look need;
`/status` shows positions and counts, and in a group the peer port's address,
and is kept open as the membership routes' notes decided.

A request with no `authorization` header, with more than one, with one that is not
`Bearer TOKEN`, or with a token no role has is a **401** (`www-authenticate:
Bearer`); one with a token of another role is a **403** that says which role the
route takes. Both have the usual `{"error": "..."}` body, and neither says anything
of the token, which is never echoed. The check is the first thing a route does:
before the body is read, a parameter is looked at or a search joins the queue, so a
caller without the token learns nothing about the route (a body over the limit is
a 401 for them and a 413 for a caller with the token). A path that is no route is
a 404, and a method a path does not take a 405, for every caller.

The node never keeps a token. At start it reads the file, keeps the SHA-256 of
each token (at most two for each role, eight in all) and drops the text. A token
a request presents is hashed and compared in constant time with every hash,
none skipped, and the answer is made when all are compared, so the time taken
says nothing of how near a wrong token came to a right one. Debug output of the
tokens holds counts, never a token; an error about the file names the line and
the rule, never the token.

The file has a role and a token on each line; lines that are empty or start with
`#` are not read. Every role has one token at least and two at most, and no token
is listed twice. A file that breaks a rule is refused whole, with the line.

```text
# a rotation in progress: the old token and the new one
search  Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1
search  b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p
write   mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i
admin   Zc7YrTn4XwVqLk2oMs9PbJhUfAe3dG5i
metrics R1tWz8KbNxQy4LcVo6SdJmFh2UaEg7pP
```

Make a token from the system's random source, 256 bits of it: `openssl rand
-base64 32 | tr '+/' '-_' | tr -d '='`. A group's nodes check the token at the node
that takes the request, whatever the route does next: a follower that forwards a
write to the leader has checked the write token, and the forwarding is the peer
port's, under the group's certificates, not a caller's token.

### Delivery

The certificate, its key and the tokens are **files the deployment writes**, from
SSM Parameter Store (SecureString) or whatever holds them; the node has no SSM or
AWS client, so it needs no IAM permission, no SDK in the binary and no network to a
secret store, and the same node runs on a laptop, in a container and on a host. The
deployment writes them to a tmpfs the node's user alone reads (`/run/hashtally/`,
mode 0600), as it writes the peer certificates, and writes a new version beside
the old and renames it over (so a node never reads half of a file). The files are
paths on the command line; the tokens are never a flag or an environment variable,
which every user of the machine can read in the process list and which container
tooling prints.

### Rotation, with no restart

The node reads the three files again when they change: every
`--credentials-poll-ms` it reads them and compares their SHA-256 with what is in
force, and a `SIGHUP` does it at once (a deployment that has just written new files
signals the node, and a node whose poll is 0 looks on the signal only). New
tokens or a new certificate replace the old in one step (an atomic swap): a request
is checked against all of the old or all of the new, never part of each, a request
under way is not touched, and a connection that is open goes on with the
certificate it was made under while the next is made under the new one. Nothing
is refused for a rotation that its caller did not have a token or a trust for.

A file that is not good (it does not parse, a token is short or twice there, a
role has none, the key is not the certificate's, a file is gone) is refused whole:
the credentials in force stay, the reload is counted, and the node logs it once for
each message, so a file that stays bad makes one line, not one for each look (`error`
says what is wrong, never a token). The certificate and its key are two files: a
reload that falls between their renames finds a key that is not the certificate's,
refuses it, and takes the pair on the next look, when the second has arrived.

A token is rotated in three steps, with the two a role can have:

1. Add the new token beside the old, so the role has two; the node takes it.
2. Move the callers to the new one. `hashtally_auth_token_requests_total` counts
   the requests that presented each token by role and place in the file (`slot` 1
   or 2), so the old token's count stops when the last caller has moved.
3. Remove the old token from the file; the node takes that.

A third token for a role is refused (the file is whole or it is not), so one
rotation of a role is under way at a time; the count of a token restarts at 0 with
each file taken. A certificate is renewed by writing the new files and signalling
the node. The peer port's certificates are read at start, and a group rotates them by a
rolling restart, a node at a time (a quorum stays up); the nodes do not read those
again, which is a limit of this release.

### What it logs and counts

A line about a caller names its role and never its token, its address or anything
else it sent (the client port's lines, and the peer port's: a refused or failed
peer connection is a line with its reason and no address). The addresses that do
appear are the group's own: a member's, from the configuration or from a change of
the membership, in the lines about it and in the log's account of a write that
could not reach the leader; a caller is answered in words of this node's, never
with those. `denied` (a request refused, warn) is written at most once a second,
with the count of the refusals since the last that were not (`also`), so a client
that retries a wrong token a thousand times a second cannot fill the log or hide
what is in it; `tls_handshake_failed` is limited the same way. `credentials_reloaded`
and `credentials_reload_failed` are in the table of events (see Logs). In `/metrics`:

| Metric | |
|---|---|
| `hashtally_auth_denied_total{reason}` | refusals: `missing`, `malformed`, `unknown` (401), `forbidden` (403) |
| `hashtally_auth_tokens{role}` | tokens in force for the role |
| `hashtally_auth_token_requests_total{role,slot}` | requests that presented each token since the file was taken |
| `hashtally_credentials_reloads_total{what,outcome}` | reloads of the `tokens` and the `certificate`, `ok` or `failed` |
| `hashtally_credentials_loaded_timestamp_seconds{what}` | when each was taken: a renewal that never arrived is a timestamp that stops |
| `hashtally_tls_handshakes_total{outcome}` | handshakes: `ok`, `failed`, `timeout`, `shed` (past the 512 under way, or past `--max-connections` open) |
| `hashtally_search_memory_bytes` | bytes the search threads hold of `--search-memory`, what they keep between searches included |
| `hashtally_search_memory_refusals_total` | searches refused for want of that memory: 503 where others held it, 422 where the search asked for more than one may have |
| `hashtally_searches_abandoned_total` | searches a thread did not run, or stopped, because their deadline had passed or their caller had gone |
| `hashtally_requests_busy_total` | requests answered 503 before their body was read, because the bodies being read had no more room (`--max-inflight-bytes`) |

Alert on a failed reload, which means a rotation that did not happen, and on
`unknown` refusals that climb, which are a caller with a token the node has not got (a
rotation that left one behind) or someone guessing.

### Slow and greedy callers

A caller that connects and says little, or says a great deal, holds what the node
gives it for as long as it likes unless something ends it. Each of these has a bound,
and each bound is a number in the configuration, not one of whoever calls:

| What the caller does | What the node does |
|---|---|
| opens connections and stops in the handshake | closes at 5 s; at most 512 at once |
| opens connections and keeps them | at most `--max-connections` (1024) open, handshakes included; one more is closed at once and counted as `shed` in `hashtally_tls_handshakes_total` |
| sends the head of a request slowly, or not at all (slowloris) | `--header-timeout-ms` (30 s) for the whole head, from when the connection starts to wait for it: one clock, not one for each byte, so a byte every few seconds gains nothing; the same clock ends a connection that is idle between requests; a head over 64 KiB is refused and the connection closed |
| sends a body slowly, or stops | `--body-timeout-ms` (30 s) from the head to the last byte; the answer is 408 and the connection is closed |
| sends a body that is over the limit, or says it is | 413: for a body that says it is too long, at once, before a byte is read; for one that does not say (chunked), at the limit: `--max-body` (8 MiB) for a search, `--max-write-body` (16 MiB) for a write, 4 KiB for a change of the membership; a reference of more than `--max-rows` (1,000,000) rows is 413 whether it comes in a `PUT` or in a batch, and a row count in a batch that is more than the rest of the body holds is refused without being believed |
| sends many bodies at once | `--max-inflight-bytes` (256 MiB) in all, counted by the length each says (the route's limit for one that does not): a request that would pass it is answered 503 with `retry-after: 1` before its body is read, and counted in `hashtally_requests_busy_total`; the room is given back when the request is answered or dropped. A caller without a token is refused before it is counted |
| asks for more searches than the node can run | the queue of `--queue` searches is bounded: 503 and `retry-after` at once, as before |
| sends searches that count many votes (a large body at a low floor, which most references survive) | `--search-memory` in all, a quarter of the machine's memory or of the container's limit unless it is set: a search asks for its buffers before they grow. One that finds the memory held by others is answered 503 with `retry-after: 1`; one that asks for more than a single search may have is a 422, which says both numbers (it asks as it grows, so it can meet the 503 first while others hold the memory). Both are counted in `hashtally_search_memory_refusals_total` |
| goes away, or lets its deadline pass, with a search queued or under way | a queued one is not run, and one under way stops when it next asks for memory (`hashtally_searches_abandoned_total`); one that asks for no more runs to its end |
| writes faster than the node can log | the write queue of `--write-queue` (64 MiB) is bounded for a node of a group as for one that is not: 503 and `retry-after` at once |
| does not read its answer | `--write-timeout-ms` (60 s) with no byte of it taken ends the connection |
| keeps a connection open as the node is told to stop | the node waits for the requests that are being answered, and for no longer than its drain; a caller that has stopped sending is ended by the body clock, and the process exits |

So the memory that callers can make a node hold in request bodies is the smaller
of `--max-connections` times the biggest body and `--max-inflight-bytes`, and the
connections are at most `--max-connections`, whatever the callers do. What the
bounds were measured to do is in *What it costs*.

The search threads keep buffers between searches, and those count as well: each
keeps `--scratch-limit` (256 MiB) at most, and all of them half of
`--search-memory` at most. A single search may have what is left when every other
thread keeps all it may, which is at least half. What the bound does not cover is
small or fixed: 8 bytes a reference for each search thread, the query, and the
candidates of the answer.

The connection cap bounds memory; it does not share the connections out. A caller
that holds all of them (with a token or without) leaves no room for another, a
health probe included, until it lets go or the head clock ends its idle ones.
Against a caller of that kind the cap is a backstop: put the client port behind a
network control that limits connections for each source address.

### Checked where

| Input | Where | What is checked |
|---|---|---|
| the TLS handshake | `tls.rs` | TLS 1.3 only; the time and the number of handshakes; the certificate is the node's |
| the head of a request | `serve.rs` (hyper) | the clock and the size of the head; HTTP/1.1 only; keep-alive for an idle time |
| the token | `auth.rs`, in front of every route | the role the route's row takes (`/v1/admin/` forced to admin), the token against the role's two, a constant-time comparison of SHA-256 hashes; refusals are counted and logged one a second |
| the body | `serve.rs`, `http.rs` | the room (`admit`), the length (`DefaultBodyLimit` and the declared length), the clock (`Timed`, put on the body by `clock`) |
| a search's body and query | `pool.rs`, `http.rs` | rows are 8 bytes each (400 otherwise); parameters are known names with numbers in range (400 or 422); `x-deadline-ms` is a number and is cut to `--deadline-ms`; `x-min-lsn` waits no longer than the deadline |
| a write's body, `x-version`, key | `write_api.rs`, `ops.rs` | rows are 8 bytes each and at most `--max-rows`; a batch's records are walked with every length checked against what is left of the body before it is trusted; the key is 16 bytes of a UUID; the version is a number |
| what a write answers | `write_api.rs` | a write that fails is answered with a sentence of this node's (`the write failed (see the log)`), never an I/O error, a path or the address of a peer; the details go to the node's log |
| a frame of the peer port | `raft/net/wire.rs` | 64 MiB at most, and not reserved before the head is read; every count in a frame is checked against the bytes the frame has; the hello names a protocol this build speaks; 64 connections at most |
| the S3 service's answers | `archive/s3/xml.rs`, `s3.rs` | the XML is read with no recursion and no expansion of anything but the five entities and character references; a key that a listing returns is checked as a key (no `..`, no leading `/`) before it is used |
| an archived checkpoint's description and manifest | `archive/checkpoints.rs` | the format, the key it is stored under against the position it says, the names of its files against the names a catalog directory has, the lengths and the hash of each object when it is fetched; the total of the lengths stops at the largest number |
| the tokens file | `auth.rs` | UTF-8, a role and a token a line, 32 to 256 characters of the bearer alphabet, two to a role |

### Fuzzing and review

Each parser of bytes that a caller or the archive supplies has a fuzz target in
[`fuzz/`](fuzz) (its own workspace, like the library's): the body of a batch and of
a single write with its headers, the body and the query of a search, the frames
and the hello of the peer port, the S3 service's XML, an archived checkpoint's
description and its manifest, and the tokens file. `cargo +nightly fuzz run batch "$(mktemp -d)" corpus/batch`
from `server/fuzz` runs one (its first directory keeps what the run finds, so that the seeds stay the small ones that are committed); the corpora are small seeds made from real inputs
(`cargo run --bin seeds -- corpus` makes them again) and a time-boxed run of every target is in the
nightly workflow. Each target checks what must hold of what it accepts (an
accepted batch encodes to what it parsed from, an accepted token is in the file
for its role), not only that it does not crash.

What the fuzzers found, and the review of the routes, the limits and the logs
found, was fixed with a test each:

- the client port had no clock after the handshake (`axum::serve` sets no timer, so
  hyper's head timeout is not applied) and no limit on connections: a slow head, a
  slow body and an idle connection could be held for ever, and so could the memory
  of a body; both are bounded now (*Slow and greedy callers*);
- a path under `/v1/admin/` that no route handled was a 404 to any caller, which
  tells the holder of no token that the path is there or not, and a route added there
  without a role would have been open: the prefix is the admin's now, in the router
  and in a test of the table;
- a write on a node of a group was held in the queue by the node's memory only: it takes
  its bytes from the write queue as the writes of a single node do;
- the sum of the lengths of an archived checkpoint's files overflowed when a
  description said lengths that are not possible (found by the `checkpoint` target);
- a write that failed answered with the text of the I/O error or of the peer it could not
  reach, which includes addresses and paths: it says what happened in words of
  this node's, and the log has the error;
- an S3 answer of nothing but `&` (a listing page may be 16 MiB) took time that grows with the
  square of its length to decode, because each `&` looked for its `;` to the end of the
  text; it looks for one entity's length at most;
- the peer port's log lines named the address of whoever connected: they do not.

What is left: `/status` is open and names the peer
address of a node, which the operator who wants to hide it does with the network;
a batch is limited by its bytes and by `--max-rows` for each reference, not by the
number of its records (about 578,000 removals fit in 16 MiB, each a short walk in the
log); and a token is a bearer secret: anyone who is given the `search` token can search as
fast as the node answers, and the only limit is the node's own queue.

### What it costs

Measured on the laptop of the tables below while other jobs kept it at a load of 8 to 14
on 8 threads (so absolute times moved by up to a factor of two from run to run, and only
what a run compares with itself, or what an interleaved pair of runs shows, is worth
reading; the ranges are the spread):

| | |
|---|---|
| the token check, alone | 380 ns at the median of 17 runs (254 to 472 ns): the SHA-256 of a 43-character token and eight constant-time comparisons, an atomic add and the load of the tokens; 500 to 820 ns for a token of the longest length, which is not hashed past 256 characters. Against 60 to 250 µs for the smallest request through the server: well under 1% |
| TLS on a request, on one open connection | the same queries over TLS 1.3 and over plain HTTP on two connections, in turn, 11 runs: a search takes −0.3 µs at the median more over TLS (−58 to +48), an empty request +0.6 µs (−17 to +37): too little to tell from noise; the records are a few KB of AES-GCM |
| a new connection | with its first request, 0.53 to 0.78 ms plain and 4.8 to 5.7 ms over TLS (client and server in one process, one handshake in 4.3 to 5.1 ms of its own, 6.2 to 7.0 ms at the 99th percentile): reuse connections, as the Python client does |
| the write path, 4,000 writes of 2,000 rows, 4 at a time (`examples/writeload.rs`, plain HTTP to the node before, TLS and a token now, a run of each in turn) | 6 runs before, 5 now (others were halved by other jobs' use of the disk, before and after alike): 432 to 580 writes a second before and 385 to 606 now, at about 2.6 ms of the node's CPU for each write before and after (1,036 and 1,061 CPU-ticks of 10 ms for a run, noise 5%); peak memory 580 to 640 MB both |
| searches at 300 a second for 10 s alongside | 3 runs now, 2 before: p50 2.1 to 2.3 ms both, p99 3.4 to 3.7 ms before, 3.7 to 4.3 ms now; 0.67 to 0.81 ms of the node's CPU for each search before, 0.74 to 0.77 ms now. The slowest requests (p99.9 5 ms before, 21 to 39 ms now, maximum 5 to 8 ms before and 25 to 48 ms now) are probably the connections the client opens as its requests overlap, each with its handshake of about 5 ms on a busy machine (not checked one by one); the two legs on one open connection above show no such tail |
| the clocks and the room for bodies, on small searches (400 rows, TLS, 4 search threads, 16 and 64 connections) | two nodes at once on separate cores, each with its own load generator, the build before and the build now in turn, 24 pairs on a machine at a load of 11 to 21: the median of the ratio (now over before) is 0.97 at 16 connections and 1.00 at 64, with pairs from 0.91 to 1.22; two copies of the build before, as a pair, differ by 5 to 8% in a single pair, so the cost, if it is more than 0, is under 3%. (A first version, with a lock for the room and a timer for each request, was 11 to 20% slower in this test: the room is now one atomic add and the clocks are lazy, one timer for each connection, set only when a request waits.) Writes of 2,000 rows and bulk `PUT`s of 100,000 rows were the same before and now (runs one after the other) |
| callers that send more than the node can hold: 128 connections, each sending 2 MiB search bodies, 2 search threads, queue of 16, a store of 1,000 references of 2,000 rows | the node's peak memory was 492 to 534 MB before (159 MB at start) and 239 to 247 MB with `--max-inflight-bytes 33554432`: the requests that find no room are answered 503 before their body is read (114 answered 200, 118 in the other run, against 939 and 452 before, as callers whose connection was closed by a 503 connect again). With the defaults and 400 connections: 1.04 to 1.06 GB before, 474 to 511 MB now. For searches that are a few KB, so that the CPU is what is short (1 search thread, 512 connections), before and now are the same: 25.3 to 26.3 thousand a second, p99 45 to 48 ms, 234 to 241 MB |
| a flood of connections: 600 callers against `--max-connections 256` | the node's memory stays at 168 MB (189 MB before, with no cap) and its CPU under half of that before (1,181 ticks of 10 ms against 2,712); the callers past the cap get the end of the connection in the handshake |
| the binary | 15.3 MB before, 15.6 MB now (rustls was in it for the peer port and S3) |

### On your machine, and in tests

There is nothing to turn off, so a laptop runs the real thing: `cargo run --example
dev_credentials -- DIR` makes an authority, a certificate for `localhost` and the
loopback addresses, and a tokens file with two for each role (`ca.pem`, `node.pem`,
`node-key.pem`, `tokens`), and `examples/run-client.sh` uses them. What it makes is
for a laptop. The library's tests and the harnesses make their own for each run
(`tests/support/certs.rs`, `credentials.rs`): an authority, a certificate for the same
names and two random tokens for each role, written into each node's directory, and
the shared test client (`tests/support/client.rs`) speaks TLS 1.3, trusts that
authority, and sends the token of the role of each route (a second table of roles,
written out apart from the server's, in `credentials.rs`). A router made in process
with `Node::router` (what most tests drive) checks tokens too, and a test that
makes one gives it `TokenSource::Fixed`: that is the library's, for tests and for
programs that embed a node, and the binary's flag has no such form. The only
function that serves a router on a port is `serve_on`, which takes a TLS
configuration.

## Observability

What the node reports for an operator to read, and what is built on it: the metrics the alerts need, errors to
Sentry, the alerts as Prometheus rules, and a Grafana dashboard. The files are in
[observability/](observability/). The log's lines are in [Logs](#logs); what the other parts count is in
their own sections, and the alerts name them.

### What a node reports, that it did not

| Metric | |
|---|---|
| `hashtally_request_seconds{preset}`, `hashtally_search_seconds{preset}` | the two latency histograms, for each preset: arrival to answer, and the search on its thread (they were one series of each for the node; the old queries need `sum by (le)`). The bounds are 0.25 ms to 5 s and include 50 ms and 250 ms, the targets of the specification |
| `hashtally_search_target_seconds{preset}`, `hashtally_search_over_target_total{preset}` | for a preset with a `target_ms` (1 to 60,000): the p99 it is to have, and the requests that took longer: the p99 is over the target when more than one in a hundred is, which needs no interpolation between buckets. A request cannot set a target |
| `hashtally_search_query_rows{preset}`, `hashtally_search_candidates{preset}`, `hashtally_search_vote_bytes{preset}` | the work of a search: rows of the query, candidates found, the most bytes held for the votes of the survivors (8 a vote: what is left to count after the pass over the postings). Histograms in powers of four |
| `hashtally_raft_quorum_ack_age_seconds` | on the leader: seconds since a majority of the voters last answered it; not said by a node that does not lead. A leader that no majority hears does not step down by itself, and keeps saying `hashtally_raft_leader 1` while it takes no write: this is what tells it from one that commits (found by the staged run: the two killed followers left a leader that no alert on the leader's own gauge could see) |
| `hashtally_raft_replication_lag_seconds{node,role}` | on the leader: how long each other member has been behind its log, since the leader's log first went past what the member has; 0 for a member that has it all, so a group that is not written to is never behind. The leader samples its last position once a second into a ring of 128, and the ring is cleared when it stops leading |
| `hashtally_tls_certificate_not_after_timestamp_seconds{certificate}` | when the `client` port's certificate, this node's `peer` certificate and the `peer_ca` authority (the first to end of its certificates) end, as Unix seconds, taken again at each reload. Read from the DER (`x509.rs`: the few elements before `notAfter`), so that no X.509 parser is in the build; a node that does not have one does not say it |
| `hashtally_drill_last_run_timestamp_seconds`, `hashtally_drill_last_success_timestamp_seconds`, `hashtally_drill_last_failed`, `hashtally_drill_record_checked_timestamp_seconds`, `hashtally_drill_record_errors_total` | on a node with an archive: the last restore drill, as the archive's record of it says (below) |
| `hashtally_sentry_events_total{outcome}` | on a node that reports to Sentry: what became of its error events |

A scrape of a node of 3 presets is about 38 KB of text, made in the room the last one took (one allocation).

### The last restore drill, and how its result reaches Prometheus

The drill is a command that ends, run by a job on a runner that is not one of the nodes, and Prometheus scrapes
things that stay. The choices were a push gateway (one more service to run and reach from the runner, whose series
stay at the last value for ever: it needs a rule of its own to tell a stale one), a file for a node exporter on the
host that runs it (the host is a runner that ends), an admin route on a node that the job calls (the node holds the
result in memory, so a restart loses it, and a drill that cannot reach a node cannot say it failed), and a record in
the archive. The last is what is built: **`hashtally-server drill` writes its verdict to `drills/last.json` in the archive it
proved** (`--no-record` leaves it out; failing to write it is exit 1 after the verdict is printed), and every node
that has an archive reads that key every five minutes (`--archive-drill-ms`) and reports it. The record lives with what it
vouches for; it needs nothing the job and the nodes do not have already, and a node that is replaced says the same as
the rest at once. It keeps the time of the last drill that passed across the ones that failed (`last_success`), which
is what "none in 8 days" reads. The drill that failed is an error event on every node, once, so that it reaches Sentry.

What it costs: the drill's credentials need the right to write that one key (`s3:PutObject` on `drills/last.json`; the
rest of the drill only reads); and a group that never ran a drill alerts "none in 8 days" from the start (the
alert is `HashtallyDrillMissing`; run a drill when the group is made). If no node can read the record, what the nodes say is
what they last read, so `HashtallyDrillRecordUnreadable` fires when a node has not read it for 30 minutes.

### Errors to Sentry

Off unless a DSN is configured: `--sentry-dsn-file FILE` (`sentry_dsn_file`) names a file the deployment writes, as it
writes the tokens (a DSN is a secret and is never a flag or an environment variable, and is never logged: its `Debug`
says `Dsn(..)` and an error about the file does not quote it), and `--sentry-environment NAME` says what the events
call their environment (`production`). A file that is not good stops the start. Every event the log writes at the
level `error` is also sent: the node's own operations that failed (`node_failed`, `write_failed`, `archive_log_failed`,
`checkpoint_archive_failed`, `archive_collect_dangling`, `drill_failed`, `credentials_reload_failed`, `ids_exhausted`,
`search_panicked`, `failed` and the rest). An event is its name, its fields and the node's number; the text of a field is cut at
1,024 bytes and loses any run of 32 letters, digits, `-` and `_`, which is the shape of a token, of a reference's key and
of a digest; the node sends no host name or address of its own, though a line that is about a group member carries the member's peer address, as the log does
(see [What it logs and counts](#what-it-logs-and-counts)), and none of these events carries a request's contents (the log's tests
hold that). A fault that repeats is one issue: a kind of event may send 5 in a burst and then one in 10 s.

**A Sentry that is slow or dead costs the node nothing.** An event is offered to a queue of 32 with `try_send` by the thread
that logs it and a task of its own sends them, each request with 5 s; an event the queue has no room for, or the
limit, or a 429 (Sentry's `Retry-After`, up to 15 minutes) holds back, is dropped and counted in
`hashtally_sentry_events_total{outcome}` (`sent`, `failed`, `queue_full`, `rate_limited`, `paused`). A node that stops waits a second for
the queue at the most, and only when it holds something. `HashtallySentryFailing` is the alert.

**Why not the `sentry` crate.** With its default features it adds 70 crates to the 113 of the server, openssl, openssl-sys and
native-tls among them; with `reqwest` and `rustls` it adds 64, with aws-lc-rs and aws-lc-sys. `deny.toml` bans all of them, the
build's TLS is rustls on ring, and the node would carry a second HTTP client. What the crate does that this does not
(stack traces of a panic, breadcrumbs, release health) is not what is wanted of a node whose errors are events already.
`src/sentry.rs` is one file over the HTTPS client of the S3 backend and adds no dependency. It was tried against a fake
endpoint on the loopback only (`http://` is taken only for such a host); no event was sent to Sentry's service.

### Alerts

[`observability/alerts.rules.yml`](observability/alerts.rules.yml) is a Prometheus rules file: 32 alerts, each with a `severity`
(`critical` for what wakes somebody, `warning` for what can wait for the day, `info`), a `summary` of one line and a
`description` that says what to look at first. Load it with `rule_files:` and route on `severity` in Alertmanager. It assumes
a scrape job named `hashtally` (what the `up` and `absent()` rules read; `sed` it if yours is not), a `group` label on the
targets of each group if you run more than one (without it the rules take all the nodes for one group), and a scrape every
15 s with the `metrics` token: the no-leader alert is 10 s and cannot be seen sooner than one scrape.

**The first deployment has no Prometheus today**, and alerts on its other services elsewhere, in rules of that product's own: the file is what the
specification asks for and what the staged runs prove, and it needs a Prometheus, vmalert or a ruler that is fed by the scrape. Where it is evaluated, and so which of
Alertmanager's routes carries it, is a decision of the owner. The expressions are the part that carries over to another rule engine.

| Alert | Severity | Fires when |
|---|---|---|
| `HashtallyNoLeader`, `HashtallyLeaderWithoutQuorum` | critical | no node says it leads, for 10 s; a node says it does and no majority has answered it for 10 s (it does not step down by itself, so the first cannot see it) |
| `HashtallyNodeBehind` | warning | the leader has been past a node's log for 30 s |
| `HashtallyRaftFailed` | critical | a node stopped for a failure of its log or state machine |
| `HashtallyNodeDown`, `HashtallyNoNodes`, `HashtallyNotReady` | warning, critical, warning | a node is not scraped for a minute; no scrape job named `hashtally` exists; a node is unready for 10 minutes |
| `HashtallyDiskFilling`, `HashtallyDiskFull` | warning, critical | a disk is over 80 %; a node refuses writes at its line |
| `HashtallyWalSyncSlow` | warning | the p99 of the log's sync is over 50 ms for 5 minutes |
| `HashtallySearchOverTarget` | warning | more than 1 % of a preset's requests (at least 5) took longer than its target, over 5 minutes |
| `HashtallyArchiveLag`, `HashtallyArchiveBlocked`, `HashtallyArchiveClockSkewed` | warning, critical, critical | the oldest record not archived has waited over 60 s (on the node that ships the log, the leader: a follower's figure is not the archive's, and was over 19 s in a calm group; it counts from the first look at it, also while the archiver is blocked or cannot read the archive); the archiver will not continue; S3 refuses for the clock |
| `HashtallyNoArchivedCheckpoint` | critical | writes were applied and the newest archived checkpoint is 30 minutes old (or no node reports one) |
| `HashtallyDrillFailed`, `HashtallyDrillMissing`, `HashtallyDrillRecordUnreadable` | critical, warning, warning | the last drill failed; none passed in 8 days (or none is known); the record cannot be read for 30 minutes |
| `HashtallyCollectorDangling`, `HashtallyCollectorStale`, `HashtallyCollectorInactive` | critical, warning, warning | a kept checkpoint names an object the archive lacks; no pass finished in 2 hours; no node collects for an hour |
| `HashtallyCredentialsReloadFailed`, `HashtallyCredentialsStale`, `HashtallyAuthDeniedClimbing` | warning | a rotation did not load; none taken in 100 days (a policy: set your own); more than 0.5 a second refused for an unknown or forbidden token |
| `HashtallyCertificateExpiresSoon`, `HashtallyCertificateExpiresVerySoon` | warning, critical | a certificate ends in 14 days, in 3 |
| `HashtallyReferenceIdsRunningOut`, `HashtallyReferenceIdsNearlyGone`, `HashtallyReferenceIdsMostlyGarbage`, `HashtallyWritesRefusedForIds` | warning, critical, warning, critical | the three expressions of [Reference ids that run out](#write-path-metrics) and the refusal itself |
| `HashtallyLogLinesLost`, `HashtallySentryFailing` | warning, info | the log's reader fell behind; Sentry does not take the events |

**A group that is written to least must not alert, and a node that is down must not silence.** The lag, checkpoint and sync alerts read the
work done (a peer with everything is 0 seconds behind; a checkpoint is due only where the applied position is past the archived one;
a histogram is read as a rate, so no writes is no value), and an alert that reads the group aggregates over the nodes that answer
(`max by (group)`), so that a node that is gone does not take its series with it; the two that must hear of the archive from somebody
(`HashtallyNoArchivedCheckpoint`, `HashtallyDrillMissing`) also fire when no node says anything of it. A deployment without an archive
deletes the archive, drill and collector groups of the file, a single node the group's.

**What proves them.** [`alerts.test.yml`](observability/alerts.test.yml) and
[`alerts.days.test.yml`](observability/alerts.days.test.yml) are promtool's unit tests (43 cases), run by CI from the image of Prometheus 3.16.0 by its digest: for every
alert a case that fires it, and the cases that must stay quiet (an idle group, a gone node, a value just under its line, one
leader, a drill each week, a follower's archive lag). And `tests/faults/alerts.rs` (`staged_alerts`, in the nightly job: 7.5 minutes here, 30 at the most) fires **23 of the 32** in a real group of three
containers on a network of their own, an archive on a small volume that all three share and a Prometheus in a container that scrapes them over TLS and loads the shipped rules (the pinned image), in this order:
a calm of 30 seconds with writes going on, in which nothing may fire; wrong tokens; a node starved of CPU with a preset whose target is 1 ms; a node cut off; the leader's two followers killed
(`LeaderWithoutQuorum`); the leader and a follower killed (`NoLeader`, `CollectorInactive`); a node told to stop (it drains: unready); the archive volume filled and emptied (`ArchiveLag`,
`NoArchivedCheckpoint`, `SentryFailing`, pointed at a port that nothing listens at); the record of the drill garbled; a file of the newest checkpoint taken from the archive and a drill that fails of it; a disk
filled to 85 %, 97 % and to the last byte (the node fails its log); a scrape job named otherwise; a tokens file that does not load; a certificate that ends in twenty minutes taken in. A node that is started again is checked
to have its data (the volumes of the nodes are tmpfs and are held by a container of their own for the run: docker empties one when the last container that mounts it stops, which the first runs found out). **The windows are shortened**: the
run loads the shipped file with the numbers of its durations and thresholds replaced (the table `SHORTER` in the test; each replacement must match the shipped rule exactly once, so a rule that changes breaks the test),
every group evaluated each second; the expressions are the shipped ones. **The nine that are not staged**, and why: `WalSyncSlow` (volumes in memory have no sync to slow), `LogLinesLost` (docker does not fall behind a
log), `ArchiveBlocked` (it takes an archive that holds another group's log), `ArchiveClockSkewed` (S3 only), `CollectorStale` (a leader whose passes fail while the archive
answers), and the four reference-id alerts (the line is 4.28 billion ids): promtool's tests are their only proof. The test fails if a rule is in neither list. By hand: build the release server, then `FAULTS_SERVER=target/release/hashtally-server cargo test --release --test faults -- --ignored --nocapture staged_alerts` (docker, the kernel modules of [Network faults](#network-faults), and the release binary: the image is bookworm, and a debug build links a newer glibc). `FAULTS_HOLD=600`, or a file `hold` in `FAULTS_DIR`, keeps the group and the Prometheus up after a run that passed until a file `release` is made there, and writes where they are to `held`: the dashboard was checked that way. **What staging found**, and was changed: the archive lag
alert read the follower's figure, which is not the archive's (`hashtally_archive_log_lag_seconds` was over 19 s on the followers of a calm group; the rule now reads the node that ships); a leader whose followers are gone keeps saying it leads, so "no leader" never
fired (`LeaderWithoutQuorum` and its gauge); and the archive lag of a leader that cannot read or will not continue the archive was 0, which is fixed in the node (`archiver.rs`).

### The dashboard

[`observability/hashtally-dashboard.json`](observability/hashtally-dashboard.json) is a Grafana dashboard (import it, or provision it from a
file; it asks for a Prometheus data source and takes a `group` variable). In order: **right now** (is there a leader; nodes up; writes committed a second and failing; the share of searches over their targets; the
archive's lag; the age of the newest archived checkpoint and of the last drill that passed); **nodes** (up, leader and ready by node, how far behind
each is in seconds, the position each has applied); **writes** (by status, p99, the log's sync with its line); **search** (p99 against the target of each preset, the share over, outcomes,
queue, memory, and the work per search); **archive and drill** (lag, checkpoint age, drill age and its verdict, dangling checkpoints, errors); **disk and credentials**
(used with the 80 % and 95 % lines, days left on each certificate, refusals by why). Status colours are the fixed ones of the data-viz palette and always carry a value or a word; the lines
the alerts use are drawn on the panels. It was run for real: the shipped file, provisioned into Grafana 13.3.2 (by the digest of its image, `grafana/grafana:13.3.2@sha256:81556409…`), over the Prometheus of the staged run, which the run holds for the purpose, with the group at the end of its faults. Every one of the 33 panels' queries (36 in all, with the macros of Grafana's own backend) was asked through Grafana's query API and every one returned data, and the page was rendered by headless Chrome and read. Colours: the status panels use the fixed status colours (good #0aac23, warning #fbb315, serious #f18a59, critical #dc3c3d); a panel with several series takes Grafana's palette, in its order, and has a legend. The palette was not run through the data-viz validator, since it is Grafana's own and not chosen here. What the run could not show is a dashboard of a deployment's own scrape (a job not named `hashtally`, or a scrape every 60 s: the rate windows are `$__rate_interval`, so they follow it).

### What it costs

**On a search.** The counters are plain atomics, no lock and no allocation; a search adds the work counters, the preset's two histograms (it had one
of each for the node) and the over-target count. Alone on one thread, the counters cost 80 ns a search where the two histograms of before cost 35 (a release build of
`metrics::the_counters_of_a_search_cost`, the best of 5 runs of 2 million: `cargo test --release --lib the_counters_of_a_search -- --ignored --nocapture`). With 8 threads
that do nothing but count into one preset the figures are 1.26 µs before and 2.85 µs now, a search: the cache lines move between cores. Searches of 150 µs and more are not met together like that (not measured end to end with more than one search thread). A search is 150 µs and more, so the share
of a search is 0.04 % on its thread and 0.02 % of the node's CPU for it (the specification asks for 1 %). End to end,
`examples/observe_cost.rs` (the same file builds in the base and in this tree; one search thread, 400 queries of 750 rows five times, 6 rounds, base and new alternating, release builds, a laptop that was
doing other work) gave, as medians with the range of the rounds:

| | base | this tree |
|---|---|---|
| CPU of the node's threads for a search | 355 µs [309-432] | 363 µs [322-456] |
| the search on its thread, the node's own timing | 183 µs [159-218] | 185 µs [164-241] |
| a request's round trip, p50 | 328 µs [283-421] | 341 µs [291-452] |

The difference at the median is 2 %, and the rounds differ from each other by 40 %: the machine could not show less than that, and the counters
alone, which are measured quietly above, are the part that the instrumentation adds. **A scrape** (2,000 of them, against a node with one preset that has a target): CPU 92 µs against 89 µs (less a
request answered at once), 136 µs against 132 µs round trip at p50, a body of 29,390 bytes against 25,264. Each preset adds about 4 KB to the body and about 1 KB of counters to the node
(`the scrape is made in one allocation: the buffer starts at the size of the last body`). **Sentry**: an error costs a pointer check when it is off; on, a try_send into a queue
(not measured: an error is not a thing a search or a write does). The drill's record is read once in five minutes: one S3 GET of a few hundred bytes.

## Importing a catalog

`hashtally-server compact` merges the segments of a single node's store into
one, with the node stopped. A catalog holds the keys and directory of every
segment on the heap (about 24 bytes per distinct hash of each), so a catalog
loaded in bulk holds the same hashes several times over. On an `m8i.large` with
499 M synthetic postings, 4 segments became 1 in 44 s: the segments' heap went
from 755 to 343 MB and the node's allocated memory from 746 to 352 MB.

```sh
hashtally-server compact --dir /data/catalog
```

After a bulk load, run it once and start the node on a new archive (another
`archive_s3_prefix` or `archive_dir`): otherwise a restore of an earlier
checkpoint replays the whole load from the log. Wait for
`checkpoint_archived` before relying on the new archive. It needs free space
for about one more catalog, and does not support a node of a group.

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
directory has no log position: a store opened from it stands before the first
entry of its log (see [Checkpoints and recovery](#checkpoints-and-recovery)).
Other members may be added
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

No thread that answers waits for the log to be read. The lines go to a queue in
memory, 1 MiB of them (about 5,000 lines), and a thread of its own writes them: a
log driver that is behind or stuck, as `awslogs` is in its default `blocking`
mode when CloudWatch cannot be reached, costs lines and not the node. Lines the
queue has no room for are lost: a `log_lines_lost` line says how many, where they
would have been, and `hashtally_log_lines_lost_total` in `/metrics` counts them:
alert when it climbs. A node that stops waits up to a second for its last lines
to be read; one that is killed may lose those of its last moment.

Every line has `ts` (UTC, milliseconds), `level` (`info`, `warn` or `error`)
and `event`, then the fields of the event:

| Event | Level | When | Fields |
|---|---|---|---|
| `loaded` | info | a catalog is served: at start and at each reload | `version`, `generation` (null for a snapshot), `postings`, `references`, `keys` |
| `ready` | info | readiness changes: at the end of the start, at a signal | `ready` |
| `listening` | info | the listener is bound | `addr` (the address bound), `server_version`, `open_files` (the limit on open files: the server raises its soft limit to the hard one at start, Linux only; every connection takes one) |
| `draining` | info | a signal arrived | `drain_ms` |
| `stopped_while_starting` | info | SIGINT or SIGTERM arrived while the store was being opened or its log replayed: the process ends, and the next start recovers as from a crash | |
| `write_failed` | error | the write path stopped: the node reports itself not ready. With `stage` `panic` a thread of the write path panicked, and the process ends at once, to be started again | `stage`, `error`; `thread` for a panic |
| `stopped` | info | the last search is answered | |
| `leadership_transferred` | info | this node led a group and another node leads now | `role` (`admin` for the transfer route and the removal of the leader, `node` for a leader that stops), `from`, `to`, `took_ms` |
| `leadership_not_transferred` | warn | a leader that stops found no voter to lead in its place: it stops all the same, and the others elect when its lease has run out | `from`, `error` |
| `log_lines_lost` | warn | whoever reads the log was behind and the queue filled: this many lines are missing here | `lines` |
| `slow_search` | warn | a search took `slow_search_ms` or longer, arrival to answer | `preset`, `rows`, `outcome` (as in `/metrics`), `status`, `request_us`, `search_us` (on its thread; 0 if it never ran), `candidates`, `role` (`search`, the role of the token that asked) |
| `reload_failed` | error | a new catalog could not be loaded; the one served stays | `kept_version`, `error` |
| `sync_failed` / `sync_recovered` | error / info | the first failed `--sync-from` sync, and the first good one after it | `error` |
| `pruned` / `prune_failed` | info / error | a replica removed files no manifest names | `files`; `path`, `error` |
| `digests` | info / warn / error | a digest pass ended: `complete`, or warn when its caller went (`client_gone`) or stopped reading (`stalled`), error when it `panicked` | `references`, `threads`, `sum_ms` (the pass over the postings), `total_ms` (with the writing), `outcome`, `role` (`admin`) |
| `denied` | warn | a request was refused for its token: at most one line a second | `reason` (`missing`, `malformed`, `unknown`, `forbidden`), `needed` (the route's role), `presented` (the role of a valid token that is of another role, else null), `also` (refusals since the last line that were not logged) |
| `tls_handshake_failed` | warn | a connection did not finish its handshake: plain HTTP, TLS 1.2, a stall; at most one line a second | `reason` (`failed`, `timeout`), `error` (rustls's words), `also` |
| `credentials_reloaded` | info | new tokens or a new certificate are in force | `what` (`tokens` or `certificate`); for tokens, the number of tokens each role has |
| `credentials_reload_failed` | error | the files changed and are not good: the ones in force stay; once for each message | `what`, `error` (what is wrong, never a token) |
| `search_panicked` | error | a search thread panicked; the thread carries on | as `slow_search` |
| `drill_passed` / `drill_failed` | info / error | on a node with an archive, once for each restore drill that its record names: the drill that failed is an error, and so goes to Sentry | `at` (Unix seconds), `seed`, `total_ms`, `failures`, `first_failure` |
| `drill_swept` / `drill_sweep_failed` | info / error | the drill command removed (or could not remove) what a killed drill left under `--scratch`; `--keep` directories stay | `path`; `error` |
| `drill_recorded` / `drill_record_unreadable` | info / warn | the drill command wrote its verdict to the archive; a node could not read the record (once for each message) | `at`, `pass`; `error` |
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
reach a log line, and a line about a caller names the role of its token and never
its address (the one address in the log is the node's own, in `listening`); the
tests send tokens everywhere, and a node of a group is started on the loopback
addresses, and read the stream back for both.

## A Python client

[`examples/client.py`](examples/client.py) is a complete client in plain
`httpx` and NumPy: a search with a preset and an override, a search with a
deadline, a lookup by key, and the retry rule (on a 503 or a connection
error, try again, on another node if there is one; not on a 504). Each step
checks its answer, so it doubles as a smoke test of a node.

```bash
pip install -r examples/requirements.txt
sh examples/run-client.sh        # builds a small keyed catalog and credentials, starts a node, runs the client
HASHTALLY_CA=ca.pem HASHTALLY_SEARCH_TOKEN=... \
    python examples/client.py https://search-node:8080   # against a node serving that catalog (examples/demo.toml)
```

The client trusts the authority in `HASHTALLY_CA` and no other, speaks TLS 1.3, and
sends the `search` token as a bearer token. Both come from the environment: a command
line is in the process list for every user of the machine to read. A 401 or a 403 is
not retried, being the same on every node.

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
  `/healthz`. They take no token but, like every route, are TLS: an ALB health check
  over HTTPS does not verify the node's certificate, and a probe that does is given
  the authority. Set `--drain-ms` a little longer than your load balancer
  takes to notice an unready node, so a rolling restart drops no searches. A node that
  leads a group hands leadership over as it stops (see *Failover*): allow it
  `--election-max-ms` more before the container is killed.
- Write the certificate, its key and the tokens file from SSM to a tmpfs the node's
  user alone reads, pass their paths, and signal the node (`SIGHUP`, or let
  `--credentials-poll-ms` find the change) after a rotation: see Security. Scrape
  `/metrics` with the `metrics` token, and alert on
  `hashtally_credentials_reloads_total{outcome="failed"}`.
- Keep the options and presets in a TOML file mounted into the container
  (`--config /etc/hashtally/server.toml`): a mistake in it stops the start
  instead of surfacing in a search.
- Run one process per host or container, with `--search-threads` at the
  cores it has. The async runtime (`--io-threads`, 2) only reads requests
  and writes answers.
- Give the process memory for the references and directories (see the
  library's [sizing notes](../docs/SCALING.md#sizing-a-shard)) plus a
  scratch per search thread: 8 bytes a reference each, and `--search-memory`
  for all of them.

## Archive

`hashtally_server::archive` is where the service keeps what must outlive its
disks: the shipped log, the archived checkpoints and the manifests that
name them. It stores *objects*, whole files under string keys, behind the
trait `Archive`, with two backends that pass the same tests: `S3Archive`
(a bucket, in us-east-1 in production) and `DirArchive` (a directory, for
tests and for adopters without S3). `AnyArchive` is either, chosen at start.
The checkpoints a node archives are under `checkpoints/` (see [Archived
checkpoints](#archived-checkpoints)) and the shipped log under `log/` (see [Log
archive](#log-archive)); the collector (see [Retention and the
collector](#retention-and-the-collector)), which also keeps one small object, `collector/clock`,
and restore build on the same archive.

| Method | |
|---|---|
| `put(key, path)` | store a file under a key, replacing what is there |
| `get(key, path)` | write an object to a file, whole or not at all; returns its size |
| `list(prefix, start_after)` | the objects whose key starts with `prefix` (and sorts after `start_after`), in key order, with size and modified time |
| `delete(key)` | remove an object; one that is not there is not an error |
| `head(key)` | the object's size and time, or `None`: the existence check |
| `put_if_absent(key, path)` | put only if no object has the key, atomically |

The first four are the ticket's. The others are what the tickets after it
need: `head` is how an incremental checkpoint finds the segment files the
archive lacks (one small request each, whatever their size) and how a
collector reads an object's age; `put_if_absent` is a write that exactly one
of two racing writers wins, for a manifest or a position that must have one
author, which a list followed by a put cannot give; `start_after` is how
restore and a new leader resume the log after a position without listing what
lies before it; `modified` lets a collector leave an upload in flight alone.
Left out, as nothing needs them yet: a batch delete (S3's takes 1,000 keys a
request; the collector can add it), ranged reads and resumable downloads
(restore may want parallel ranged ones).

**Every backend promises:** an object is whole or absent to a reader (S3's PUT
and completed multipart upload are atomic; the directory writes a temporary
file, syncs it, renames it into place and syncs the directory, and `get` does
the same for its file); files travel in chunks, never through memory; listing
is by string prefix, in byte order; deleting what is absent succeeds.
A key is 1 to 512 bytes of `A-Z a-z 0-9 - _ . = :` in parts separated by `/`;
no part is empty or starts with a dot. The directory maps keys to paths, so a
key cannot also be the start of another's path (`a` and `a/b`): it reports
`Error::Conflict`, and S3 does not check, so lay keys out without it.

### The S3 backend

```rust
let mut config = S3Config::new("my-hashtally-archive");   // us-east-1, AWS
config.prefix = "prod".into();                             // keys live under prod/
let archive = S3Archive::new(config)?;
```

| `S3Config` field | Default | |
|---|---|---|
| `bucket` | | 3 to 63 lower-case letters, digits, hyphens (no dots) |
| `region` | `us-east-1` | what requests are signed for |
| `endpoint` | AWS | an S3-compatible server's URL, with the bucket in the path |
| `prefix` | none | every key is stored under it, to share a bucket |
| `credentials` | the chain | explicit keys, for tests |
| `part_size` | 32 MiB | the part size, and the size above which an upload is multipart |
| `parallel_parts` | 4 | parts of one upload in flight |
| `retries` | 4 | resends of a request that failed in a way that can pass |
| `upload_rate` | 0 | bytes a second the files of uploads are sent at, all together, at the most (a pace shared by every upload of the archive); 0 for no limit. `DirArchive::with_upload_rate` is the same for a directory |

On AWS the bucket is in the host (`BUCKET.s3.REGION.amazonaws.com`, over HTTPS
with the bundled root certificates), the layout AWS asks for new buckets.

**Credentials** come from, in order: the environment (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`), the shared credentials file
(`~/.aws/credentials`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_PROFILE`; keys only),
and the instance role from the instance metadata service (IMDSv2 only, no
fall back to v1), fetched again five minutes before they expire. Not
supported: web identity, ECS task roles, SSO, assume-role profiles,
`credential_process`. A container on EC2 reaches the metadata service only if
the instance's hop limit is 2 (or the container uses host networking); set
`HttpPutResponseHopLimit` in the Terraform launch template. The role needs
`s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` on
the objects and `s3:ListBucket` on the bucket (without it S3 answers a
missing key with 403, and `head` reports an error instead of `None`).

**Uploads and downloads.** A file of up to one part is one `PUT`; a larger one
is a multipart upload (parts of 32 MiB, or larger for a file that would need
more than 10,000), with four parts in flight, each read from the file as the
socket takes it. A failed upload sends `AbortMultipartUpload`; one whose
future is dropped cannot, and the bucket's lifecycle rule that aborts
incomplete uploads (the spec has it) collects it. A download streams to a
temporary file beside the destination, is synced and renamed. A request is
signed with Signature Version 4, the payload unsigned (`UNSIGNED-PAYLOAD`) so
that a file streams without a pass to hash it. A request that failed in a
way that can pass (a reset, a timeout, 408, 409, 429, 500, 502, 503, 504, an
`ExpiredToken`) is sent again up to `retries` times after 0.1 to 5 seconds,
doubling and jittered; a 403 or a 404 is not. A download that breaks
off starts over from the first byte. `put_if_absent` is a conditional write
(`If-None-Match: *`, on the `PUT` or on the completing request of a multipart
upload): AWS S3 enforces it since August 2024, a server that does not
enforce it makes it a plain `put`. For a large object S3 can only say that it
exists after the bytes are sent, so check `head` first when it probably does.

With versioning on, as in the spec, `delete` leaves a delete marker, and the
object is gone to every call here. The Terraform ticket's lifecycle rules
should expire delete markers whose versions are all gone
(`ExpiredObjectDeleteMarker`) as well as noncurrent versions.

### Choosing the dependencies

The owner wants speed, memory and compile time small, and TLS is the part of
an S3 client that costs: the server has none, so every option brings a TLS
stack. Built cold, on this laptop, with the server's release profile (fat LTO,
one codegen unit), five jobs, an example that puts, lists, gets and deletes
one object added to the server (the server alone, 69 crates, is the
baseline). The laptop was shared with other builds (load average 13 to 23),
so read the times as ratios:

| | crates | release build | debug build | stripped binary |
|---|---|---|---|---|
| the server alone | 69 | 72 s | 26 s | 1.96 MB |
| **hyper + rustls + ring, SigV4 written here** | 92 | 106 s | 34 s | 3.61 MB |
| + [rusty-s3](https://crates.io/crates/rusty-s3) 0.12 (signing and XML) | 146 | 119 s | 53 s | 4.26 MB |
| [object_store](https://crates.io/crates/object_store) 0.14, `aws` | 193 | 317 s | 199 s | 8.36 MB |
| aws-sdk-s3 + aws-config (defaults) | 270 | 827 s | 341 s | 13.27 MB |

The first row is what is used. The AWS SDK is the official one and has the
whole credentials chain, but it is 13 minutes and 11 MB for six requests.
`object_store` has both a local and an S3 backend behind one trait, but it is
four times the release build, buffers each part of an upload in memory (5 MiB
chunks), has no shared-credentials-file provider, and syncs its local files
only when asked (`with_fsync`, off by default). rusty-s3 is small and
sans-IO, but its `url` (with IDNA and ICU data), `jiff` and XML crates add
54 crates and 0.65 MB for what is here a few hundred lines. The
remaining 23 crates over the server are the TLS stack (rustls, ring,
webpki-roots, hyper-rustls) that every option needs. Written here, and
tested against Amazon's published signature examples and two S3-compatible
servers: SigV4 for S3 (about 100 lines, 13.5 µs a request on a loaded
laptop, against milliseconds of network), the dozen XML elements S3 answers
with, the date formats, and the credentials chain.

### Tests

`cargo test` runs the directory half of `tests/archive.rs` and the scripted-server
tests of `tests/archive_s3_wire.rs` (retries, signing, the order of a
multipart upload and the abort after a failed part). The S3 half of
`tests/archive.rs` needs a server to talk to and skips, printing `SKIPPED`,
without `HASHTALLY_TEST_S3_ENDPOINT`. No test touches real AWS: an endpoint
that names `amazonaws.com` is refused.

```bash
eval "$(sh tests/s3-local.sh start)"     # VersityGW in Docker; exports the settings
cargo test --locked --test archive
sh tests/s3-local.sh stop
```

`HASHTALLY_TEST_S3_ENDPOINT` (`http://127.0.0.1:9000`),
`HASHTALLY_TEST_S3_ACCESS_KEY` and `_SECRET_KEY` (default `minioadmin`) and
`HASHTALLY_TEST_S3_BUCKET` (default `hashtally-test`, which must exist) point
it at another server; `HASHTALLY_REQUIRE_S3=1` makes a missing endpoint fail,
which CI can set once it starts one. MinIO's community edition no longer
publishes images, so none was available here; the suite passes on VersityGW
(the script's) and on RustFS. CI does not start one yet.

`cargo run --release --example archive_throughput -- dir|s3 MIB` puts and gets
a file and prints the time and the process's peak memory. On this laptop,
against VersityGW on loopback with the files on tmpfs (so the disk, which was
busy, is out of it; plain HTTP, so TLS is not measured):

| | put | get | peak memory over idle (5.4 MiB) |
|---|---|---|---|
| directory, 512 MiB | 2.3 GiB/s | 2.3 GiB/s | 0 |
| S3, 64 MiB to 512 MiB, 32 MiB parts, 4 in flight | 0.2 to 0.6 GiB/s | 0.4 to 1.3 GiB/s | 3 to 8 MiB at every size (arenas capped); 7 to 23 MiB with glibc's defaults |

Memory does not grow with the size of the object (8.4, 13.0 and 11.9 MiB
peaks at 64, 256 and 512 MiB with the allocator's arenas capped by
`MALLOC_ARENA_MAX=2`; 12.5 to 28.1 MiB with the defaults, whose spread is the
allocator's, not the file's): a part in flight holds at most a megabyte of
the file. The rates are the loopback's and the machine's, and move by a factor
of two between runs. On the disk, a 256 MiB file took 30 to 60 s either way
while `dd conv=fsync` ran at 5.8 MB/s: the laptop's NVMe was the limit.

## Log archive

A node that writes (`--store`) and has an archive ships its committed log there, so that
a group or a single node that lost its disks can be rebuilt from the newest archived
checkpoint and the log after it. The archive is the one of [Archived
checkpoints](#archived-checkpoints), with the same options for where it is (`--archive-dir`, or
`--archive-s3-bucket` with its region, endpoint and prefix); `--archive-log-ms` and
`--archive-log-bytes` (`archive_log_ms` and `archive_log_bytes` in the configuration file) say
when the log is shipped. Without an archive nothing is shipped and the log is purged behind each
checkpoint as it was. A single node archives its own log, a group's **leader** archives the
group's, and every node of a group gets the same options and the same archive. The log's
uploads are not paced (`--archive-checkpoint-rate` is for checkpoints): it must keep up with the
writes.

- **When.** The archiver ships what the node has applied (so committed; a group's position is
  the raft log's, so the blank entry of an election and a membership change are shipped without
  a write after them), in chunks,
  when the oldest record not yet archived has waited `--archive-log-ms` (10 s), or at once
  when `--archive-log-bytes` (16 MiB) of it wait; a backlog goes as fast as the archive
  takes it, in chunks of at most that many bytes. A node with nothing new makes no request.
  A leader or single node that stops ships what is left (10 s at most) before it stops.
  It only reads the log, which a write does not wait for, and a node that cannot reach
  the archive goes on taking writes.
- **The layout.** Chunks are under `log/`, one object each, named for the run of log
  positions they hold:

  ```text
  log/<last>-<first>-<tail>      20 digits, 20 digits, 8 hex digits
  ```

  `last` first, zero-padded, so that a listing in key order ends with the archive's end
  and a restore lists from a checkpoint's position with `start_after`; `tail` is the CRC-32C of
  the last record, which covers its term, node, position and payload, so that two
  nodes agree on a position only if they agree on the whole history before it. A chunk is
  a file of the write-ahead log's format (see [Write-ahead log](#write-ahead-log)): the
  20-byte header and the records, each with its own checksum, the blank entries and
  membership changes too, so a restore replays the log the group had. It holds at most
  16 MiB of records, one put each (below the S3 backend's part size, so never in parts).
- **Reading it** (`hashtally_server::archive::log`, what restore uses): `list` the chunks
  after a position, `cover` picks the fewest that hold the positions wanted (an error names a
  gap), `Reader` downloads them one at a time into a scratch directory and gives the
  records, each position once and in order. It checks every chunk against its name (header,
  each record's checksum and position, the count, the tail checksum) and that terms never go
  back, and fails with `Corrupt` rather than pass on a record it cannot vouch for.
- **A new leader continues where the archive ends.** The archive, not the node, says where
  the log was last shipped: a node that becomes leader lists it from just before its own
  first position, and ships from the position after its last. Before it does it checks
  that its log reaches back to that position (no gap) and that its own record at the
  archive's last position is the archive's (the same history). If either is wrong it
  **blocks**: ships nothing, logs `archive_log_blocked` with the reason (`gap`, `ahead`, `diverged`),
  sets `hashtally_archive_log_blocked` to 1 and looks again every 30 s. A node seeded from
  a checkpoint past the archive's end, or a restored group that was pointed at the archive of
  the group it was restored from, ends up here: give a restored group an archive of its own.
  An empty archive is begun at the first record the node's log holds.
- **Two archivers at once.** Nothing locks: a leader that was cut off still believes it
  leads until it hears of the new term, and a new leader that listed a moment before the
  old one's upload landed ships some of it again. Concurrent uploads are made harmless
  instead. Only applied records are shipped, and a record applied is committed, so every
  chunk holds records every other node holds too. A chunk is named for its range, so the
  same range is the same bytes, put with `If-None-Match: *` (the directory creates the
  file new): a 412 is read as "already there" and the chunk is not put twice. Ranges that
  differ overlap, and the reader takes each position from one chunk. No object is ever
  overwritten or has a gap left before it. **A deposed leader's late upload** is
  such a chunk: it holds committed records, it is stored beside the new leader's (the same
  object, or one that overlaps it), and it changes nothing the archive reads as.
  The tests make that happen, in process with a leader cut off by the test router and
  with real processes.
- **The log waits for the archive.** Every node keeps its log until it is archived, because
  any node may be the next leader and continues from the archive's end. The archive is one
  bound more on what is purged, beside the checkpoint: a single node purges up to the
  lower of its checkpoint and the archive (whichever advances purges); a group's
  purge task (see [The raft log store](#the-raft-log-store)) takes the minimum of its
  checkpoint rule, an hour behind, and the archive. The archive's last record is kept too, for
  the check above. A node that has not yet read where the archive ends, or finds it empty,
  purges nothing, and one whose archive cannot be reached keeps its log while that lasts:
  the disk alert is the limit, and the lag below is the first sign.
- **Failures.** A failed request (after the S3 backend's own retries) logs
  `archive_log_failed` with a `cause` (`clock_skew`, `credentials`, `log`, `archive`), at most
  once a minute, and is tried again after 1, 2, 4, up to 30 s, beginning with a look at where
  the archive ends, since the chunk may have been stored; `archive_log_recovered` says it
  passed. A crash at any point of an upload leaves the chunk whole in the archive or not
  there, and the next start finds out which; the staged copy (under `archive-stage/` in the
  `--wal` directory) is removed after the put, and swept at the start.
  **A clock more than 15 minutes from S3's** makes every signed request fail with
  `RequestTimeTooSkewed`: it is named in the log (`cause` `clock_skew` and a hint to set the
  node's clock) and in `hashtally_archive_log_clock_skewed`. Chunks carry no wall-clock
  times: the only time on an object is the one the backend gives it (`modified`, which the collector
  reads for age), so a restore to a point in time needs its time-to-position map from elsewhere.

| Metric | Type | What |
|---|---|---|
| `hashtally_archive_log_lag_seconds` | gauge | how long the oldest record that is committed and not archived has waited, 0 when there is none: the age of what losing this node's disks would lose. Alert on more than 60 s on the node whose `active` is 1 |
| `hashtally_archive_log_lag_entries` | gauge | records committed and not archived, read when scraped |
| `hashtally_archive_log_lsn` | gauge | the last position the archive holds, as this node last saw it (followers read it every `--archive-log-ms`) |
| `hashtally_archive_log_active` | gauge | 1 on the node that is shipping: the leader, or a single node |
| `hashtally_archive_log_blocked` | gauge | 1 while the archiver will not continue the archive (above); alert on it |
| `hashtally_archive_log_clock_skewed` | gauge | 1 while S3 refuses requests for the node's clock |
| `hashtally_archive_log_uploads_total`, `_uploaded_bytes_total`, `_errors_total` | counter | chunks put and their bytes, and requests that failed |
| `hashtally_archive_log_upload_seconds` | histogram | a chunk's put, from staging to the answer |

**Tests.** `cargo test` runs the format (every byte of a chunk flipped and every length cut,
lying keys, overlaps, gaps, a term that goes back), the archiver over a directory that
fails as a script says (errors, a put that landed and was answered with an error, a hung
put, a crash in the middle of an upload, a gap, a history that differs, the lag, the
clock), groups of three nodes in one process (`raft::archive_tests`: random writes with the
leader and then a follower cut off and healed over and over, a deposed leader whose upload
hangs until the group has moved on, the archive read back and equal to every node's log), a
single node (`tests/archive_log.rs`: a restart continues the archive, an archive that goes away
and comes back while checkpoints are made and the log stays until it is shipped), three
processes (`tests/group/archive.rs`: a leader killed, one stopped and continued, one restarted,
the archive equal to the log of each node; the same retention over a directory made
unavailable) and the S3 backend against a fake bucket that keeps what it is sent
(`tests/archive_s3_wire.rs`: each chunk is put with `If-None-Match: *`, a restart lists after the
log it has, a clock S3 refuses is named).

**Measured.** The release build (thin LTO) with and without `--archive-dir`, the archive in a
directory on the disk the log is on (a consumer NVMe, ext4), runs of `examples/writeload` interleaved off,
on, on, off and so on, on a laptop whose load was 6 to 17 from other jobs: the disk's own sync
swings the same run by an order of magnitude (a run of 4,000 writes took 9.5 to 112 s), so the
runs that fell in such a phase are set apart.

| 3,000 writes of 4,150 rows at 150 a second, 50 searches a second (5 MB/s of log) | no archive (4 runs) | archive (3 runs) |
|---|---|---|
| write p50 | 5.3 to 5.5 ms | 5.55 to 5.6 ms |
| write p99 / p99.9 | 311 to 325 / 342 to 375 ms | 315 to 327 / 344 to 367 ms |
| search p50 / p99 | 2.8 to 3.4 / 5.8 to 7.5 ms | 3.4 to 3.5 / 6.3 to 6.6 ms |
| the process's CPU in 20 s | 19.6 to 20.3 s | 19.7 to 20.3 s |
| the `io` threads' CPU, where the archiver runs | 1.9 to 2.0 s | 2.3 s |
| a chunk, staged and put (16 MiB at most) | | 0.1 s (5 chunks of 16.8 MB) |

Five runs in a disturbed phase (two without an archive, p50 89 and 189 ms; three with, p50 13 ms,
1.3 s and 2.9 s, with 4.6 to 12 s for a chunk) are left out: the archive's synced put waits on the stalled
disk too, so a disturbance costs a run with an archive more, but six runs each cannot say how much. The
quiet paced runs show nothing beyond the noise, except perhaps half a millisecond on the search median.

| 4,000 writes, 8 at a time as fast as the node takes them (13 MB/s of log) | no archive (6 runs) | archive (6 runs) |
|---|---|---|
| writes a second | 400 to 420 | 323 to 392, and 165 and 134 in a disturbed phase |
| write p50 / p99 | 8.8 to 9.7 / 315 to 331 ms | 9.0 to 9.7 / 325 to 345 ms |
| write p90 | 19 to 22 ms | 21 to 35 ms |
| a chunk, staged and put | | 0.1 to 0.13 s; 1.7 to 7 s while the disk stalls |

With the disk saturated by syncs, the directory backend's put of a chunk (16 MiB written, synced,
renamed, the directory synced) makes the log's syncs wait for the same journal: throughput is 5
to 20% lower and the 90th percentile higher, the median and 99th unchanged. That is the directory
backend's sync (the staged copy is not synced and is deleted after the put), and the case of an
archive on the log's disk; the S3 backend writes nothing synced locally. It was not measured, as no
test touches AWS. A node with no archive is as it was: the only change on its path is a `None` that the
checkpoint thread matches after each checkpoint.

The archiver's own CPU is about 4.5 ms per MiB shipped on the `io` threads (0.5 s for the 117 MB of the
closed runs, 2.4% of the process's 21.5 s; 0.3 s in 20 s of the paced ones): it reads the log,
checks and writes each record into the staged file, and the directory backend copies it. An idle node
makes no request; a follower lists the archive once every `--archive-log-ms`.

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

Every request the example sends carries a token, as the routes demand. It also
sends each query over TLS 1.3, on a second keep-alive connection to the library's TLS
listener (`serve_on`), a moment after the plain one (the plain leg is the example's own
listener, the one place a router is put on a port without TLS), and prints what TLS adds
to a request, what a new connection costs plain and with TLS, and what the token
check costs alone; `OVERHEAD_TLS=0` leaves the TLS legs out. The numbers, and what
they come to on a busy machine, are in *What it costs* under Security.

## Checkpoints and recovery

A node started with `--store` writes every operation to its write-ahead log
(`--wal`) and syncs it before applying and answering it. Every 5 minutes or
30,000 operations, whichever comes first (`--checkpoint-ms`,
`--checkpoint-entries`; 0 turns a trigger off), it **checkpoints** the store:
the library's save in three steps, with the log id of the last operation
applied recorded in the manifest in the same atomic rename. Then the log the
checkpoint covers is dropped (with an archive, the part of it the archive holds: see
[Log archive](#log-archive)). A node that stops checkpoints once more, so it
starts again without a replay.

- **What a write waits for.** The apply thread only freezes the store
  (a clone of the catalog) and finishes the checkpoint (a rename and a
  directory sync); a thread of its own, at the lowest priority, writes the
  files in between while writes go on. A freeze flushes the write buffer
  first, about 135 ns a buffered posting, so a checkpoint that is due starts
  where that holds up no write: right after a write's own flush, while the buffer
  holds at most 6,144 postings, or after a second without writes. When none of
  these comes within 30 s (small writes that never pause), it starts anyway, and the
  writes behind it wait for that one flush, at most as long as for the flush of a full
  buffer.
- **Start.** The node opens the store at its checkpoint's position and replays
  only the log after it. It refuses to start when the log does not go on from
  that position: a log that was lost, that starts past it, or whose record at
  the position is not the one the checkpoint names.
- **Failures.** A checkpoint that fails to write (a full disk) is tried again
  30 s later, and the log is kept meanwhile. A failed sync or another writer
  on the directory stops the write path: the node answers writes with 503 and
  reports itself not ready.
- **Warm-up.** Before it says it is ready, a node with its own store reads its
  segment files once, so that the first searches do not wait for the disk a page
  at a time (`catalog_warmed`: `bytes`, `ms`). Files larger than the memory
  available are left alone (`catalog_warm_skipped`). On an `m8i.large` with 499
  M synthetic postings in one segment (2.7 GB), the read took 11 s, and the p99
  of the first 164 strict searches after a cold start fell from 4.7 s to 12 ms.
- **Seen from outside.** Each checkpoint logs a `checkpoint` event (`lsn`,
  `bytes_written`, `freeze_us`, `write_ms`, `finish_us`); `store_opened`
  gives `checkpoint_lsn` and the `log_operations` replayed. Metrics:
  `hashtally_checkpoint_{freeze,write,finish}_seconds`,
  `hashtally_wal_purge_seconds`, `hashtally_checkpoints_total`,
  `hashtally_checkpoint_errors_total` and `hashtally_checkpoint_lsn`.

Measured on the laptop, writes of 4,150 rows at 150 a second with 50 searches
a second, a checkpoint every 2,000 writes, two runs:

| | checkpoints on | off |
|---|---|---|
| freeze (what a write waits) | 0.17–0.22 ms | |
| finish | 0.04–0.07 ms (8 ms for a store's first) | |
| write in the background | 0.6–2.0 s for 126–383 MiB | |
| write p99 / p99.9 | 53.6–53.8 / 68.8–69.4 ms | 54.2 / 69.4 ms |
| search p99 / p99.9 / max | 2.9 / 3.2 / 3.4 ms | 2.9 / 3.1 / 3.2 ms |

A first version that froze whenever no write was queued flushed nearly full
buffers: 61–64 ms freezes, and a search p99.9 of 31 ms against 3.7 ms.

## Archived checkpoints

A node with an archive (`--archive-dir`, or `--archive-s3-bucket`; both need
`--store`) uploads its checkpoints to it, so that a node that lost its disks,
or a group that lost every node, can start from one (see
[Archive](#archive) for the backends). The checkpoint is the one the node
makes anyway (see [Checkpoints and recovery](#checkpoints-and-recovery)): its
catalog directory, which the node pins (hard links) for the upload, so that
the upload reads what no merge, checkpoint or write changes and nothing waits
for it. A node with no group, and a group of one, archive their own; in a
group one node at a time archives, and it is a follower.

| Option | Default | |
|---|---|---|
| `--archive-dir` | none | a directory to archive to (tests, a shared volume) |
| `--archive-s3-bucket` | none | an S3 bucket to archive to; `--archive-s3-region` (us-east-1), `--archive-s3-endpoint` (AWS) and `--archive-s3-prefix` (none) go with it; credentials as for the archive (the environment, the credentials file, the instance role) |
| `--archive-checkpoint-ms` | 900000 | 15 minutes: the least time between two archived checkpoints; 0 turns archiving checkpoints off |
| `--archive-checkpoint-rate` | 67108864 | bytes a second an upload may send, at the most; 0 for no limit |

In the configuration file they are `archive_dir`, `archive_s3_bucket`,
`archive_s3_region`, `archive_s3_endpoint`, `archive_s3_prefix`,
`archive_checkpoint_ms` and `archive_checkpoint_rate`, and `archive_log_ms` and
`archive_log_bytes` for [the log](#log-archive).

### Layout

Everything is under `checkpoints/` (the shipped log has `log/`):

```text
checkpoints/files/<name>.<bytes>.<tail>
    a segment or key file as the node's directory has it: <name> is its name
    there (seg-0000002a.afs, keys-00000005.afk), <bytes> its length in decimal
    and <tail> the last 32 bytes of it in hex (the checksums that close the
    file). Never replaced.
checkpoints/manifests/<sha256>
    a MANIFEST, byte for byte, named by the SHA-256 of its bytes. Never replaced.
checkpoints/points/<index>-<term>.json
    the description of a checkpoint: the object that makes it exist.
    <index> and <term> are the log position it is as of, each 20 decimal digits,
    so that a listing is in log order. Written once, last.
```

A checkpoint exists when its description does. The description is JSON
(`Description` in `hashtally_server::archive::checkpoints`; `format` 1):
the `position` (`term`, `node`, `index`), whether it is a `group` checkpoint
and its `membership` (the group's voters and learners as of the checkpoint,
which a node restored from it is started with), `taken_ms` and `archived_ms`
(Unix milliseconds), the uploading `node` (absent without a group), the
manifest's `store_id`, `generation` and counts (`references`,
`live_references`, `segments`, `postings`), the `manifest`
(`key`, `bytes`, `sha256`) and every `files` entry (`name`, `key`, `bytes`).
**A restore** lists `checkpoints/points/`, takes the newest description at or
before its target, downloads the keys it names into an empty directory (the
manifest last, after the length and SHA-256 it records are checked), and
opens that directory: `archive::checkpoints::fetch` does it, and
`hashtally::verify::dir` verifies the result. Never read a file or a manifest
by a key of your own making.

**Names by content.** The nodes of a group hold one catalog in different
files, since each merges and flushes on its own, and a node that is replaced
starts counting file numbers again: a name made of the node and the number
would be taken twice by two different files. So a file's key says what the
file is: its name, its length and its closing checksums (the identity the
library's own copy, `replica::sync`, uses), costing 32 bytes read, not a pass
over the file. An object there is the file; nodes that were seeded from one
checkpoint and have not merged a file away share its object.

**Incremental by construction.** An upload asks, for each file the manifest
names, whether the object is there (a `HEAD`, whatever the file's size) and
sends the ones that are not, then the manifest, then the description. The
second checkpoint of a store sends the segments flushed or merged since the
first, the manifest and a description of 1 to 2 KB; a checkpoint the archive
has sends nothing but the question (`kept_bytes` in the log line and the
metrics say how much was already there). What a merge rewrites is sent again:
a store small enough that every checkpoint merges all its segments into
one sends the whole of it every time, and a large store, which merges in
tiers and leaves its big segments alone, sends the small ones.

**Crash-safe.** Every object is whole or absent, and the description is
last: a crash or a refused request leaves objects that are what they are
named for and no description, and the next try sends what is missing (tested
by stopping an upload at each of its puts). What a crash leaves are objects no
description names.

**Create-only.** Nothing under `checkpoints/` is ever replaced: every object
is written with a create-only write (`put_if_absent`: `If-None-Match: *` on S3,
a link that fails if the name exists in the directory), and a file object
whose length is not the one in its name is an error, not something to
overwrite.

### Which node uploads, and when

No node is elected, none asks another and nothing is locked: each node decides
from what it sees, and an upload that two nodes make at once is harmless.

- **The clock is the archive's.** A node uploads once the interval (15
  minutes) has passed since the newest description in the archive was written,
  by any node, and only a checkpoint newer than it. A group archives one
  checkpoint in an interval however many nodes try; a node that lags has
  nothing newer to send; a node that restarts uploads nothing that is there. A
  system that takes no writes archives nothing new.
- **A follower, by rank.** The nodes that do not lead (learners included) are
  ranked by id, and rank *r* waits an interval and *r* tenths of it more: the
  lowest id that is up and has a newer checkpoint goes first, and the others
  see its description appear and wait again. The leader serves the writes, so
  it waits longest (half an interval more), and goes only when no follower did:
  every follower is down or behind.
- **No group, or a group of one,** has no follower and uploads its own
  checkpoint every interval. During an election a node uploads nothing.
- The waits count from the later of the interval's end and the moment the node
  first saw a checkpoint newer than the archive's, so that an idle system, whose
  nodes make their checkpoints together hours after the last upload, does not
  send every node at once.
- **Nothing archived yet:** the interval is counted from the node's start, and
  the waits for rank and leader apply, so a new group's first checkpoint is its
  first follower's, a tenth of an interval after the first checkpoint exists.

**Two nodes that both think they upload** (a leader change, a node added or
removed, a partition): both can send at once. Their files are named by content:
a file both have is one object with one set of bytes, so the two writes are
the same bytes and whichever came second is refused (412) or, on a server that
does not enforce `If-None-Match`, replaces the object with the same bytes; the
files they do not share are different objects; their manifests are named by hash,
so they are different objects too. The description is first writer wins: for one
position the second `put_if_absent` is refused and that upload reports
`committed: false` (`checkpoint_archived` says so), leaving its objects, which
no description names, to the collector. For two positions both succeed: two
checkpoints. Nothing is overwritten with other bytes, and every description that
exists names objects that exist. `tests/checkpoints.rs` (a directory archive,
racing on several threads, with a probe between the upload and the archive
that makes the two interleave), `tests/archived_checkpoints.rs` (a stateful S3
server that refuses a conditional write of an existing object and counts any
write that replaced an object with other bytes) and `raft/archive_tests.rs` (a
group of three: the first follower uploads, its archiver stopped the next in
line takes over, the leader cut off the group goes on, and never two
descriptions within an interval) test it. The cost of a change of node is bytes,
not correctness: a node that takes over sends the files it has that the archive
lacks, which for a node that never uploaded is most of its catalog.

**The known cost: an upload that outlasts a stagger.** A node waits for the
description of the one ahead of it, not for its progress: if the first
follower's upload takes longer than 90 seconds (the stagger), the next in line
starts its own, and the leader after five staggers. For the upload of a catalog
that is large against the rate (the first one of a group: 64 MiB a second sends
5.6 GB in 90 seconds) that is up to three uploads of nearly the same checkpoint
in parallel, each paced to the rate, of which one makes the description and the
others' objects are left for the collector. Later uploads, which send what was
merged since, are short. Not done, as nothing needs it for correctness: a
progress marker that an uploader refreshes and that the others wait for (small
create-only objects under `checkpoints/uploads/`), which would make the wait
the upload's, not a fixed time.

### What an upload costs the node

It runs on a thread of its own at the priority of the merge threads (nice 19,
on `--write-cpus` when given), reads a pin, and is paced to
`--archive-checkpoint-rate` (default 64 MiB a second) by a leaky bucket that
the S3 backend applies as it reads each 256 KiB chunk for the socket and the
directory backend as it copies. A search or a write waits for nothing it does:
the pin is a set of hard links, which a merge or the next checkpoint of the
node does not touch, and the node deletes them after the upload (or at the
next start, after a crash). The disk space is the files the node already holds,
and a description (a few KB) in `archive-work/`, a directory inside the store's
that the node empties at every start and that the store's own recovery and
sweeps leave alone (a group node's pin is its snapshot's, in `pins/`).

Measured on the laptop (8 threads, shared with other jobs at a load of 11 to 13),
release build, two search threads, a store of 154 MB (40,000 references of 600
rows), 100 searches a second of 200-row clips through the router, a node with no
archive and a node that uploads the whole store (153 MB to a new directory
archive, at the default rate: 2.5 s) taking turns for 10 rounds, a round being
8 s of searches (about 800, of which about 250 are in the upload). Each figure
is the median over the rounds of the round's figure, with the rounds' range in
brackets, in microseconds:

| | no archive | during the upload | after it (the same node) |
|---|---|---|---|
| search p50 | 550 [512 to 574] | 587 [545 to 673] | 550 [508 to 649] |
| search p90 | 709 [654 to 780] | 805 [721 to 917] | 723 [637 to 883] |
| search p99 | 899 [841 to 1,933] | 1,143 [878 to 1,648] | 912 [815 to 1,343] |
| search max | 2,492 [1,250 to 45,522] | 2,362 [904 to 4,356] | 3,382 [1,032 to 5,632] |

An upload at the default rate costs the searches about 40 µs at p50 (7 %) and
250 µs at p99 while it runs, and nothing after it (the third column is the
control for the machine's drift). A first run, on a busier machine (another job
writing with syncs, a five-core Python job), had no archive p99 from 933 to
10,043 µs between rounds, a spread larger than the effect, and two rounds
whose upload ran at 13 MB/s for the whole window, the disk being shared: what
an upload costs depends on what else the disk is doing, which is why the rate
is a limit and the thread is at the lowest priority. Not measured: a different
rate (the default is half of what a gp3 volume gives at its base, so that the
log's syncs on the same volume are not starved; `--archive-checkpoint-rate 0`
removes the limit), a store the size of the real one, and S3 (its cost is
the socket's, in the same 256 KiB chunks). The search and write paths are not
touched: the only change on them is one field in the metrics, which renders
nothing when no archive is configured. `cargo test --release --test
archive_latency -- --ignored --nocapture` (see its header for the knobs)
repeats it.

### Seen from outside

The log has `checkpoint_archived` (`lsn`, `committed`, `role`, `files`,
`uploaded_files`, `uploaded_bytes`, `kept_files`, `kept_bytes`, `ms`) and, when
an attempt fails, `checkpoint_archive_failed` at the error level with the
cause (the next attempt is after 2, 4, 8 and so on times the tick, at most 5
minutes). Metrics, present when an archive is configured:

| Metric | Type | What |
|---|---|---|
| `hashtally_archive_checkpoints_total` | counter | checkpoints this node archived |
| `hashtally_archive_checkpoint_errors_total` | counter | uploads, and looks at the archive, that failed |
| `hashtally_archive_clock_skew_errors_total` | counter | requests S3 refused because the clocks differ (see below) |
| `hashtally_archive_clock_skewed` | gauge | 1 while the last request was refused for the clock |
| `hashtally_archive_checkpoint_uploaded_bytes_total` | counter | bytes sent: files the archive lacked, manifests, descriptions |
| `hashtally_archive_checkpoint_kept_bytes_total` | counter | bytes of files the archive already had |
| `hashtally_archive_checkpoint_uploading` | gauge | 1 during an upload |
| `hashtally_archive_checkpoint_last_success_timestamp_seconds`, `..._last_upload_milliseconds`, `..._last_lsn` | gauge | this node's last archived checkpoint: when, how long, at what position |
| `hashtally_archive_checkpoint_newest_timestamp_seconds`, `..._newest_lsn` | gauge | the newest checkpoint in the archive, by any node, as this node last saw it |

Alert on the archive, not on one node: the newest checkpoint is older than 30
minutes (`time() - hashtally_archive_checkpoint_newest_timestamp_seconds`, on
any node of the group) means no node has archived for two intervals. A system
that is not written to makes no new checkpoint: the alert should also read
`hashtally_applied_lsn` minus `hashtally_archive_checkpoint_newest_lsn`.

**A node whose clock is wrong.** S3 refuses a request signed more than 15
minutes away from its own clock (`RequestTimeTooSkewed`, a 403, which is not
retried). That is a log line at the error level with `"cause":"clock_skew"`
and a hint (check time synchronization; chrony or the cloud provider's time
service), `hashtally_archive_clock_skew_errors_total` going up and
`hashtally_archive_clock_skewed` at 1 until a request passes. It is found by
the list that every attempt starts with: a refused `HEAD` has no body to name
the cause, so an error from `head` alone reads as a plain 403. Within the 15
minutes the skew is not an error, and it only moves the node's idea of when
the interval is over by as much (the archive's modified times are the
archive's, the node's wait is on its own clock).

### Rules for the collector and for restore

- The collector deletes an object under `files/` or `manifests/` only when no
  description names it and it is older than the grace (hours): an upload that
  finds an object there keeps it and names it in a description it writes
  later, so a description that retention dropped is kept a grace longer, which
  keeps its objects named, and an object that was never named waits out the
  grace by its own age (see [Retention and the collector](#retention-and-the-collector)).
  It never guesses keys and never deletes the newest checkpoint. A description
  lists every key (`Description::keys`).
- A checkpoint that was not written last (a loser's objects) has no
  description: its objects are the collector's, after the grace.
- Restore reads `checkpoints/points/`, and what it needs is in the description.
  A group checkpoint's `membership` is what a restored node is started with.
  What it may target is `archive::retention::plan` (see [Retention and the
  collector](#retention-and-the-collector)): outside it a checkpoint's objects
  or the log after it may be gone.
- A restore to a time reads the **last-modified time of every chunk and description** (see
  [Restore](#restore)): a collector must not copy, re-put or rewrite them with other times, or
  the map from time to position moves. Deleting the oldest ones moves where the archive's window
  begins, and nothing else.

## Retention and the collector

An archive that is only written to grows for ever. The **collector** keeps what the spec promises and
deletes the rest: **14 days of point-in-time recovery** (every archived checkpoint, and all the log, of
the last 14 days), the last checkpoint of each day for **35 days** and of each month for **12 months**.
Only the service can do it, since only it knows which segment files a kept checkpoint still names.

| Option | Default | |
|---|---|---|
| `--archive-keep-log-days` | 14 | the point-in-time window, in days, at least 1 |
| `--archive-keep-daily-days` | 35 | how long the last checkpoint of each UTC day is kept; 0 keeps none |
| `--archive-keep-monthly-months` | 12 | how many calendar months the last checkpoint of each UTC month is kept; 0 keeps none |
| `--archive-collect-ms` | 3600000 | an hour: how often the collector runs; 0 turns it off on this node |
| `--archive-collect-grace-ms` | 21600000 | 6 hours: how long what retention dropped lingers before it is deleted (see below); longer than any upload takes |

In the configuration file: `archive_keep_log_days`, `archive_keep_daily_days`,
`archive_keep_monthly_months`, `archive_collect_ms` and `archive_collect_grace_ms`. They go with an
archive (`--archive-dir` or `--archive-s3-bucket`). Give every node of a group the same: the collector runs
on whichever node leads.

### What is promised

**Every log position the group reached in the last 14 days can be restored**, to the end of what the
log archiver had shipped (at most 10 s or 16 MiB behind the leader). A restore to such a position takes
the newest kept checkpoint at or before it and the archived log after that checkpoint, and both are kept.
Older than the window, only the checkpoints themselves are promised: the last checkpoint of each day for
35 days and of each month for 12 months can be restored to *their own position*, and nothing between them
(the log between two of them is not kept). The newest checkpoint is kept at any age, so an archive that
is not written to does not lose the one it has.

Exactly, with `window` the first option, and "written" the modified time of a checkpoint's description,
by the archive's clock:

- **kept in the window**: every checkpoint written in the last `window` + 1 hour (the hour absorbs the
  difference between the archive's clock and the clocks of the nodes a restore *to a time* reads, and
  the window sliding while a restore reads the log);
- **the anchor**: the checkpoint with the highest log position among those written before that, which the
  window's first moments restore from; the log is kept from the anchor's position on, and a chunk that
  ends at or below it is deleted, except the one that reaches furthest (that is where a new leader finds
  the end of the archive). Before the archive has a checkpoint older than the window, the whole log is
  kept;
- **daily**: the *last* checkpoint (by position) written in each UTC day, while it is less than 35 days
  old, **monthly**: the last of each UTC calendar month, while it is less than 12 calendar months old
  (31 March less a month is 28 or 29 February). The last and not the first, as restic and borg keep the last
  snapshot of a period: it is the state at the end of the day, and while the day is going on it is the
  newest, so that it is already kept;
- **the newest checkpoint**, always.

**The kept set is a function** a restore can use to list what it may target, so that what is promised and
what is deleted are one definition: `hashtally_server::archive::retention::plan(points, now, &policy, usable)`
returns a `Kept` with the checkpoints (`checkpoints()`, each with why it is kept), `log_floor()`,
`keeps(key)`, `window_start()` and `checkpoint_for(position)`: the checkpoint a restore to the log position
starts from, or `None` when no promise covers it. `points` is `archive::checkpoints::list`, `now` the
archive's clock (`archive::collect::clock`), `usable` says which checkpoints are known to be missing an
object (`|_| true` for none). It is pure: the same listing and moment give the same set.

### Decisions

- **Which node collects: the leader**, a node that leads its own log (a node with no group, a group of one)
  or the leader of the group, as the node that ships the log. Nothing is elected, nothing is written to
  say who: the group's election already did. A group with no leader collects nothing. The thread runs at
  the lowest priority and on the CPUs of the other background work, like the checkpoint uploader's.
  A follower would have had to be chosen, by rank and by a clock in the archive; the leader is exactly one,
  and a deposed one stops between batches.
- **Which clock: the archive's.** The age of a checkpoint is the modified time of its description (written
  last, never replaced: it is when the checkpoint began to exist, and does not depend on the clock of the
  node that uploaded it); the age of an object is its own modified time; and "now" is read from the archive
  too, by writing a one-byte object (`collector/clock`) and reading its modified time back, so that no
  node's clock decides what is deleted. S3's times are to the second.
- **Daily and monthly: the last checkpoint** of the UTC day and month, as above.
- **How often: an hour.** The kept set moves every 15 minutes; an hour of late deletion costs a few
  megabytes of checkpoints, not a day of them. A pass lists the checkpoints (about 1,400 descriptions with
  the defaults) twice and reads only the descriptions it has not read before (a description never
  changes): four an hour.
- **What an object waits for.** A description is deleted only when retention dropped it a **grace** ago
  too (the kept set a grace earlier is computed from the same listing: it is a function of the time), so
  the objects it names stay named, and an upload that began before it expired and is about to name them
  again finds them. An object is deleted only when no description names it and it is itself older than
  the grace: its own age says nothing about how long it has been unnamed, so the leftovers of an upload
  that did not finish or lost the race for its description wait out the grace by age, and the objects of
  a checkpoint that expired by the ghost description that kept them. No state is kept between passes, so
  a new leader starts exactly where the old one was.

### A pass

1. Read the archive's clock; list `checkpoints/points/`.
2. Plan the kept set now and a grace ago; read what those descriptions name
   (`Description::keys()`), remembered by key and modified time.
3. A kept checkpoint that names an object the archive does not have is **dangling**: it is reported, and it
   is not the anchor (the anchor is the newest one before it that restores, which is kept too, and the log
   from there), because its window's first moments would have nothing to start from.
4. Delete the descriptions in neither set, then the objects under `checkpoints/files/` and
   `checkpoints/manifests/` that no description names and that are older than the grace, in batches of
   64 with 8 requests at a time, listing the descriptions again before each batch (an object a new
   description names is left alone), then the chunks of the log that end at or below the floor.

With no description in the archive it deletes nothing. A description it cannot read (a format this build
does not know) may name anything, so no object is deleted that pass; expired descriptions and log chunks
still go, and the pass is counted as skipped.

### Two collectors, and a collector that is killed

No lock keeps two nodes from collecting at once (a leader change, a partition), and none is needed. Both
compute the same set from the same archive and clock, deleting what is gone succeeds, and a node
only deletes what no description left names: whatever one deletes the other did not need. A collector that
is killed or refused part of the way has deleted descriptions and some of their objects and no object a
description it left names; the next pass finishes. What no order of deletions closes is an upload that is
*about to* name an object that has been unnamed for the grace: it found the object, the collector deletes it
before the description is written. The upload asks again for the files it kept when it took long (see
[Archived checkpoints](#archived-checkpoints)), the collector asks for the descriptions again before every
batch (a second), and what is left is a description that is written inside that second for an object that
nobody named for six hours: the next upload that has the file puts it back (the key is the file's identity),
and until then the pass reports the checkpoint as dangling (a metric and an error line) and the window
restores from the one before it. A pass can also be told to stop between batches (a node that stopped
leading).

### Cost

- **Requests**, an hour: three or four listings (the checkpoints, the objects, the log, and the
  checkpoints again before each batch), a PUT and a HEAD of `collector/clock`, a GET for each new
  description, and a DELETE for each object that expired. The log is listed whole, since a listing has no
  limit: 14 days of chunks at one every 10 s is 121,000 objects, 120 pages of S3 and about 12 MB for the
  pass (about a hundred bytes an object). It is only as large as the busiest group.
- **Permissions**: besides what archiving needs (list, get, put), `s3:DeleteObject` on `checkpoints/*`,
  `log/*` and `collector/*`. On a bucket with versioning a delete leaves a delete marker, and the
  bucket's lifecycle rules (noncurrent versions after 14 days) free the space.
- **The node**: a thread at nice 19; listings and deletes are not paced.

### Seen from outside

The log has `archive_collected` (`kept_checkpoints`, `log_floor`, `deleted_checkpoints`, `deleted_objects`,
`deleted_chunks`, `deleted_bytes`, `waiting_objects`, `interrupted`, `ms`), `archive_collect_skipped` (warn),
`archive_collect_dangling` (error: the count and the keys) and `archive_collect_failed` (error; `cause`
`clock_skew` when S3 refuses this node's clock; the next try is after 30 s, 60 s and so on, at most the
interval). Metrics, present when the node has an archive and collecting is on:

| Metric | Type | What |
|---|---|---|
| `hashtally_archive_collector_active` | gauge | 1 while this node collects: it leads |
| `hashtally_archive_collector_passes_total`, `..._errors_total`, `..._skipped_total` | counter | passes finished, failed, and left part undone |
| `hashtally_archive_collector_deleted_checkpoints_total`, `..._objects_total`, `..._chunks_total`, `..._bytes_total` | counter | what it deleted |
| `hashtally_archive_collector_last_success_timestamp_seconds`, `..._last_pass_milliseconds` | gauge | when the last pass ended, how long it took |
| `hashtally_archive_collector_kept_checkpoints`, `..._log_floor_lsn` | gauge | at the last pass: what retention keeps, and below which position no log is |
| `hashtally_archive_collector_waiting_objects` | gauge | objects nothing names that are younger than the grace |
| `hashtally_archive_collector_dangling_checkpoints` | gauge | kept checkpoints that name an object the archive does not have: alert on above 0 |

Alert on the archive, not on one node: no node of a group has `hashtally_archive_collector_active` at 1
for more than the interval (the group has no leader), or the leader's last success is older than twice
the interval, or `dangling_checkpoints` is above 0.

### Tests

- `archive::retention`: the kept set of a checkpoint every 15 minutes for three years, at 40 moments, each
  against the rules written out the long way with a calendar of its own (days of month, leap years); the
  anchor, the newest at any age, an anchor that cannot be restored from, out-of-order checkpoints, the
  months' arithmetic.
- `archive::collect`: **a simulated year** (a checkpoint every 15 minutes, a chunk of the log every 5, files
  of a day and an hour, leftovers of losing uploads; a pass every 12 hours; at the start of each week
  and at the end exactly the checkpoints, objects and chunks that retention and the grace name are there)
  and 200 restores to random positions of the window and to every kept checkpoint (the checkpoint, its
  objects, the log from it to the target); a collector killed at **every one of its deletions** and
  finished by another (equal to a clean pass, a whole archive in between); two collectors taking turns at
  every request, in 40 orders; an upload that names an old orphan while a pass is between its listings;
  a dangling anchor; an unreadable description; the chunk at the end of the log below the floor; the clock.
- `tests/collector.rs`: the same world in a directory whose objects were aged by their modified times (a
  pass, a pass told to stop at each point, two collectors on two threads at once) and in a fake S3 with a
  clock the test sets and pages of four keys (every listing paged; the pass equal to the directory's; a role
  that may delete 0, 1, 7 or 30 objects and no more; a clock S3 refuses); and **a node in this process**
  with a window of two seconds that is written for five seconds and collects its own archive: metrics, the
  oldest position of the window restored from the archive, verified and compared with the store, the log
  after it read.
- `archive_config` and `collector`: the options, who collects (only a leader, and it stops when deposed),
  a failing archive counted and retried.


## Restore

`hashtally-server restore` makes a catalog, and the directories of a node or a group,
from the [archive](#archive): the newest archived checkpoint at or before the target, the
archived log after it applied up to the target, a checkpoint of the result, the verifier
run over it, and for a group a vote term to seed. It reads the archive and writes nothing to
it. Unix only: the log is applied by the path a node applies it by.

```bash
# What would be restored and from what: a few listings, nothing downloaded or made.
hashtally-server restore --archive-s3-bucket B --archive-s3-prefix P --latest --plan
# A single node's archive, to the latest point, a position or a time:
hashtally-server restore --archive-s3-bucket B --archive-s3-prefix P --latest      --store /data/catalog --wal /data/wal
hashtally-server restore --archive-s3-bucket B --archive-s3-prefix P --at-position 1840213 --store ... --wal ...
hashtally-server restore --archive-dir /mnt/archive --at-time 2026-12-10T12:15:00Z --store ... --wal ...
# A group's archive: one checkpoint to seed every node from, on the addresses the nodes have now.
hashtally-server restore --archive-s3-bucket B --latest --checkpoint /data/restored \
    --member 1=a:7000 --member 2=b:7000 --member 3=c:7000
```

| Option | |
|---|---|
| `--archive-dir DIR`, `--archive-s3-bucket B` (`--archive-s3-region`, `--archive-s3-endpoint`, `--archive-s3-prefix`) | where the archive is; S3 credentials are the node's (the environment, or the instance's role) |
| `--latest`, `--at-position N`, `--at-time T` | exactly one: the newest point the archive holds, the state after log position N (the `lsn` a write answered), the state the archive held at T (RFC 3339 with a zone: `2026-12-10T12:15:00Z`) |
| `--store DIR --wal DIR` | make a node's directories. A single node's archive is restored into `--store` and gets a log that starts after the position; a group's is seeded as `seed` does, which needs `--node-id N` |
| `--checkpoint DIR` | make a group's checkpoint in DIR (new or empty) for `hashtally-server seed` on each node |
| `--node-id N`, `--vote-term T` | for a group's node: the id it runs as, and the term of its vote (default: one above the highest term of the checkpoint and the log up to the position, which every node computes alike) |
| `--archive-keep-log-days`, `--archive-keep-daily-days`, `--archive-keep-monthly-months` | what the group that wrote the archive keeps, if it was not given the defaults (14, 35, 12): see "What it may target" |
| `--member ID=ADDR` | for a group on other addresses than before: member ID's peer address in the membership the nodes start with (once for each node that moved) |
| `--from-checkpoint N` | start from the kept checkpoint at position N, not the newest one at or before the target (the log is read from N, so the restore takes longer): the same position restored from two checkpoints must be one catalog, which [the drill](#restore-drill) checks. Refused when no kept checkpoint is at N, when N is after the target, and when the log after N is no longer kept (only a checkpoint's own position can be had from a checkpoint below the log's floor) |
| `--plan` | say what would be restored and stop |
| `--scratch DIR`, `--parallel N` | where log chunks are downloaded, one at a time (default: beside the output); files of the checkpoint downloaded at once (8) |

It prints lines of JSON (`restore_planned`, `restore_downloaded`, `restore_replayed`,
`restore_saved`, `restore_seeded`, `restored`, each with its milliseconds and, from `/proc`, what the
process holds: `rss_mib`, its heap `anon_mib` and `peak_rss_mib`). Exit code 2 is a
command line it cannot read, 1 a restore that did not happen. A restore that fails leaves nothing
behind: the directories it made are removed (an empty one that was there stays, empty).

### How it goes

1. **Plan.** Two listings (the checkpoints, and the chunks of the log after the oldest
   checkpoint the target needs) and one description: the target becomes a log position, the
   checkpoint is the one the archive's retention names for it (`Kept::checkpoint_for`: the newest
   *kept* checkpoint at or before it), the chunks are the ones that cover the positions after
   it. `--plan` stops here.

   **What it may target** is what [Retention and the collector](#retention-and-the-collector)
   promises, read with `archive::retention::plan` over the listing of the checkpoints, at this
   host's clock now (S3 refuses a request from a clock more than a quarter of an hour off, and the
   archive keeps an hour beyond its window): every position from the log floor (the anchor's)
   on, and below it only the positions of the kept checkpoints. A checkpoint that retention has
   dropped may stay listed for a grace (6 h, a ghost) and the log after it may be gone: a restore
   never starts from one. The options above must say what the group set (the defaults of a node
   otherwise): a restore reads a longer window as shorter if it is not told.
2. **Download** the checkpoint's files into the new directory, in parallel; each is checked
   against the length the description gives, the manifest against its SHA-256 and the
   description.
3. **Verify** it: every checksum and every structural check (`hashtally::verify::dir`, on every
   core). A restore never replays onto a catalog that is damaged: a damaged file that a merge
   read would be written again, under a valid checksum.
4. **Replay.** The chunks are downloaded one at a time, the next while the last is applied, and
   each record is applied once and in order by the apply path a node uses (`Applier`), so the
   result is what every node had at that position. The first record read is the checkpoint's own
   (when the archive holds it) and must be the one the checkpoint names. The table of references
   is not built (a node counts every reference's rows when it starts, which is a pass over every
   posting, and a restore of a checkpoint does not need it).
5. **Checkpoint** the result with the position and, for a group, the membership as of the
   target, as a node's checkpoint records them; **verify** it again.
6. **Seed**, if a node was asked for: a single node's log starts after the position
   (`Wal::seed`); a node of a group is seeded as `hashtally-server seed` does it (its store hard-linked
   from the checkpoint, its log empty and purged to the position, a vote in a term above every
   term of the log: without that openraft panics replicating), without reading the checkpoint a
   third time.

### Starting a group

A restore of a group's archive makes **one checkpoint** that every node starts from, and prints the
vote term. Two ways, both tested with three real processes:

- restore once (`--checkpoint DIR`), copy DIR to each node's volume by any means, and run
  `hashtally-server seed --checkpoint DIR --store .. --wal .. --node-id N --vote-term T` on
  each, with the T the restore printed;
- or run `restore --store .. --wal .. --node-id N` on each node, which downloads from the archive
  itself and seeds in one step: three downloads in parallel on three hosts, nothing copied between
  them. Give every node the same `--at-position` (the one `--plan --latest` printed), so that all
  are seeded at one position. The vote term is the same on all of them by construction.

The new nodes may be on other addresses: the checkpoint's membership holds each member's peer
address, so `--member ID=ADDR` replaces the address of member ID (a node not named keeps its old
one; an ID that is no member of the group at that position is refused). Then start each node with
its usual options, no `--bootstrap` and no `--peer`: the membership is the checkpoint's, and the
group elects in a term above the vote it was seeded with.

**Give the restored group an archive of its own** (another prefix or directory, even an empty
one: it begins after the restored position). Its first leader would otherwise continue the old
archive from the old end and refuse (`archive_log_blocked`), as a position restored earlier than
the end of the archive is behind it, and what the group writes next is not what the archive holds
after it. Restoring a single node's archive and then starting that node on the same archive is
fine at the latest point (it continues where the archive ends: tested), and not at an earlier
one, for the same reason.

### What it refuses

Each has its own message, and none leaves anything behind:

| Refused | When |
|---|---|
| no checkpoint | the archive holds none: there is nothing to start from |
| a target before the oldest checkpoint | the oldest the archive *keeps*: its window, and the daily and monthly checkpoints, begin there; the message names both positions (a time: the earliest time that has a position) |
| a target outside what the archive keeps | a position below the log floor that is not a kept checkpoint's own (the message names the floor and the nearest kept positions), and a time before the window (older than that only positions are promised: ask for one) |
| a target past the end | a position above both the end of the log and the newest checkpoint; a time after the newest object, which can say nothing of what came after: ask for `--latest` |
| a gap in the log | no chunk holds a position the restore needs; the message names the first missing one and how far the archive does reach from that checkpoint (`--at-position` below it restores) |
| a diverged history | two checkpoints at one position with different terms, two chunks that end at one position with different last records (the checksum in their keys), a log whose record at the checkpoint's position is not the one the checkpoint names, or terms that go back |
| a damaged object | a checkpoint file that is not the length its description names or fails the verifier, a manifest that is not what the description hashes, a chunk that is not what its key says |
| an output that is not empty, a member that is not one, `--vote-term` not above the log's terms, a node's flags for the wrong kind of archive | named, before anything is downloaded where it can be |

### Times

A time is a position, and neither a chunk nor a log record carries a time, and the nodes'
clocks differ. The map is **the archive's own clock**: every object has a last-modified time the
archive gave it when it was put (S3's, to the second; a directory's), one clock for the whole
archive whichever node led or uploaded. A chunk says that every position up to its last had been
committed before it was written; a checkpoint's description says the same of its position. So:

> the position at time T is the largest position among the objects written at least one grain
> (1 s: S3's rounding) before T.

- **No write committed after T is in the restore**: every record in an object written before T was
  committed before T, and the grain covers S3's rounding down.
- **Every write committed more than one shipping interval before T is**: the log is shipped
  when its oldest record has waited `--archive-log-ms` (10 s by default; a chunk goes at once when
  16 MiB wait), plus the upload, plus the grain. A restore to a time is as fine as the archive was
  fresh, about 12 s with the defaults; while the archive could not be reached it is as stale as
  it was, which is also what a restore to that time would give.
- **Monotonic across leader changes**: positions only grow along the archive's time, a chunk shipped
  later holds or overlaps later positions, and an object put late by a deposed leader can only make
  the map say more at a later time, never less than it said (the running maximum is taken). No
  node's clock, lock or coordination takes part, so nothing can disagree.
- **State precision**: the position, which is exact: the restore is the state after that
  position and nothing else. `--plan` names the object that gave it and when.
- **Cost**: a restore to a time lists every chunk after the oldest checkpoint (a thousand keys a
  request; about 120,000 for 14 days at a chunk every 10 s), where a position or the latest point
  lists only the chunks after one checkpoint.
- **An archive copied without its modified times** (a plain `cp` of the directory, a bucket
  restored from a backup) has the time of the copy on every object: a time before the copy is
  refused (before the oldest, with the earliest time it has), a time after it is the end of the
  archive. Restore such an archive by position.
- **A change of format** (ticket 38's upgrade): none is needed or made. A later release that
  stamps its chunks or its log would write the stamps only after the upgrade's `finalize`, and a
  restore would read both: the object's time stays the floor. A collector (ticket 29) must not
  copy or rewrite chunks without keeping their times, or the map moves.

### Cost

What it costs is measured by `restore_cost` on a build with optimizations (a node writes
the archive to a directory; the command then restores it; the numbers are the command's own
lines, the memory is read from `/proc` 10 ms apart). The archive is a directory on the
same disk with its files in the page cache, so the download is a local copy that waits for the
disk to take it (`get` syncs each file), not a network, and the machine is a laptop (8 threads)
that other jobs share. Each row is one run on a quiet disk.

| Archive (references of 4,150 rows) | Plan | Download | Verify | Open | Replay (of it, applying) | Save | Verify | Total |
|---|---|---|---|---|---|---|---|---|
| 16,000, then 2,000 more: checkpoint 356 MiB, 75 MiB of log, result 415 MiB | 17 ms | 416 ms | 206 ms | 253 ms | 1,089 ms (1,088) | 822 ms | 190 ms | 3.0 s |
| 16,000, then 15,000 more: checkpoint 361 MiB, 480 MiB of log in 42 chunks, result 674 MiB | 3 ms | 419 ms | 215 ms | 250 ms | 9,412 ms (8,879) | 5,374 ms | 287 ms | 16.0 s |

- **Applying** is 0.54 to 0.9 ms a record over the runs (14,999 records in 8.5 and 8.9 s; 1,999
  in 1.1 to 1.7 s), including the merges, which run inline. A node's writer needs 1.15 to
  1.2 ms for the same record: it also commits, syncs and publishes to searches. The log's
  download (2.1 s for 480 MiB) is done while the records are applied.
- **Verify** reads the checkpoint through a mapping at 1.1 to 2.3 GiB a second with its files
  in the cache; **open** takes 0.16 to 0.3 s for 138 to 361 MiB (it copies the keys and the
  directory of every segment to the heap).
- **Save** writes what the replay changed (154 MB of a 415 MiB result, 674 MiB of a 674 MiB
  one) and syncs it.
- **Noise.** The CPU phases agree within about 10 % from run to run. The phases that wait for
  the disk do not: the same download of 360 MiB took 0.4 s and 24.6 s, and the same save 1 s
  to 33 s, as other jobs wrote to the disk (the runs in between: 12 to 25 s). A run of the
  slowest kind took 35 s in all where the quiet one took 16 s. The totals above are the quiet
  ones, and a total on a busy disk is the disk's.

**Memory.** The log is never held: the chunks are downloaded one at a time (16 MiB at the most)
into files, read one at a time, and the channel to the replay holds one more; the checkpoint's
files are downloaded to the disk and read through mappings. What the process holds is what the
library holds for a catalog: the keys and the directory of every segment (24 bytes for each
distinct hash of each segment: what a node serving the same catalog holds), the segments a merge
made below the spill threshold (64 M postings) that are not saved yet, and the pieces of a merge
in flight. The postings of the checkpoint stay in the mapped files, which the kernel can drop.
Measured (peak of `VmHWM`, of it `RssAnon`, the heap; the restored catalog's size on disk):

| Restore | Result | Peak resident | Of it heap |
|---|---|---|---|
| 8,000 references of the checkpoint, no log | 237 MiB | 439 MiB | 312 MiB |
| 16,000 references, no log | 356 MiB | 397 MiB | 258 MiB |
| 8,000, then 2,000 records (77 MiB of log) | 242 MiB | 1,364 to 1,453 MiB | 1,044 to 1,119 MiB |
| 16,000, then 2,000 records (75 MiB of log) | 415 MiB | 1,141 to 1,163 MiB | 913 to 931 MiB |
| 16,000, then 15,000 records (480 MiB of log) | 674 MiB | 2,059 to 2,181 MiB | 1,501 to 1,621 MiB |

The peak is the open's directory (258 to 312 MiB here) and the tail's segments and the merges
that build them, which are in memory until a merge reaches the spill threshold; so it follows
the tail replayed until then (62 M postings of it, the last row) and the catalog's directory,
and does not follow the log's bytes or the archive's: a catalog twice the size (242 to 415 MiB)
had a lower peak (1.39 to 1.16 GiB). A restore wants the memory of a node that serves the
catalog, and about 1.3 GiB of heap more while it replays a tail of up to a spill's size (every
merge past it goes to a file, which holds 13 bytes a distinct hash). Two things measured and not
done: a lower spill threshold for the replay (8 M postings; 8,000 references and 2,000 records)
took the heap after the replay from 650 to 497 MiB and its peak from 847 to 743 MiB, at the
price of more merges written to files, which a tail of hundreds of millions of postings would
feel; and the allocator keeps
what a restore freed (`MALLOC_MMAP_THRESHOLD_=131072` in the environment lowered the heap's peak
by 20 %, from 1,054 to 835 MiB, and what is left at the end from 311 MiB to 30), which the
process could only change with unsafe code and so leaves to the deployment.

**Why the benchmark once went past 4 GB.** It was the node that makes the archive, in the
benchmark's process, and not the restore: the first version gave every row a random 32-bit
hash, so that every posting was a distinct hash, and 25,000 references (104 M postings) took
the node past 4 GB (the kernel stopped the test at 4.1 GB). A real catalog's postings share
their hashes (136 postings a hash), and the benchmark now draws them from 4 M values
(`RESTORE_HASHES`): the node peaks at 856 MiB for 4,000 references and 1,000 more, 1,384 to 1,542 MiB for
8,000 and 16,000 with 2,000 more, and 1,889 MiB for 16,000 with 15,000 more. With every hash distinct again (4,000 and
1,000) it peaks at 1,463 MiB, and a restore of it at 1,399 MiB (807 with 4 M values): 24 bytes
of heap a distinct hash in each segment, as the library documents, is the difference.

**At the design size** (2 billion rows: 481,316 references of 4,150 rows, a catalog of 8.65 GB,
100 upserts a second, a checkpoint at least every 15 minutes, so a tail of up to 90,000
records and about 2.8 GiB of log at the 33 KiB a record the benchmark's records are):
**nothing here was measured at that size**; these are the measured rates carried over, with
each assumption named.

| Phase | Rate it is taken at | Time |
|---|---|---|
| Download of the checkpoint | 8 files at once; 100 to 400 MB/s in all from S3 in the same region (the instance's network); the largest file alone is one stream of 50 to 100 MB/s | 35 to 90 s (the largest file, if it is 4 GB, takes 40 to 80 s alone) |
| Download of the log | 180 chunks of 16 MiB, one at a time, 50 to 100 MB/s each, while the last is applied | hidden behind the replay |
| Verify, twice | 8.65 GB at 0.35 to 2 GiB/s (a cold NVMe volume to a warm one) | 10 to 50 s |
| Open | 0.25 s for 361 MiB, in proportion to the distinct hashes | about 6 s |
| Replay | 90,000 records at 0.54 to 0.9 ms measured, 1.2 ms as the writer's | 50 to 110 s |
| Save | the tail's 2.6 GB written and synced at 130 to 800 MiB/s (measured: 674 MiB in 0.8 to 5.4 s) | 4 to 20 s |
| Listing | a latest or position restore: a few requests; a time: 120,000 keys at 1,000 a request | under 1 s; 10 to 30 s |

That is **about 1.5 to 5 minutes against the 30 the promise gives**, and three times the slowest
of it still fits (the sums of the rows: 105 s and 276 s). What would change it: the tail's merges past the spill threshold at hundreds of
millions of postings (measured to 62 M), where a merge goes to a file and its cost is not in
the rates above; a catalog file of several GB downloaded as one stream (not parallel within a
file yet: the first thing to do if the download is the long part); and a disk that is busy, as
the noise above shows. The S3 backend was tried only against the fake server (the restore
command in `archived_checkpoints`): no S3 time was measured, and the download rows are
assumptions about the network, not about this code.

### Tests

`tests/restore.rs` runs a real node (in this process) that archives to a directory, takes
writes from six writers at once (upserts at new, equal and old versions, removals; each key
one writer's, so the model needs no order between writers), and keeps a model of the catalog
after each log position by the rules of the specification alone. It checks: the latest point and
**fifty positions** (every checkpoint's and its neighbours', the oldest and the newest the archive
can give, and the rest random) and **fifty times** each equal the model through the reference
digests (key, version, distinct rows, checksum of the rows) with the verifier clean; for a time,
that no write sent after it is in the restore, that every write answered over the archive's
measured delay (the longest an answer waited for an object, printed) and a grain before it is, and
that a later time never maps to an earlier position; that the restore changed nothing in the
archive; a plan makes nothing; and every refusal above (the oldest time exactly: a millisecond
before it is refused, at it is not; a missing chunk; a second chunk at one end; two terms at
one position; a flipped byte in a chunk and in a checkpoint file) names itself and leaves nothing
behind. A second test loses the node (its directories are deleted), restores the latest point with
the command, starts the node over what it made, and shows that its next write is the next
position, that the archive goes on from the old end, and that the archive then restores to all of
it. `tests/group/restore.rs` does it with a group of three processes: a leader killed, a second
paused, a third elected, archived checkpoints between rounds; fifty positions and fifty times
against the model; then all three nodes lost, the latest point restored on other addresses
(`--member`), node 1 seeded from the checkpoint by `seed` and nodes 2 and 3 straight from the
archive, the group started: it holds what the model says, takes writes, and its own archive
begins after the restored position. `archived_checkpoints` runs the command against the fake S3
server.

`restore_cost` (`cargo test --release --test restore -- --ignored --nocapture restore_cost`) is
the measurement. With `RESTORE_DRILL=1` it also runs [the drill](#restore-drill) on its archive and
prints its times, and `RESTORE_LIMIT_SECONDS` fails it when a restore takes longer.

## Restore drill

`hashtally-server drill` is the specification's weekly check that the archive restores. It
restores the latest point of the archive and one random point of its window, with the restore
command's own code, holds each restore to five conditions, and prints one line of JSON, the
verdict, with the timings. An operator runs it by hand; [a weekly job](#the-weekly-job)
runs it on a group of three processes; a job on staging runs it against the real archive and a
follower (the runbooks say what to do with a failed one). Unix only.

```bash
hashtally-server drill --archive-s3-bucket B --archive-s3-prefix P --edges \
    --follower https://node-b:8080 --ca ca.pem \
    --admin-token-file /run/hashtally/drill-admin --search-token-file /run/hashtally/drill-search \
    --scratch /data/drill
```

| Option | |
|---|---|
| `--archive-dir DIR`, `--archive-s3-bucket B` (and the other `--archive-s3-*`), `--archive-keep-log-days`, `--archive-keep-daily-days`, `--archive-keep-monthly-months` | where the archive is, and what the group that wrote it keeps (as for [restore](#restore)): the window the random point is drawn from is what that retention keeps |
| `--follower URL`, `--ca FILE`, `--admin-token-file FILE`, `--search-token-file FILE` | the live node the latest point is compared with: its address (HTTPS only, TLS 1.3, as the node serves; a follower, which has a catalog of its own), the authority that issued its certificate (default: the public roots), and files that hold a token of the admin role (the digests) and one of the search role. A token is the first word of its file and is never printed or logged |
| `--scratch DIR` | where the restored catalogs are made: room for two at once. The drill makes a directory of its own in it and removes it, whatever the verdict (`--keep` leaves it) |
| `--edges` | also restore the oldest position of the window and the newest checkpoint that only the daily rule keeps and the newest that only the monthly rule keeps: what [the collector](#retention-and-the-collector) must keep |
| `--seed N`, `--position N` | the seed of the random point and of the searches (default: the clock; the verdict says it), or the random point itself |
| `--searches N` | fixed searches to compare (50) |
| `--max-restore-seconds N` | what a restore may take (1800: the promise of the specification) |
| `--patience-seconds N`, `--attempts N` | how long to wait for the live node to reach the restored position (60), and how many times the latest point is restored again when the node went beyond it (3) |
| `--config FILE`, `--preset NAME` | the live node's configuration file, for its presets and floors (what it says of its source, group, archive and credentials is not used), and the preset every search names: so that a search means the same on both sides |
| `--threads N`, `--follower-threads N` | threads of the digest passes and of the searches (one per core), and of the live node's digest pass (1: it takes them from the node's searches) |
| `--no-record` | do not put the verdict in the archive. By default the drill writes it to `drills/last.json`, where the nodes that have the archive read and report it (see [Observability](#the-last-restore-drill-and-how-its-result-reaches-prometheus)): the drill's credentials then need the right to write that key, which the rest of the drill does not |

It prints lines of JSON on standard error (`drill_started`, `drill_restore_started`, each restore's `restore_*` events,
`drill_restore_finished`, `drill_finished`) and the verdict, one line, on standard output. **Exit code** 0: every condition of every restore held.
1: one did not, or the drill could not do what it was asked (the verdict's `failures` say which,
each as one sentence an alert can carry), or the verdict could not be recorded (it is printed first). 2: a command line it cannot read. The verdict carries
`pass`, the seed, the archive's end, checkpoints and log floor, the live node's state, and for each
restore its target, position, checkpoint, chunks and records, references and postings, its time by
phase (`restore_ms`, `phases`), how long a node took to serve it (`serve_ms`), how long the comparison took
(`compare_ms`), the process's `peak_rss_mib`, the digests' and the searches' reports, and the six
`checks` (`restore`, `verifier`, `position`, `digests`, `searches`, `time`: `pass`, `fail` or `skipped`, each with what it
saw). From a group of three, run by the weekly job (cut to two restores and the first of their
fields):

```json
{"event":"drill","pass":true,"seed":5,"total_ms":1247,"limit_seconds":120,
 "archive":{"end":3601,"checkpoints":12,"oldest_checkpoint":1141,"newest_checkpoint":3581,"log_floor":2241,"group":true},
 "follower":{"url":"https://127.0.0.1:33759","state":"follower"},
 "restores":[
  {"name":"latest","target":"the latest point","compared_with":"follower","position":3601,"checkpoint":3581,
   "chunks":2,"operations":20,"live_references":35,"postings":18214,"restore_ms":21,
   "phases":{"plan":2,"download":7,"verify":0,"open":0,"replay":2,"save":5,"verify_result":0},
   "serve_ms":1,"compare_ms":11,"peak_rss_mib":14,
   "digests":{"lines":35,"other_lines":35,"differing":0,"only_here":0,"only_there":0,"sha256":"1043ede4…"},
   "searches":{"run":50,"equal":50,"differing":0,"moved":0,"with_candidates":40,"clips":40,"found_source":40},
   "checks":{"restore":{"status":"pass","detail":"from the checkpoint at position 3581, 20 records of 2 chunks"},
             "verifier":{"status":"pass","detail":"7 files, 304048 bytes, no fault"},
             "position":{"status":"pass","detail":"the restore ended at position 3601, the target is 3601"},
             "digests":{"status":"pass","detail":"35 lines equal, at position 3601, SHA-256 1043ede4…"},
             "searches":{"status":"pass","detail":"50 of 50 searches equal, 40 with candidates, 40 of 40 clips found their reference"},
             "time":{"status":"pass","detail":"0.0 s against 120 s"}}},
  {"name":"random","target":"position 3339","compared_with":"older_checkpoint","position":3339,"checkpoint":3081, …}],
 "failures":[]}
```

### The five conditions

Each restore is made by the restore command's own code (`restore::restore`) into a directory of the
drill's own, and then:

| Condition | How it is held |
|---|---|
| **The directory verifier is clean** | `hashtally::verify::dir` is run by the drill on the directory it was given, whatever the restore verified on its way (it verifies twice): every checksum and structural check, no fault |
| **The position equals the target** | the log position the restore ended at is the position asked for, or the end of the archive for the latest point |
| **The reference digests equal** | the restored catalog is served by a node of the drill's process, read only, over the directory, with ephemeral tokens and no port; it and the live node stream `/v1/admin/digests`, and the two streams are merged by key and every line (key, version, distinct rows, checksum) is compared. The report counts the lines that differ and the keys on one side only, keeps the first few, and gives the SHA-256 of the restored side's lines, which a model of the writes reproduces |
| **Fifty fixed searches give the same results** | the searches are cut from the restored catalog's own references (four in five: a clip of 500 rows of a reference, with its times shifted) and from noise (one in five), by a pass over its postings that the seed fixes; each is sent to both sides with the same preset, and the answers are compared by candidate (key, votes, best bin, noise statistics: not the id a node gave the reference), status included. How many clips found their reference is reported, and is not a condition |
| **The restore takes under 30 minutes** | the restore command's own time, its plan to its last verification, against `--max-restore-seconds`. What a node took to start serving the result is reported beside it, not in it |

A drill that could not run a condition says so: the condition is `fail` when the live node could not be
reached, when it did not reach the position, or when the restore failed, and `skipped` only where it
is not asked (the edges' digests, the second route of the random point). A verdict passes when no
condition failed and the restores asked for were made.

### The random point

The live node holds the latest state, not the state of last Tuesday, so the latest point is compared with it and
**the random point is compared with itself, restored twice**: from the newest checkpoint at or before it
(the route a restore takes) and from the one before that (`--from-checkpoint`), which replays a longer log
through another checkpoint. The two catalogs must have the same digests and answer the same fifty searches, which they
do only if the checkpoints, the log and the way it is applied are all of one history: a chunk lost, a checkpoint
that is not what the log made, or an operation applied differently in a restore from a replay each shows as a
difference. The point is a log position drawn uniformly from the window the archive promises, from its second checkpoint (so that
an older one exists) to its end; `--seed` draws it again from the same archive, and the verdict says the seed and the
position. A window with one checkpoint has no second route: the random point is restored and held to the verifier, the
position and the time, its digests' SHA-256 is reported, and its comparison is `skipped`. (The
fifty random points that equal a model of the writes are those of [the restore's tests](#tests), which the
drill does not repeat: it needs no model.)

`--edges` restores the positions that the collector must keep restorable, each held to the verifier, the
position and the time, with the SHA-256 of its digests in the verdict (they have nothing live to be compared with):
the oldest position of the window (the log floor, or the first checkpoint while the whole log is kept), and the
newest checkpoint that only the daily rule keeps and the newest that only the monthly rule keeps, outside the
window and not the one the window's log starts from. A group's test of the collector (`tests/group/drill.rs`) shows the
restores equal the model.

### A node that takes writes

The comparison needs the live node to be still: at the restored position, and there for the whole digest
pass and the fifty searches (about a minute at the design size). The node's position is the `lsn` of a one-row
search; the drill waits for it to reach the restored position (`--patience-seconds`), looks again after the digest pass,
and counts an answer to a search of any other position as `moved`, never as equal or different. A node that went beyond
the position is a latest point that is no longer the latest: the restore is made again, up to `--attempts`, and then the
condition fails by saying that the node takes writes. This is right on a staging group whose writers are paused or rare
and wrong on one under load. Digests that carry the position
they are of would let the comparison be made at the node's own position and are not done.

### Cost

**Beside a live node.** The comparison runs a digest pass and fifty searches against the node named by `--follower`, and the digest pass takes that node's threads
(`--follower-threads`, 1 by default). On a small machine this slows its searches for a moment: on an instance of 2 search threads and a catalog of 499 million rows, one drill
made the node's p95 5.8 s once and one search a 504 at its 10 s deadline. So point `--follower` at a follower, not the leader, keep `--follower-threads` at 1, run the drill when the searches
are few, and expect `HashtallySearchOverTarget` for a preset with a tight target to fire if it is run beside a busy one. The node's reading of the drill's record (every `--archive-drill-ms`)
is one small object a read and costs it nothing worth counting.

The restore's, and beside it: a pass of the verifier over the result; a node's start over the result (0.15 to 0.2 s here, a
read-only open); the digest pass on each side (the live node's takes the node's threads, `--follower-threads`); a pass over the postings to derive
the searches; the searches. Disk: the restored catalog, and a second at once for the random point (the drill removes what it
made). Memory: a restore's, and a node's mappings and the digest sums (20 bytes a reference) beside it.

Measured with `restore_cost` (`RESTORE_DRILL=1`: after the restores of that benchmark, the drill is run on its archive against a
node that starts from the store of the node that made it), 4,000 references of 4,150 rows (20.75 M postings) and 1,000
records more, on the laptop others share, 4 threads, a release build (thin LTO, 16 codegen units):

| Restore | Position, from a checkpoint at | Chunks | Restore | Of it: replay / save | Serve | Compare | Peak resident |
|---|---|---|---|---|---|---|---|
| latest, to the live node | 5,000, from 4,000 | 3 | 1,721 ms | 675 / 407 ms | 204 ms | 966 ms (derive, digests, 50 searches) | 999 MiB |
| random, to itself restored from 2,000 | 4,191, from 4,000 | 2 | 1,015 ms | 32 / 339 ms | 150 ms | 147 ms | 858 MiB |
| the same, from 2,000 | 4,191, from 2,000 | 11 | 2,954 ms | 1,832 / 611 ms | 163 ms | | 1,519 MiB |
| oldest of the window (edge) | 2,000, from 2,000 | 0 | 494 ms | 0 / 19 ms | 135 ms | 66 ms (digests of its own) | 744 MiB |

The drill took 10.1 s in all, against 6.2 s of restores, 0.65 s of serving and 1.2 s of comparisons: the other 2.1 s is the verifier it runs over each
result, the removal of what it made, and the listings. The comparison is 8 ns a posting for a catalog's own digests (the edge) and about 46 ns a posting with
the derivation, the live node's digest pass (on one thread) and the searches. The `peak_rss_mib` of the benchmark's rows is the
benchmark process's, which holds what its node left (about 250 MiB); the command's own are the lower numbers.

**What this is at the design size** is extrapolated, not measured: a restore of 1.5 to 5 minutes ([Cost](#cost-2)), three of them in a drill with an edge
(the random point's second route replays one more checkpoint interval of log, which is the longer), the verifier over each (10 to 50 s
at 0.35 to 2 GiB/s), and a comparison of about 1.5 minutes at 46 ns a posting over 2 billion postings: **about 10 to 30
minutes for a drill with its edges, each restore against the limit of 30**, and 17 GB of scratch. The drill's limit is a restore's, not the drill's.
A drill that takes the time of three restores is a job, not a check to run on a push.

### The weekly job

`.github/workflows/restore-drill.yml` runs on Mondays and by hand. It runs `tests/group/drill.rs` in release (the
deployed profile) on a runner: three server processes with TLS, tokens and an archive to a directory write for a few
minutes; the archive's objects are then aged and the collector runs; and `hashtally-server drill`
restores the latest, a random point, the oldest position of the window and the newest daily checkpoint, against a follower,
with the SHA-256 of every restore's digests equal to the model of the writes. A copy of the archive that lacks a file of its newest checkpoint
is then drilled, and must fail with `latest.restore`. The job's summary is the verdict's table, and the verdict is kept as an
artifact; a second step measures the restore and the drill at a larger catalog (`restore_cost`) and fails if a restore takes
longer than `RESTORE_LIMIT_SECONDS` (300 s there).

**What is scaled**, and by how much, since a runner cannot hold a catalog of 2 billion rows for 14 days:

| | In the job | In the design |
|---|---|---|
| writes | 3 stretches of 10 rounds of 300 upserts and removals of 40 references (most of 24 to 63 rows, four of 4,150), through the leader | 100 upserts a second into 481,316 references of 4,150 rows |
| the window | the archive's objects have their modified times set back 20 days (first stretch) and 15 (second) in the middle of the run, so that the daily rule alone keeps the first stretch's last checkpoint, and the collector runs every 300 ms with a grace of 100 ms | 14 days of log, 35 days of daily checkpoints, 12 months of monthly, a pass every hour with a grace of six |
| checkpoints and log | a checkpoint every 20 entries, archived each second, the log shipped every 300 ms | every 30,000 entries or 15 minutes, archived every 15 minutes; the log every 10 s |
| the limit | 120 s a restore | 1,800 s |
| the archive | a directory | S3 (the drill takes a bucket; it was tried against the fake server only) |
| catalog size | about 40 references, 20 thousand postings | 2 billion postings |

`DRILL_ROUNDS`, `DRILL_WRITES` and `DRILL_SEED` set the writes (`cargo test --test group -- the_drill_passes` with the defaults, 2 rounds of
30, takes 12 s; 6 rounds of 200, 96 s, was run with the numbers above: 12 checkpoints archived, the log floor at 2,241 of 3,601, every restore equal to the model, the drill's own time 1.2 s).
A failed run's logs are in its output (the nodes' lines are printed with the panic); its verdict is the artifact.

### Tests

`tests/restore.rs` (the drill against a live node process started over a copy of a fixture's store and log, with TLS and tokens, and a
fixture archive of a node that took writes through a model):

- the latest point equals the model (its digests' SHA-256 is the model's, whatever the live node says), the random point's two routes equal each other
  and the model, the edges equal the model, and the live node's answers equal; the archive is unchanged, the scratch directory empty, the command exits 0 with one
  line of JSON;
- **it fails when it should**, each with the condition and the words that name it: a chunk of the log with a byte changed
  (`latest.restore`: "record fails its checksum at position …", exit 1); an archive with no checkpoint (`archive: … no archived checkpoint`); an object a checkpoint names that is not
  in the archive (`latest.restore`: `no object "checkpoints/files/…"`); a live node that holds another catalog at the same position (`latest.digests`: "keys differ", with the
  searches failing too); a live node that takes writes ("takes writes … beyond", the latest point restored again, and the one report); a restore slower than the limit (the limit set to 0: `time` fails on every restore);
- the live node's presets (`--config`, `--preset`) are used on the restored side too, and without them the two sides answer differently and the drill says so.

`tests/group/drill.rs`: the weekly job's test, above, and the same drill on a damaged copy of the archive failing. Unit tests: the digest merge
and the search comparison with fake sides (a line that differs, a key on one side, a node that moved, a response that ends in the middle of a
line, an answer that is retried), the command line (no token in an error), and `--from-checkpoint` in the plan (a base that is no kept checkpoint,
one after the target, one below the log's floor).

## Write-ahead log

`hashtally_server::wal` is the log every write goes through, and that
openraft's log store is built on (see [The raft log store](#the-raft-log-store)):
every write is durable here before it is answered. Unix only.

A log is a directory of segment files named by the index of their first
record (`00000000000000000001.wal`) and a purge record (`purged`). A segment
is closed once the next batch would pass 64 MiB; nothing is preallocated.
Integers are little-endian.

| | Layout | Bytes |
|---|---|---|
| segment header | magic `HTWL`, format `u16`, 2 zero bytes, first index `u64`, CRC-32C `u32` | 20 |
| record | CRC-32C `u32`, payload length `u32`, term `u64`, leader node id `u64`, index `u64`, tag `u8`, payload | 33 + payload |
| purge record | term `u64`, node id `u64`, index `u64`, CRC-32C `u32` | 28 |

The record's checksum covers every byte after it, so a damaged length is
caught like a damaged payload, and a record of zeros (a file a crash extended
and never wrote) does not pass for an empty one. The term, the node id and
the index are what openraft's log id holds. The tag is the caller's and the
payload is opaque: the write path puts an operation's tag and payload there
(1 an upsert, 2 a removal), and the raft log store the tags of its blank (3)
and membership (4) entries. The index is the log position the API answers as
`lsn`.

What it promises:

- **Grouped syncs.** Appends are written on the calling thread, so a read sees
  them at once, and one sync thread makes them durable: every batch written
  since its last `fdatasync` is covered by its next. A caller is answered,
  with the indexes its records got, only after a sync that began after they
  were written. A call is cut into batches of at most 1 MiB; a larger record
  is a batch of its own. Nothing is copied per record: the heads are built on
  the stack and go to the kernel with the caller's payloads in one vectored
  write. A call allocates once, for the channel its caller waits on; a caller
  that only passes the news on (the raft log store) gives a callback instead,
  which the sync thread makes itself right after the `fdatasync`, so no task is
  spawned and no thread woken to await it.
- **A torn tail is cut on open.** In the last segment, the first record that
  is short, out of sequence or fails its checksum ends the log; the file is
  cut there and synced. Whatever followed was never acknowledged. A damaged
  record in the middle of the last segment is treated the same way, since a
  crash can leave blocks written out of order and a torn write cannot be told
  from rot there.
- **A bad checksum anywhere else stops the node** (`Error::Corrupt`): in a
  sealed segment, a segment header, the purge record, or a hole between
  segments. A crash cannot tear a sealed segment: the segment being left is
  synced before the next is created.
- **A failed write or sync stops the log** (`Error::Failed`). Nothing is
  retried: after a failed `fdatasync` the file's contents are unknown.
- **The committed position is kept in memory only.** A copy on disk is safe
  only if written after the sync that covers the index it names; a follower
  is told a position is committed before its own copy of the entries is
  durable, so a copy written ahead of the sync pointed past the end of the
  log after a power cut and openraft refused to start (the spike's finding).
- **A purge keeps its id** and a log may start after one: reads are clipped to
  the first index, and `Wal::seed` makes an empty log that starts after a
  checkpoint's log id. A purge past the last record (a checkpoint installed
  ahead of the log) drops every record and moves the end of the log to the
  id.

| Operation | |
|---|---|
| `Wal::open(dir, Options) -> Result<Wal, Error>` | read and check every record, cut a torn tail, start the sync thread |
| `Wal::seed(dir, purged: LogId) -> Result<(), Error>` | an empty log whose first record is `purged.index + 1` |
| `append(&[Record]) -> Result<Pending, Error>` | at the next index; `Pending` is a future (`.await`) or `.wait()`s on a thread, and resolves to the indexes once durable |
| `append_at(first, &[Record]) -> Result<Pending, Error>` | at a named index, which must follow the last record (`Error::Gap`) |
| `append_at_then(first, &[Record], then) -> Result<Range<u64>, Error>` | as `append_at`, with `then(Result<(), Error>)` called on the sync thread once the records are durable instead of a `Pending` |
| `read(Range<u64>, max_bytes) -> Result<Vec<Entry>, Error>` | clipped to the first index; one `pread` per segment, every checksum verified, payloads are slices of one buffer |
| `truncate_after(Option<u64>) -> Result<(), Error>` | cut an uncommitted tail, durably |
| `purge(LogId) -> Result<(), Error>` | drop records up to and including the id, keep the id; past the last record, empty the log and move its end to the id |
| `first_index`, `last_index`, `last_id`, `purged`, `next_index` | where the log starts and ends |
| `extent() -> Arc<Extent>` | the first and last index, the last one a sync made durable, and the bytes of the files, read from atomics without the log's lock |
| `set_committed`, `committed` | the committed position, in memory |
| `recovery`, `is_failed` | what open found and cut; whether a write has failed |

`Options` holds the segment size (64 MiB), the batch cap (1 MiB) and an
optional observer called after each sync with how long it took, the bytes and
batches it covered: the hook the server's sync metrics hang on.

Costs worth knowing:

- Opening reads every byte of every segment, so a restart takes time in
  proportion to the log kept: 253 MiB were checked in 92 ms from the page
  cache (about 3 GB/s, the checksum's speed); a cold disk reads at its own
  pace. A segment's index is 4 bytes a record.
- The write happens on the calling thread: 0.08 ms for 33 KiB and 0.5 ms for
  a MiB on this laptop, so an 8 MB upsert blocks its caller a few
  milliseconds. Callers that mind run it on a blocking thread.
- A roll to the next segment syncs the old one under the log's lock, so reads
  wait one sync every 64 MiB.
- A sealed segment is opened when a read needs it, so only the last segment
  holds a descriptor.

### The raft log store

`hashtally_server::raft` is openraft's log storage (`RaftLogStorage` and
`RaftLogReader`) on that log, and the type configuration every openraft type is
instantiated with. openraft is pinned exactly, `=0.10.2`, without its default
features (those add `clap`); it adds 38 packages to the lock file. The state
machine is [below](#the-raft-state-machine), the peer transport and the node that
runs them [after it](#the-peer-port). A node started without the group's
options does not use the store or the state machine: it still logs every
operation as term 1 of node 1, as before.

The store keeps everything in the log's directory:

| openraft | Where |
|---|---|
| an entry | a WAL record: the entry's log id is the record's term, node id and index. A normal entry is **one operation**: its tag is the record's tag (1 an upsert, 2 a removal, the tags [`ops`](src/ops.rs) defines) and its payload is the record's payload, so the log holds the bytes the single-node write path logs, and a read hands a payload back as a slice of the buffer it filled. A blank entry is tag 3 with no payload, a membership change tag 4 with the membership as JSON (rare, and text keeps a log written by one release readable by the next). A normal entry whose tag is 0 or 3 to 15 is refused, and a record of any other tag is an error when read, not something to skip |
| the vote | the file `vote`: term `u64`, node id `u64`, committed `u8`, CRC-32C `u32` (21 bytes), replaced atomically on every `save_vote` (written beside, synced, renamed over, the directory synced), so it is the old vote or the new one after a crash. Read once at open and kept; a vote that fails its checksum or is the wrong length stops the node, since one that forgot its vote could vote twice in a term |
| `purge` | the log's purge record. A purge past the last record, which is what installing a checkpoint ahead of the log makes openraft ask for, empties the log and moves its end to that id |
| `truncate_after` | `Wal::truncate_after`, durable when it returns, after waiting for the appends whose sync is still awaited, so that no entry it cuts is reported durable afterwards |
| the committed position | memory only (`Wal::set_committed`): see the log's promises. After a restart `read_committed` is `None` and the group says what is committed again |
| a seeded node | `LogStore::seed(dir, purged, vote)`: an empty log that starts after a checkpoint's log id, with, for a group restored from the archive, a vote in a term above every earlier one (without it openraft panics in replication) |

The leader id is openraft's advanced one (a term and a node id), which is what
the log's records carry; a log written under the other leader id type cannot
be read under this one, so it is a format decision.

**Byte caps.** openraft counts entries and the service's are up to 16 MiB, so
the store caps by bytes, at the log's batch cap (1 MiB): an `append` is cut by
the log into batches of at most that, each written with one vectored write,
and `limited_get_log_entries` (what replication reads through) returns entries
until that many bytes have been taken, at least one, so an entry over the cap
is sent alone. `try_get_log_entries` is not capped: openraft's contract is to
return every entry of the range.

**Where the blocking happens.** An append is written on openraft's core task,
into the page cache (the 11 µs of a 33 KiB entry below), and the log's sync
thread calls openraft's `IOFlushed` callback itself right after the
`fdatasync` that covers it, so the callback fires only once the entries are
durable and appends that arrive during a sync share the next one. A segment
roll syncs the segment it leaves before the append returns, once every 64 MiB.
Reads, the vote, `truncate_after` and `purge` run on the blocking pool.

**Tests.** `cargo test --test raft_log` runs openraft's own log-storage suite
(`openraft::testing::log::Suite`, 46 cases, with a state machine that keeps
only what the suite looks at; the service's own state machine runs it too, with
the log store, in `raft::machine_tests`) three times: with the log's own settings, with
segments of 200 bytes and batches of 80 (so that every roll, every purge that
removes files and every truncation across files happens), and with a segment
that holds one record. The unit tests (`cargo test --lib raft`) hold what the
suite does not: the three kinds of entry round-trip, refused tags, the vote
file (every byte flipped and every cut), the committed position never written,
seeding, the byte caps (batches seen through the sync reports), a callback
that comes only after its sync (a sync gated shut), a truncation that waits for
one, a failed sync reaching openraft, a purge past the end, a damaged record
read back.

**Cost.** `cargo run --release --example raft_log_bench -- DIR [ROUNDS]` times
three ways to append one entry and wait for it to be durable, taking turns
round by round: the log directly (`Wal::append` awaited), the store, and the
store as it was first written (a task spawned to await the log and call
openraft back). On tmpfs, where a sync costs nothing and what remains is the
software, 15 rounds, median of rounds (the range of the rounds in brackets):

| | log directly | store | task per append |
|---|---|---|---|
| one 33 KiB entry, call until woken, less its sync | 11.4 µs (11.3 to 11.7) | 11.5 µs (11.5 to 11.8) | 14.6 µs (13.0 to 14.8) |
| 1 MiB batch of 31, call until woken, less its sync | 240 µs (221 to 259) | 221 µs (207 to 257) | 229 µs (224 to 265) |

The store costs what the log costs, and the task per append cost a quarter
more on a small entry: the thread wake-up the callback saves. On the NVMe the
figure beyond the `fdatasync` is 20 to 170 µs and the same for all three: it
is the wake-up from an idle core, and moves between those values from run to
run. Reads, from the page cache: one entry 10.4 µs through the store against
5.5 µs from the log (the hop to the blocking pool and the entry's decode), 31
entries (1 MiB) 131 µs against 115 µs.

### The raft state machine

`hashtally_server::raft::StateMachine` is openraft's `RaftStateMachine` over the
catalog store, and its snapshots are the store's checkpoints. It is the other
mode of the apply path, not a change to it: a node that leads its own log runs
exactly what it ran, and a node of a group runs the same `Applier` on the
entries openraft commits.

**Applying.** openraft hands `apply` the entries of one or more commits, already
read; the state machine passes them to a thread of its own (priority of the
write path's apply thread), which owns the store, and returns when they are
applied. The thread works in groups of at most 64 entries: apply each, publish
the catalog once, then answer each entry's responder.

| entry | what it does | what the request that wrote it is answered |
|---|---|---|
| an operation (tag 1 or 2) | decoded as the log's records are, applied by version: an upsert or a removal | `Applied`: `Added`, `Replaced`, `Removed` or `Ignored`, the status of a single node's write, with the entry's log id as the `lsn` |
| a blank entry | the position moves on | `NoOperation` |
| a membership change | the position moves on, and the membership as of it is remembered | `NoOperation` |

The answer is sent only after the catalog is published, so a search that starts
after a write was answered sees it, as on a single node. An entry no request
waits for, which is every entry on a follower, has no responder. Merges that
are too large to run between two entries go to a merge thread and the apply
thread holds entries back when there are too many segments, as on a single node.
openraft's first entry (the membership a group starts with) is at index 0, where a
single node's log starts at 1, so the `Applier` counts from 0 in this mode.
**An entry that cannot be applied** (a payload that does not decode, a store
error, a position that is not the next) stops the state machine for good: it and
every call after it return the error, which stops openraft, and the node reports
itself not ready. A node that skipped an entry would differ from the others, and
the check is the one that makes a log that lost an entry loud. The leader must
refuse a payload that does not decode before it appends it, since every node
would stop on it.

**Transient.** What was applied since the last checkpoint is in memory only; the
log holds it and is replayed after a restart. `applied_state` reports the position
and membership of the store's last checkpoint (both are in its manifest's metadata:
format 2 of the checkpoint metadata, which a node of its own log refuses to open),
and openraft applies the log from
there as the group tells it what is committed.

**A snapshot is a checkpoint.** openraft builds one when its policy says
(`SnapshotPolicy::LogsSinceLast`), when the node asks (`trigger().snapshot()`, for
a timer), and when a peer needs one. The builder makes the library's checkpoint
in three steps, the same ones a single node's checkpoint takes: a **freeze** on
the apply thread between two entries (the catalog and keys as of the last entry
applied, with that log id and the membership in the manifest), a **write** on a
thread of its own (lowest priority) while entries go on being applied, and a
**finish** on the apply thread, the rename of the manifest. A freeze begins when
the write buffer is small or no write has come for a second, or at once when a
peer is waiting. Then the checkpoint thread **pins** it: it hard-links the
store's files into `pins/<index>-<n>/`, the manifest last, and removes from the
store's directory the files the checkpoint made unneeded. The pin is the
snapshot's data (an `Arc<Pinned>`): a directory that stays as it is whatever the
store merges and saves next, for as long as a handle does, and the newest one is
what `get_current_snapshot` returns. One checkpoint is in flight at a time and a
request that comes during one gets its pin. A stop makes a last checkpoint, so the
next start has nothing to replay (a crash does not, and the log is replayed).
The log up to the snapshot is purged by openraft (`max_in_snapshot_log_to_keep`,
`purge_batch_size`); a node that keeps the log longer for the archive sets the
policy to purge nothing and purges itself.

**Out of band, and a small install.** The pin is what a peer copies (`replica::sync`
from the pin's directory into `StateMachine::receive_dir()` on the receiver's file
system: file by file, verified, resumable) while the sender goes on writing; openraft
is then given the copy (`Pinned::received`) and installs it:

1. its manifest must say what openraft says (log id and membership) and
   `verify::dir` must find it clean, or the snapshot is refused and the node is as
   it was;
2. its files are hard-linked into a new generation of the store directory
   (`live-<n>`), which is opened and its rows counted;
3. `LIVE` is replaced to name it (a crash before leaves the old store, a crash after
   the new one), and the apply thread swaps it in, publishes it, and the checkpoint
   thread removes the old directory.

Searches go on on the old catalog until the swap and finish on it after; no byte of
a checkpoint goes through openraft, whose snapshot data is a path. An install waits
for a checkpoint in flight. A node can also start from a copied checkpoint:
`StateMachine::seed(dir, checkpoint)` makes its directory and `LogStore::seed` its log.

```text
<dir>/LIVE            the number n of the store directory in use, replaced atomically
<dir>/live-<n>/       the store: a catalog directory, the one the apply thread writes
<dir>/pins/<i>-<m>/   pinned checkpoints, and copies received before they are installed
```

`pins` must be on the file system of the store, for hard links: a link the file
system refuses is an error, and nothing is copied instead. A start keeps the newest
whole pin and removes the others, and any `live-*` the `LIVE` file does not name.

**Seen from outside.** Events: `state_machine_opened` (`lsn`, `generation`,
`count_ms`), `checkpoint` (as a single node's), `pinned` (`lsn`, `pin_us`),
`snapshot_installed` (`verify_ms`, `link_ms`, `count_ms`, `total_ms`),
`snapshot_swapped` (`swap_us`), `merge`, and `checkpoint_failed`,
`write_failed`, `pin_failed` and `merge_failed` as errors. The state machine counts
what it does in the write path's metrics (operations by status, apply, merges,
checkpoint writes); a node that runs it serves them.

**Tests.** `cargo test --lib raft::machine_tests` holds them:

- three nodes in one process (a router in place of the network, `Link`) fed 600
  random operations by four concurrent clients (a pool of 40 keys, versions that
  are new, a little old and sometimes the same, one removal in eight, 1 to 40
  rows from an alphabet small enough that searches find several references), with
  a snapshot every 60 entries. They end with the same keys, versions, liveness,
  per-reference digests and results of 24 searches, read from the catalog of
  each node's apply path and from what it published to readers; the answers the
  clients were given are the ones a single apply of the leader's log gives, and
  so is the final state. The seed is printed (`HASHTALLY_SEED` repeats a run);
- a follower cut off while the others write past what they keep of the log is
  sent a checkpoint (copied out of band) and installs it; restarts (a stop, a
  crash, the leader) take up from the last checkpoint and the log; a learner that
  starts from a seeded checkpoint is brought up from the log alone;
- the state machine alone: the answers, the position and membership, a
  failure that stops it for good, a pin that stays as it was while the store
  moves on and is removed with its last handle, an install (and a restart after
  it), a snapshot that does not say what its manifest says or is damaged, seeding,
  a stop's last checkpoint, merges off the apply thread;
- openraft's suite (`Suite::test_all`, 46 cases) three times, over the log store
  and this state machine, which is built to let entries skip positions in this
  one test (the suite applies entries from wherever it likes, as no group does).

**Cost.** `cargo test --release --lib raft::machine_tests::costs -- --ignored
--nocapture` (`HASHTALLY_BENCH_DIR` names a directory; tmpfs here) applies the same
entries to the `Applier` as a single node's batch does it (apply each, publish once
in 64, merges run inline) and to the state machine, taking turns, median of 5
rounds (`HASHTALLY_BENCH_ROUNDS`; 7 by default):

| entries | `Applier` | state machine, 64 entries a call | state machine, 1 a call |
|---|---|---|---|
| 20,000 of 40 rows, default buffers (a few buffered per entry) | 0.8 µs | 1.6 µs | 19.7 µs |
| 20,000 of 40 rows, tiny buffers (a merge every few entries) | 20.7 µs | 23.5 µs | 39.9 µs |
| 600 of 4,150 rows, default buffers | 336 µs | 264 µs | 268 µs |

The overhead is the hop to the apply thread and back (about 20 µs a call, two
wake-ups) and under a microsecond an entry; at real sizes it is not seen, and the
state machine is faster because merges run beside the apply instead of in it. A
snapshot of 2,000 references of 4,150 rows (54 MiB): the first checkpoint, written
and pinned, 140 to 180 ms; the next, after one more entry, 0.4 to 4 ms (only what
changed is written, the rest is linked); the out-of-band copy 120 to 150 ms; the
install 230 to 290 ms: 80 ms to verify, 0.1 ms to link, about 100 ms to open and
106 ms to count the rows, on one thread (about 12 ns a posting here, 8.3 million).

### The peer port

A node started with the group's options is a member of a replicated group: it
runs openraft over the log store and the state machine above, listens on a
**peer port** for the other members, and dials them at the addresses of the
membership. A node without them is a single node exactly as before (no peer port,
no extra thread or counter, the same flags, answers and write path). Only Unix.

| Option | Default | |
|---|---|---|
| `--node-id` | required | this node's id: a number, the same for ever, one in the group |
| `--peer-listen` | required | the peer port's address |
| `--peer ID=ADDR` | required to bootstrap | a member and the address the others reach it at; once for each member, this node included, the same list on every node. A node that joins a group that is running takes none: it is added by the leader (see *Learners and membership changes*) |
| `--peer-ca`, `--peer-cert`, `--peer-key` | required | PEM files: the authority every node's certificate is signed by, this node's certificate chain and its key |
| `--peer-name` | `hashtally-peer` | the DNS name every node's certificate carries and a dialing node checks it for: one name for the group, so that an address can change without a new certificate |
| `--bootstrap` | off | with no log and no vote yet, initialize the group with the members above (so it needs `--peer`); harmless on every node (only one initialization takes) |
| `--heartbeat-ms` | 250 | how often a leader tells the others it leads |
| `--election-min-ms`, `--election-max-ms` | 750, 1500 | the window in which a leader is taken to have gone: the others take over in `max` (the leader's lease) plus a draw between the two, 2.25 to 3 s by default (see *Failover*) |
| `--peer-connect-ms` | 1000 | dialing a peer, handshake included |
| `--peer-timeout-ms` | 3000 | a peer silent this long while a request waits is given up on |
| `--peer-window`, `--peer-window-bytes` | 16, 16 MiB | append requests in flight to a peer, and their bytes (one request over) |
| `--copy-rate` | 268435456 | bytes a second a checkpoint is sent at; 0 for no limit |
| `--raft-log-keep` | 1000 | log entries kept behind a checkpoint for peers that are a little behind |
| `--raft-log-keep-ms` | 3600000 (an hour) | how long the log is kept behind a checkpoint: only what a checkpoint at least this old covers, less `--raft-log-keep` entries, is purged; 0 for no wait |

The options are in the configuration file as `node_id`, `peer_listen`, `peers` (a
list of `"ID=ADDR"`), `peer_ca`, `peer_cert`, `peer_key`, `peer_name`, `bootstrap`,
`heartbeat_ms`, `election_min_ms`, `election_max_ms`, `peer_connect_ms`,
`peer_timeout_ms`, `peer_window`, `peer_window_bytes`, `copy_rate`,
`raft_log_keep` and `raft_log_keep_ms`. They need `--store` and `--wal`; naming part of a group, or tuning
one that is not named, stops the node at start with the list of what is missing.
`--checkpoint-entries` and `--checkpoint-ms` are the snapshot policy (see
*Checkpoints and the log* below).

A group of three, certificates from one authority (the name is what `--peer-name`
checks, so it is in each certificate's subject alternative names, and a node both
serves and dials, so each certificate says so):

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 365 \
  -subj /CN=authority -keyout ca-key.pem -out ca.pem \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
printf 'subjectAltName=DNS:hashtally-peer\nextendedKeyUsage=serverAuth,clientAuth\n' > ext.cnf
for n in 1 2 3; do
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=node$n \
    -keyout node$n-key.pem -out node$n.csr
  openssl x509 -req -in node$n.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
    -days 365 -extfile ext.cnf -out node$n.pem
done
```

**Mutual TLS.** TLS 1.3 only, on rustls with ring (no OpenSSL, no aws-lc); AES-128-GCM
first and ChaCha20-Poly1305 after. Both ends present a certificate and both check
the other's against `--peer-ca`, whether they dial or accept, and a dialing node
checks the name above: a peer without a certificate of the group's authority, with
one of another's, or one for another name never gets to say a byte of the
protocol; a plain TCP or HTTP client is closed (a handshake that does not finish
in 5 s is closed too). The certificate files are read at start (the client port's are
read again when they change: see Security). Being signed by the authority is
what makes a peer a member as far as the transport goes; who the members are is
the membership's business.

**Frames.** Everything that passes is a frame: a kind (1 byte), 3 reserved bytes that
must be 0, and a length (4 bytes, little-endian), at most 64 MiB, then the body. A
reply's kind is the request's with 0x80 set; kind 0xFF is an error with a message,
after which the connection is closed. A frame's body is read into one buffer of the
size its header says, so a header past the limit costs no memory. The first frame
of a connection is a hello (protocol version, node id, what the connection is for);
the protocol version is the node's release (see [Upgrades](#upgrades)). A node refuses a
peer whose protocol is more than one from its own (the nodes of two releases are in a
group while it is upgraded), and, once its group is finalized, one below the group's level;
the refusal is an error frame that names the rule. Append requests and answers are
binary (the entries' payloads are written from the buffers they were read into and
read as slices of the frame's buffer, with no copy); votes, a leadership transfer
and a checkpoint's meta are JSON.

**Connections.** A connection is for one purpose, which the hello says, and is
used by one thing at a time, so a reply is the next frame back and nothing needs an
id: a **replication** connection per peer (appends, pipelined, and the votes of an
election between them), a **heartbeat** connection of its own, so that a heartbeat is
never held behind a request of megabytes, a **snapshot** connection for a
checkpoint, and, from a follower to the leader, a **forward** connection that carries
the writes of the follower's clients (the one kind that is shared, see below).
Connections persist: one that is whole and idle goes to the peer's pool
(up to 4) for the next link that needs one; one with a request unanswered or half
written, or one that failed, is closed, never reused; one that nobody used for a
minute is not trusted and is dialed anew (the accepting end closes after 5 minutes
of silence). TCP keep-alive (Linux: 10 s idle, 5 s apart, 3 probes) finds a peer that
vanished in about 25 s. Every voter keeps two connections idle to each other voter, tried
when nobody has used them for 20 s: an election is between nodes that have nothing else
open to each other, and to dial first (four round trips to the answer) would take most of the
750 ms a vote may take where a round trip is 200 ms. A vote that is not answered in 250 ms is
asked for again on another connection, three times in all. Each end reads and writes a connection in separate tasks, so
a request being written never stops its answers from being read. A node takes 64
connections at once.

**Appends.** openraft hands the network a stream of requests and wants the
answers in order. The transport writes a request as soon as openraft has made it
and reads the next from openraft only while fewer than `--peer-window` requests and
`--peer-window-bytes` are unanswered, so what a slow follower costs the leader is that
bound, not how far behind it is (openraft reads the log for a request when the
stream is asked for one). A follower hands the requests to openraft's own
pipeline, which answers each in order once it is on disk; on a conflict or a
higher vote it ends the stream and closes the connection, since the requests
behind are no longer to be answered. A peer silent for `--peer-timeout-ms` (or for
openraft's own deadline for the request, if that is longer) with requests in
flight is given up on, as an unreachable one, with openraft's backoff.

**Checkpoints.** A snapshot is a pinned directory (see the state machine above),
copied file by file over a snapshot connection, verified, and then handed to the
follower's openraft to install. One is received at a time. The sender sends an offer
(the meta, the manifest, and for each file its name, length and last 64 bytes); the
receiver answers with a plan, a byte for each file: have it or need it. A file is
had when a file of that name, length and tail is there in the receiver's directory
for this checkpoint, which only a file that arrived whole is (a file is written as
`<name>.part`, synced, then renamed). Then the sender sends the needed files in
pieces of 1 MiB, read ahead on the blocking pool and paced at `--copy-rate`, so a
copy does not take the disk or the CPU from searches and writes at its peak, and the
commit. The receiver writes the manifest last (temporary, synced, renamed), runs
`verify::dir` over the whole directory, and on any fault removes the faulty files and
the manifest and fails the copy (the sender's openraft tries again, and the plan
then asks only for what was removed); clean, it installs. The directory is
`pins/recv-<index>-<crc of the manifest>`: the same for a retry, so that a copy cut
short is found again; one whose name another whole copy has gets a number, and
other partial copies are removed when an offer comes. A start keeps the newest
partial copy and removes the others. File names are checked against the names a
catalog has (`seg-<8 hex>.afs`, `keys-<8 hex>.afk`), so a peer cannot name a path.
Resume is by files, not bytes: a file cut in the middle is sent again from its start.
The checkpoint's files are verified twice (by the receiver's copy and by the install);
the second pass is the state machine's own and is where the install spends 80 ms of a
54 MiB checkpoint (see its cost).

**Seen from outside.** Events: `peer_listening` (`addr`, `node`), `group_initialized`,
`peer_connection_failed` and `peer_connection_refused` as warnings,
`snapshot_sent` (`lsn`, `files`, `skipped`, `bytes`, `transfer_ms`, `ms`) on the sender and
`snapshot_received` (`lsn`, `skipped`, `copy_ms`, `ms`) on the receiver, and `snapshot_triggered`
(`applied`, `reason`: the clock) and `purge_requested` (`upto`) from the node's own task.
`/metrics` adds
`hashtally_peer_*_total` counters (connections dialed, dial failures, accepted;
appends sent and received and their bytes; checkpoints sent and installed, files and
bytes sent and received, files skipped, checkpoints that failed verification),
`hashtally_raft_*` gauges (leader, current leader, term, last log, committed, applied,
snapshot and purged positions, the voters and learners, the log position of the
membership in effect and whether a change of it is under way) and counters (leader
changes this node saw, checkpoints the clock asked for, purges asked for, membership
changes this node made as the leader), on the leader
`hashtally_raft_replication_matched_index{node,role}` and
`hashtally_raft_replication_lag{node,role}` (entries a member is behind; `role` is
`voter` or `learner`), and for writes through a follower
`hashtally_forwarded_writes_total` and `hashtally_forward_failures_total` (writes that did
not reach the leader or got no answer), the `hashtally_forward_seconds` histogram (a forwarded
write as the follower saw it: from the send to the leader's answer, so the leader's apply
and replication included) and, on the leader, `hashtally_forwards_received_total` and
`hashtally_forwards_refused_total` (forwarded writes that did not decode or were refused).
`/v1/admin/digests` reads the state machine's
catalog between two entries. A node not in a group has none of these.

**What a write does in a group.** `PUT`, `DELETE` and `POST /v1/refs:batch` are taken by
**every node**, and answered as the leader answers them: what each operation did and
its log position, the statuses and versions of a single node, an idempotent retry
(`ignored`) at a later position. On the leader they go to openraft's `client_write` (one
operation) or `client_write_many` (a batch: one log entry for each operation, in
order, and one round trip to the followers for all) and are answered when applied. On a
follower the node **forwards** the write to the leader and returns what the leader
answers (below). A node that knows no leader, or whose leader cannot be reached, answers
**503 with `Retry-After: 1`**, the way an election is told to a client; the same write
sent again goes through when a leader is known, and is `ignored` if the first had
landed. Searches are served by every node from the catalog its apply path publishes.

The routing is a read of openraft's server metrics (a watch channel; nothing is
asked of the raft core): a node that leads appends, a follower or learner whose
committed vote names another node forwards to it, and the others answer 503 at once
(an uninitialized group, or one that has lost its leader: a follower of a dead
leader goes on naming it until it has heard nothing from it for two of its longest
election timeouts, and its forwards fail as unreachable, which is also a 503; from then
on it knows no leader, and `/status` and `hashtally_raft_current_leader` say so). A leader that cannot take the write at the moment (it
is handing leadership over, or a quorum has not answered it for a lease, as in the first
second after an election) refuses it; when it names the leader to go to the node tries
that one, once, and any other refusal is a 503. `LogEntryDiscarded`
(the entry was cut off in a change of leader, so what became of it is not known) is a
503 too, not a failure: the client's retry settles it, and its version makes that safe.
A write that is refused for what it is, not for where it was sent, keeps its own
status: a body that does not decode is 400 and one past the limits 413, from the node
that got it and, if it got that far, from the leader that checked it again.

**Forwarding.** A follower sends the write over the peer port on a **forward** connection
(hello role 4, frame kind 9), and not by redirecting the client or proxying it over HTTP,
because the clients of a node reach that node's client port and may not reach the
leader's (a redirect would have to name an address the client cannot use), and a second
TLS handshake and HTTP parse for each write is what the peer connection already has paid
for. The connection is made when a write needs it, shared by every write in flight (each
carries an id, the answers come back in any order, so the writes of many clients are in
the leader's log together instead of waiting for the sync of the one before) and closed
when the node's leader changes, or the membership puts the leader at another address than
the one dialed (checked every 500 ms, on every failure, and for the connection each write
is about to use), or nothing is heard on it for `--peer-timeout-ms` while a write waits; every write waiting on a connection
that broke is answered 503 at once. After a dial that fails, writes to that leader are
refused for 250 ms without a dial. A write's frame is `id` and the body exactly as the
client sent it to `/v1/refs:batch` (a single `PUT` is a batch of one), held in the buffer it
was read into and written to the connection from it, with no copy; the reply is `id` and,
for each operation, a status and a log position, or a refusal. **The leader decodes the
batch again (`Batch::parse`, with its own limits) before it appends any of it**: an entry
that cannot be applied stops every node's state machine, so nothing the leader has not
decoded is ever appended, whether it came from a client or from a peer. The leader takes
up to 1,024 forwarded writes at a time (a task for each, the rest wait on the connection,
which is the follower's window) and never forwards: a node that is not the leader answers
that it is not and names who it thinks is.

**Reading your writes.** A write answers with its log position, and a search carrying that
position in `x-min-lsn` on any node waits until the node has applied it, so a client that
wrote through one node and searches through another (or the same: a follower applies
after the leader answers) finds its write. The apply path publishes the catalog and then
the position it reached to a watch (once per batch of entries, as it publishes the
catalog; not at all when a merge's result changes the catalog and not the position);
a search that finds its node behind waits on a clone of the receiver until the position
is at least its own or its deadline (the same `x-deadline-ms` and `--deadline-ms`)
passes, then goes to the search pool as any search does and reads the catalog it finds
there, which is at least as new. A search that names nothing, or a position the
node has applied, touches no more than it did: a header parse and a read of the watch.
A node waits for what its own log has applied, so a follower that was cut off or is
being sent a checkpoint answers 504 until it has caught up, and the client may go to
another node. A group node's position is that of the last operation applied (a blank
entry or a membership change does not move it: a write's position is always an
operation's).

**Batching.** One write is one log entry for each operation, because each operation has a
log position of its own that a client holds to its search (`x-min-lsn`) and because the
state machine applies the log entry by entry; a batch of small writes (`POST
/v1/refs:batch`) pays the round trip to the followers once for all its entries
(`client_write_many`). Putting several operations in one entry would save an entry header
(about 40 bytes; no CPU difference showed above the noise in a batch of 100 operations: 26.9
us an operation on the leader and 26 on the followers against 31 on a single node) and would
cost the operations a position each; the measurements below show where the time goes, which
is the three applies on the same cores and, for a write alone, the round trip, neither of
which an entry holding several operations changes.

**Checkpoints and the log.** A group's snapshot is a checkpoint (see the state machine). openraft asks for one after
`--checkpoint-entries` entries, and a clock asks for one **`--checkpoint-ms` (5 minutes)
after the newest** if anything was applied since, so that a node that gets few writes
still has a checkpoint to start from and to send a peer. The log is **not** purged by
openraft's own policy (`max_in_snapshot_log_to_keep` is set so that it purges nothing);
a task that wakes every 500 ms purges it, to the newest checkpoint that is at least
`--raft-log-keep-ms` (an hour) old, less `--raft-log-keep` entries (1,000), so that a
follower that is down for a while or a little behind finds what it needs in the log and
only one that is further behind is sent a checkpoint. A checkpoint is never purged past:
openraft purges only what a snapshot covers. With an archive (see [Log archive](#log-archive)) the
log is purged no further than the archive holds either: the task takes the lower of the two. The same task
counts leader changes and, on the leader, reports how far behind each follower is.

**Tests.** The wire (append requests and answers round-trip, cut or lying frames
are refused at every length, a frame past the limit is refused unread, the window
holds its numbers; a forwarded write and each kind of answer to it round-trip, and a
reply cut at any length, one that claims four billion operations, one with a status
that is none or an answer of no kind is refused), the TLS (a member connects; a
certificate of another authority, a node that trusts another authority, another name,
no certificate, plain TCP and a hello two protocols away are all refused and leave the
port as it was; each unusable file is named), the options (`cargo test --lib config`)
and, in `raft::net::tests`, groups of three nodes in one process over loopback TLS: they
elect, replicate 150 random operations from four clients and three of 4,150 rows and
end equal; a leader transfers leadership; a node that was stopped is sent a checkpoint
and installs it; a copy cut by a proxy after the first files is resumed with the files
that arrived (skipped on the sender's counter), with one of them damaged in its middle
(found by the checksums, sent again) and ends equal. For forwarding: a write through
each of the three nodes is answered the same (added, then ignored at a later position),
a batch through a follower gets its operations' statuses at consecutive positions, 100
concurrent writes through one follower each get a position of their own over one
connection, the counters are exact (103 sent, 105 received by the leader, none sent by
it); the leader appends nothing it cannot decode (an empty batch, one cut short, an
operation that is none, a removal with rows, an upsert with none, a tag with bytes
after it, more rows than the limit: refused as invalid, the last as too large, the
leader's last log position unchanged and the connection still good for a whole write;
a frame that is not a forward ends the connection, and so does a forward on a
replication connection); a node that knows no leader refuses at once and one whose
leader does not answer dials once, not for every write; and with the leader stopped while
a follower writes, every answer is one to try again (or the write's own), and the write
goes through when sent again, ignored if it had landed. The upkeep task's choice of what
to purge (to the newest checkpoint an hour old, less the entries kept) is tested with a
clock that is told the time. `cargo test --test group` starts `hashtally-server`
processes with certificates made by the test: three elect, every node takes writes (a
put, the same put again, a newer one, a removal and a batch through a follower; the
answers and positions are the leader's, and the counters say which node forwarded), 60
references (every fifth of 4,150 rows) are written to the leader and every node holds the
same digests and answers the same searches, a node that was killed while the leader
wrote past its log is sent a checkpoint and installs it (one installed, counted on the
leader and the node), the leader is killed and the other two elect and take writes while
the old leader comes back and catches up, and all three stop on SIGTERM (exit 0) and
start again; with two of three stopped the one left answers every write with 503
and a `retry-after` (first as the leader it cannot reach, then as a node that knows none),
and when they are back the same write goes through and, sent again, is ignored; a node
of one with a clock of 1.5 s and a log kept 12 s is checkpointed by the clock alone and
purges its log to the checkpoint less the 5 entries kept, not before 6 s have passed. For `x-min-lsn`, `cargo test --test write` holds a search that names a position the node has
applied (answered at once, not counted as a wait), one whose header is not a position (400),
one for a position the node does not reach (504 at its 200 ms deadline, saying where the node
was), one that waits and is woken by the write that gets the node there (and finds it), sixty
that wait together each for its own position and are each answered after its own write began
and not before (finding it), a restart (the node is where its log left it) and a node without a
log (0 is applied; 1 is a 400); and `cargo test --test group` writes through each of three
processes in turn, ninety times, and at once searches through each of the other two with the
position it was answered, finding the write every time (some of the 180 found their node behind
and waited; none timed out), and stops a follower's process (SIGSTOP) while the others take 40
references, puts a search for the last one in its socket, lets it go on, and has its answer after
it has applied them all (counted as a wait, not a timeout), and 504s for a position the group does
not reach on all three. A node without a group has no `group` in its status and no peer counters.

**Cost.** Laptop, 8 threads, shared and noisy (load average 5 to 7, the disk's
fsync swings between 1 and 60 ms from minute to minute), runs interleaved,
medians, [range] of 5 to 8 rounds:

| a node's own write path, tmpfs (no fsync), 8 clients | this build | before the peer port |
|---|---|---|
| CPU per 4,150-row write (user + system) | 2.18 ms [1.95 to 3.12] | 2.38 ms [1.81 to 3.17] |
| CPU per 40-row write | 161 us [145 to 211] | 170 us [129 to 200] |
| writes a second, 4,150 rows / 40 rows | 1128 / 21757 | 1064 / 19783 |
| search p50 / p99 (1,500 a second, 16 writes alongside) | 1.42 / 3.09 ms | 1.50 / 2.69 ms |

The differences are inside the noise in both directions; the log and the write path
are not touched (`wal_bench` and `raft_log_bench` ran the same).

| writes through the leader, tmpfs, one client at a time (60 a second of 4,150 rows; 300 a second of 40 rows) | single node | group of three |
|---|---|---|
| 4,150 rows: p50 / p90 / p99 | 1.94 / 2.61 / 74 ms | 2.38 / 3.58 / 94 ms |
| 40 rows: p50 / p90 / p99 | 1.43 / 2.04 / 2.98 ms | 1.63 / 2.38 / 3.56 ms |

Replication costs 0.2 to 0.45 ms at the median over loopback and TLS (a hop to
each follower and its answer) on top of an apply that is done three times. With the
disk: when its fsync was 1 ms, a single node's write of 4,150 rows had a p50 of
3.1 ms and the group's 4.2 ms (a follower's sync after the leader's own); at the
disk's other moods both swung between 3 and 65 ms from one run to the next, which
says nothing about either.

Saturated (8 clients as fast as the node answers, tmpfs), one machine runs the
load generator and all three nodes: 578 writes of 4,150 rows a second against 1546
for one node, 4,988 of 40 rows against 20,433. That is the three applies on the
same eight cores, not the transport: in the clean round each node spent 1.9 ms of
CPU on a write of 4,150 rows (the leader 5 % more), against 2.2 ms for a single
node, and 245 us (leader) and 170 us (followers) on one of 40 rows. A group on
three machines applies in parallel. The leader sends 37.7 MB/s of rows to each
follower at 1,135 writes a second of 4,150 rows. One write is one log entry,
so small writes pay a round trip each; batches (`POST /v1/refs:batch`) pay it once.

**Writes through a follower.** Tmpfs, one client at a time (closed loop, medians of 4 to
5 interleaved rounds of 6 s), the node the client talks to named:

| writes | single node | group, through the leader | group, through a follower |
|---|---|---|---|
| 40 rows: p50 / mean | 0.05 / 0.05 ms | 0.17 / 0.21 ms | 0.20 / 0.23 ms |
| 4,150 rows: p50 / mean | 0.32 / 0.71 ms | 0.80 / 1.65 ms | 0.87 / 1.69 ms |
| 40 rows, 16 clients: writes a second | 42,400 | 18,000 | 15,100 |
| CPU per write, 16 clients: the leader / the followers (through a follower: the leader / the follower written to / the other) | 83 us (the one) | 133 / 74 / 75 us | 147 / 133 / 89 us |

Forwarding adds one hop on loopback and TLS to what the leader does: 30 to 70 us at the
median (a frame each way, a task and a wake-up on each side). At saturation the follower
that takes the clients' writes spends 133 us of CPU on each (HTTP, the batch, the forward
and the answer, where the leader spends 133 on the write, the replication and the apply,
and a follower that is only replicated to 74), and the leader 147 instead of 133 (the
forwarded frame and its answer, the task it runs on); the other follower's 89 us is the
smaller appends it gets at the lower rate. The rate through a follower is 84 % of the
leader's here, on the same eight cores that run the load generator and the three nodes.
A write through a follower of 4,150 rows reads its body once on the follower and once on
the leader, with no copy in between. The same runs on the build before forwarding (through
the leader, which is all it could do): 0.17 ms and 0.16 to 0.17 ms for 40 rows, 0.81 and 0.80
ms for 4,150, 131 / 74 / 74 us at saturation; at one client the later build's rate was 3 %
lower in the rounds after the first (4,630 against 4,790 writes a second, p50 equal), at 16
clients and at 4,150 rows it was the same (CPU per write of the three nodes: 129 to 133
against 131 to 133 us in four rounds each, and 3,413 against 3,379 us), and the single node's
CPU (83 against 82 us) and rate (42,400 against 41,700) are the same to the percent. The 3 %
at one client is inside what moving the code around moves (the followers, which this change
does not touch on the path of a write, show it too). With the disk (fsync as it was in a
good mood, 330 writes a second at one client, 4,150 rows) the leader's p50 was 2.36 ms
before and 2.38 ms after, and a follower's 2.48 ms; the disk's other mood (16 to 25 writes a
second, p50 35 to 55 ms) came and went from one run to the next whichever build ran, which
says nothing about either.

**`x-min-lsn`.** Same machine and manner (tmpfs, interleaved rounds, medians; the build before this
one, this one without the header and this one with it):

| | before | this build | with `x-min-lsn` |
|---|---|---|---|
| single node, 16 clients, 40-row writes: writes a second / CPU per write (8 rounds) | 41,560 / 82.1 us | 41,400 / 82.6 us | |
| single node, 1 client: writes a second (5 rounds, thermal drift 21,000 to 13,000) | 14,170 | 15,650 | |
| group leader, 16 clients: writes a second / CPU per write on the leader | 15,370 / 154 us | 16,090 / 145 us | |
| single node, 1,000 searches a second beside 100 writes of 300 rows: p50 / p99 as the client sees them | 1.46 / 2.12 ms | 1.46 / 2.13 ms | 1.49 / 2.12 ms |
| the same, the node's own mean time from arrival to answer (6 rounds; noise 10 us) | 93.8 us | 89.3 us | 84.5 us |
| group, 500 searches a second on a follower beside 100 writes a second on the leader: p50 / p99 | 1.64 / 3.40 ms | 1.63 / 2.95 ms | 1.51 / 3.01 ms |

The publish tells the watch once for each batch of entries, which is a lock and an atomic
(the write path's figures above move by less than their rounds do), and a search without the
header does not touch it. With the header on a node that has applied the position (every search
of the single node: the answer to a write is sent after the catalog is published) the cost is a parse
and a read: nothing the node's own mean shows. On the follower, 0 to 15 of 4,000 searches (median 4)
found it behind the write and waited, with writes at 100 a second, and 8, 12 and 52 with 1,000
a second: the waits were between 0.2 and 10 ms except in one round, when the follower's disk
stalled for 100 ms (the 52, mean 32 ms, p99.9 75 ms for these searches): the search waited
for the stall where one without the header would have answered a catalog without the write.

A checkpoint (`--copy-rate 0` unless said; the sender goes on writing meanwhile):
687 MB in 16 files at the default 256 MiB/s limit: 2.56 s to send (268 MB/s, the
limit), 3.2 s until the receiver had verified it, 6.9 s until installed (621 ms
to verify again, 1.6 s to count rows, in the state machine's own install). 277 MB in
7 files unlimited, disk in a good mood: 0.47 s to send (590 MB/s, into the page
cache and the socket), 0.81 s until verified on the receiver (340 MB/s, with the
fsync of every file), 2.96 s installed. In a bad mood of the disk the receiver's
fsyncs dominate: 81 to 93 MB took 30 to 45 s. The copy resumed after a cut sends
only the files that did not arrive (tested; the cost is the offer's few hundred
bytes a file).

### Learners and membership changes

A node joins a group that is running as a **learner**: it receives the log and takes no
part in an election or a quorum, so a node that is far behind, or never comes, costs the
group nothing. It is **promoted** to a voter once it has caught up, and a node that leaves
is **removed**. These are the changes of the membership; they are made **one at a time**
and **only by the leader**, through the admin routes below. A node that replaces another
starts from a checkpoint that was copied to its volume by any means (`hashtally-server
seed`), so that the group sends it nothing but the log after that checkpoint: no snapshot
crosses the peer port.

**`hashtally-server seed`** makes the directories of a node that starts from a checkpoint:

```bash
hashtally-server seed --checkpoint DIR --store DIR --wal DIR --node-id N [--vote-term T]
```

`--checkpoint` is a checkpoint of a node of the group, copied to this node's volume: the
newest directory of another node's `<store>/pins/` (`<index>-<n>`, the one with the
highest index), whole. A pin is a directory of files that never change, so `cp -r`,
`rsync`, a volume snapshot or an object store all make a copy; a node removes a pin when a
newer one replaces it, so a copy that finds it gone is made again. The command verifies the
checkpoint (the checksums of its files, and that its manifest records a log position and
the membership of the group that wrote it), makes `--store` from it with **hard links**
(nothing is copied: the checkpoint and `--store` are on one file system, and the copy may be
removed afterwards) and `--wal` as an empty log purged up to the checkpoint's position, so
that the first entry the node asks for is the one after it. It prints one line of JSON
(`seeded`: `node`, `term`, `index`, `vote_term`, `files`, `bytes`, `us`) and exits 0; it
exits 1 with the reason when it refuses and 2 for a command line it cannot read. It refuses
a `--store` or `--wal` that exists, a checkpoint that is damaged, one that records no log
position or no membership (a node that is in no group), and a `--node-id` that is a voter of
the membership the checkpoint records: that node would stand for election with a log that
stops at the checkpoint, a voter that has lost its vote. A node joins under a new id, or
under the id of a node that was removed before the checkpoint was taken. Where it fails
part-way, the directories it made are removed.

**Joining.** Seed the node, start it with its usual group options and **no `--bootstrap`
and no `--peer`** (`--peer` is for the members a group is initialized with: this node's
membership is the checkpoint's, and then the leader's), and tell the leader:

```bash
rsync -a node2:/data/catalog/pins/NEWEST/ /data/incoming/
hashtally-server seed --checkpoint /data/incoming --store /data/catalog --wal /data/wal --node-id 4
hashtally-server --store /data/catalog --wal /data/wal --node-id 4 --peer-listen 0.0.0.0:7000 \
    --peer-ca ca.pem --peer-cert node4.pem --peer-key node4-key.pem
admin() { curl -sS --cacert client-ca.pem -H "authorization: Bearer $ADMIN_TOKEN" "$@"; }
admin -X PUT    https://leader:8080/v1/admin/members/4 -d '{"addr":"d:7000"}'   # a learner
admin           https://leader:8080/v1/admin/members                            # until its lag is small
admin -X POST   https://leader:8080/v1/admin/members/4/promote                  # a voter
admin -X DELETE https://leader:8080/v1/admin/members/3                          # the node it replaced
```

The node starts as a `learner` with no leader (`/status`), answers searches from the
checkpoint's catalog, and when the leader adds it takes up from the log: the leader keeps
its log an hour past a checkpoint (`--raft-log-keep-ms`), so a checkpoint that is newer
than that is one the log reaches. A node whose checkpoint is older than the log is sent a
checkpoint, as any node that fell behind is.

**The admin routes** ([`openapi.json`](openapi.json) has them whole):

| Route | What | Answers |
|---|---|---|
| `GET /v1/admin/members` | the membership as this node knows it: `node`, `leader`, `log_index`, `settled`, and for each member `id`, `addr`, `role` (`voter`, `learner`) and, on the leader, `matched` and `lag` | 200; 409 `no_group`; 503 |
| `PUT /v1/admin/members/{id}` `{"addr": "host:port"}` | add the node as a learner at that address, or, if it is a member, set its address (the way to tell a member that moved) | 200; 400; 409; 413; 421; 503; 504 |
| `POST /v1/admin/members/{id}/promote?max_lag=N` | a learner becomes a voter if the leader's log says it is within `N` entries (1,000 without it); a learner the leader has heard nothing from is not within any | 200; 400; 404; 409; 421; 503; 504 |
| `DELETE /v1/admin/members/{id}` | take the node out, voter or learner; the leader hands leadership off first (421 `leadership_handed_off`), and a voter is kept if the others would have no reachable majority | 200; 400; 409; 421; 503; 504 |
| `POST /v1/admin/transfer-leader?to=ID` | hand leadership to a voter (the nearest one that answers without `to`); answered when it leads | 200; 400; 404; 409; 421; 503; 504 |
| `POST /v1/admin/checkpoint` | make this node's checkpoint if none covers what it has applied | 200; 409; 503; 504 |
| `POST /v1/admin/finalize` | after an upgrade, once every member runs this release: write the finalize entry, from which every node writes this release's formats (see [Upgrades](#upgrades)); it names a member that does not run it (409 `not_all_current`) | 200; 409; 421; 500; 503; 504 |

A change answers when it is **committed**, with `changed` and the membership as the node then
has it. Each is **idempotent**: what it asks for may be so already (a node at the address, a
voter promoted again, a node that is not a member removed), and that is a 200 with
`changed: false`, so a request that timed out is sent again as it was. The body of an error is
the `{"error"}` of every path and a `reason` that a program can tell apart:

| Status | `reason` | When |
|---|---|---|
| 400 | | the id is not a whole number, the body is not `{"addr": "host:port"}` and nothing else, or a parameter is not an integer from 0 |
| 404 | `not_a_member` | promote a node that is none: add it first |
| 409 | `no_group` | the node is not a member of a group |
| 409 | `change_in_progress` | another change is under way (below) |
| 409 | `joint` | the membership is a joint one, which these routes never make: a change made by other means was cut short |
| 409 | `not_caught_up` | the learner is more than `max_lag` entries behind (`lag`, and `max_lag`; no `lag` when the leader has heard nothing of it) |
| 409 | `last_voter` | removing it would leave no voter |
| 409 | `quorum_unreachable` | the voters that would remain do not answer by a majority (`reachable`, `needed`) |
| 409 | `not_a_voter`, `unreachable`, `no_successor` | a hand-off: the node is a learner; it has not answered the leader within an election timeout; no other voter can take over |
| 409 | `address_taken` | another member is at that address |
| 413 | | the body is over 4,096 bytes |
| 421 | `not_leader` | this node is not the leader: `leader` names the one it knows. The node does not forward the change; the leader's client address is not something the membership holds, and any node says who leads |
| 421 | `leadership_handed_off` | the leader was asked to remove itself and has handed leadership to `leader`: send the `DELETE` there |
| 503 | `no_leader`, `leader_not_ready`, `leader_changed`, `stopping` | no leader is known; the leader was elected a moment ago and has committed nothing of its own; leadership moved as the change was made and whether it landed is not known (look, and send it again); the node is stopping. `Retry-After: 1`. Also 503 for a node that is not ready |
| 504 | `not_committed` | the change is in the log and a quorum has not answered it within 30 s: it takes effect when one does, and until then no other is made |
| 504 | `not_transferred`, `checkpoint_pending` | the voter did not lead within two election timeouts of this node; the checkpoint is not finished in ten minutes. Both go on or can be sent again |

**Admin role.** These are admin routes, as `/v1/admin/digests` is: these routes, `GET`
included, take a token of the `admin` role (401 and 403 as for any route; `/status` stays open).
The `membership_changed` event names the change, the node, the log position and the role
(`admin`), never an address or anything a request carried.

**One change at a time.** A second change is refused (409 `change_in_progress`), not queued
behind the first, when any of these says one is under way: another request is being served
by this node (a lock tried and never waited for), the membership entry in effect is not
committed (the leader's own change, or one its predecessor left in the log: `settled` is
false in `GET /v1/admin/members` and `changing` in `/status`), or openraft says so itself.
The change is made only if the membership is still the one the request looked at
(`Precondition::LastMembershipLogId`), so a change that slipped in cannot be overwritten. A
leader elected a moment ago has committed nothing of its own and is not settled either (503
`leader_not_ready`: send it again). A change a quorum does not answer waits for it and is
answered 504; the entry is in the log, so the next change is refused until a quorum is back
and commits it, and asked again then it is a `changed: false`.

**Removing.** Each change moves one voter, so openraft writes the new membership as a single
entry and no joint configuration is made (and every old quorum meets every new one). The
leader may be removed: it hands leadership to the most caught-up voter that answers first (421
`leadership_handed_off`, and the request is sent to the new leader), and a voter is removed only
if a reachable majority of the voters that remain would be left (409 `quorum_unreachable`; see
*Failover, leadership transfer and a failing disk*). Promote a replacement first and remove the
node when the replacement votes (a group of three that replaces a node goes through four voters,
which tolerate one failure as three do, and loses none while it is done). A node is seeded under
the id of one that was removed only from a checkpoint taken after the removal.

**What a node says.** `/status` adds, in `group`, `membership` (the log position of the
entry that holds the membership in effect), `changing`, and on the leader `replication`
(for each other member: `node`, `role`, `matched` and `lag`). `/metrics` adds
`hashtally_raft_voters`, `hashtally_raft_learners`, `hashtally_raft_membership_index`,
`hashtally_raft_membership_changing`, `hashtally_raft_membership_changes_total`, and the
replication gauges (`hashtally_raft_replication_matched_index` and `..._lag`) carry the
member's `role`: a learner that is catching up shows as `{node="4",role="learner"}`, and one
that never comes as a lag that does not fall (a learner the leader has heard nothing of has a
null `matched` in `/status`, and in the metrics 0 and the whole log as its lag).

**An address that moves.** A follower's connection to the leader is to an address, not to a
node id: when `PUT /v1/admin/members/{id}` gives the leader another address, the follower
drops the connection (the 500 ms task, and each write that is about to use it, compare the
address it dialed with the membership's) and dials the new one, and the 250 ms in which a leader
that could not be dialed is not tried again holds for that address only. The per-write cost is
one read of the membership that openraft publishes (see the cost below).

**A restored group.** `seed --vote-term T` is the other use of the command: every node of a
group restored from the archive is seeded from the same checkpoint, with a vote in term `T`
(`T` must be above every term of the log it holds, the checkpoint's own included, and the
command refuses a lower one), and the nodes, voters of the checkpoint's membership included,
start together and elect in a term above it. Without the vote openraft elects a leader whose
term is below the terms of the entries behind it and panics replicating (the archive restore
itself is the archive change's).

**Tests.** `cargo test --lib config`: a node that joins takes no `--peer`, one that bootstraps
needs them. In `raft::net::tests` (three nodes over loopback TLS and spares): a follower whose
leader the membership moves to a proxy dials the proxy for its next write and, moved back,
lets go of it and dials the leader again (and a connection to an address that is held is not
dialed again); a node is added as a learner (refused by a follower, naming the leader; asked
again it is added already), catches up from the log with no snapshot sent, is refused an
address that is another member's, promoted only when within the lag (a learner at an address
nothing listens at is not: `lag` none), promoted and asked again, a voter removed and the
group takes writes, the leader removed and the others elect and are settled; two changes at
once (one is made, the other refused), a change that cannot commit with both followers stopped
(timed out, the next refused, the one in the log landing when they are back and asked again
a no-op), the last voter that stays, a joint membership written by hand that no change is added
to. The state machine's test of a learner seeded from a checkpoint (in process, no snapshot
sent) is as it was. `cargo test --test group` starts processes with certificates made by the
test: **a node replaced from nothing** (a node is killed and its directory deleted; the group goes
on writing past a checkpoint; another node's newest pin is copied to the new node's volume, `seed`
is run, the node starts as a learner with no leader, a follower refuses to add it (421 naming the
leader), the leader adds it, it takes the log after the checkpoint, the leader's lag for it is 0,
a write through it is forwarded and a search that names the write's position finds it there; it is
promoted, the lost node is removed, each asked again is unchanged; the leader is killed and the
other two elect and take writes; **`hashtally_peer_snapshots_sent_total` is 0 on every node, and
`snapshots_installed`, `snapshot_files_received` and `snapshot_files_sent` 0**, digests equal,
searches equal); the admin routes' answers (the four routes on every node, the 400s and the 413,
the 404, the 409s of an address that is taken, a learner that is not caught up and a last voter,
and a follower's 421 for each; a change that cannot commit with both followers stopped by
SIGSTOP is in the log, a second is refused at once, the answer of the first comes when they
continue, and `changing` is true and then false); a group restored from one checkpoint (all
three directories deleted, seeded with a vote term, the first seed without it refused for a
voter's id and the second for a term not above, the nodes start in the term of the vote, elect in
one above it, hold what the group held and take writes); and the seed command's refusals (a voter's
id, a directory that exists, a damaged file, a node's store that is in no group, the command line),
none leaving anything behind. `cargo test --test openapi` has a node of a group of one for the
membership routes, a probe for a JSON request body (the example is taken, with only its required
members taken, a member the document lacks, one missing, `nope`, an array and an empty body
refused) and drifts of the new paths; the examples of the answers it cannot provoke (421, 504,
500) are held to the `Error` schema.

**Cost.** Interleaved A/B, medians [range] of 8 rounds, tmpfs (no fsync), a catalog of 300
references of 4,150 rows (4 to 6 MB of checkpoint), release build, the laptop idle (load average
0.5). `cargo test --release --test group -- --ignored --nocapture learner_join_cost` runs it
(`JOIN_REFS`, `JOIN_TAIL`, `JOIN_ROUNDS`, `JOIN_WINDOW`):

| a node joins from a checkpoint copy | |
|---|---|
| the checkpoint copied out of band (`cp`, on one file system) | 2 to 4 ms |
| `seed` (5 or 6 files, 4 to 6 MB, hard-linked and verified) | 11 to 23 ms |
| start to listening | 9 to 12 ms |
| catch-up from the log, 604 to 845 entries (20 to 28 MB) written past the checkpoint | 50 to 60 ms: 11,200 to 15,800 entries a second, 540 to 700 MB/s on the peer port |
| snapshots sent or installed | 0 |

On the disk (2,000 references, 27 to 45 MB of checkpoint, 3,000 entries (100 MB) past it, 6 rounds) the
seed took 26 to 106 ms (a read of every file once, at 0.4 to 1.3 GB/s from the page cache; 180 ms,
0.15 GB/s, for the first, with the files out of it), the start 31 to 107 ms, and the catch-up 0.16 to
0.21 s in three rounds (15,000 to 19,000 entries a second) and 12, 20 and 25 s in the others (130 to
270 a second: the learner syncs its log for every request it takes, and the disk was in its slow
mood, which also took 8 to 129 s for the 3,000 writes of a round that had no learner in the group).
A node that is sent the checkpoint instead pays the transfer and the install above (6.9 s for 687 MB).

The group does not notice the learner. 40 writes a second of 4,150 rows and 200 searches a second
(600 rows) to the leader, in 6 s windows, one with no learner in the group and one that begins as the
learner is added and catches up (50 ms of the 6 s; the rest is the learner, a fourth node, being sent
every write), the two interleaved and their order alternating:

| | no learner | learner joins |
|---|---|---|
| writes (240 a window): p50 | 1.06 [0.90 to 1.11] ms | 1.07 [1.03 to 1.09] ms |
| writes: p99 | 1.48 [1.39 to 1.54] ms | 1.48 [1.39 to 1.78] ms |
| searches (about 1,200 a window): p50 | 5.05 [4.62 to 5.11] ms | 5.05 [4.91 to 5.39] ms |
| searches: p99 | 5.67 [5.61 to 6.64] ms | 5.68 [5.63 to 6.63] ms |

The medians are equal and the ranges overlap. The write path, the log and the append path of the
leader are untouched, and a single node has none of this. What a write through a follower pays for the
check of the leader's address (`is_at`, in `raft::net::tests`, `what_the_address_check_costs...`) is
15 ns (7 rounds of 20 million calls: 15.1 to 18.7 ns; 13.4 ns for reading the leader's id off the same
watch), against the 30 to 70 us of the forwarded hop: 0.03 %.


### Failover, leadership transfer and a failing disk

**How long a takeover takes.** A follower that has heard from a leader refuses to vote for
another candidate until the leader's lease has run out, and the lease is `--election-max-ms`
(openraft sets it so); it then waits a time drawn between `--election-min-ms` and
`--election-max-ms` before it stands for election, and an election that two nodes start
together is decided at once by the higher node id. So the others take over from a leader that
has gone in `election_max` plus a draw from `[min, max)`: **2.25 to 3 s** with the defaults
(heartbeat 250 ms, election 750 to 1,500 ms), where the earlier 1.5 to 3 s election took 4.5 to
6 s, and 10 s now and then. The pair is the window in which a leader is taken to have gone, and
smaller is faster and falser: a leader that stalls for longer than `election_max` (a disk that
syncs in seconds, a node that is paused) is replaced, which costs the group a takeover and the
clients a retry but no write. `--election-min-ms 500 --election-max-ms 1000` takes over in about
1.9 s and is the setting for a group on a network and disks that do not stall. The node
refuses to start with a heartbeat that is not under the minimum or a minimum that is not under the
maximum; keep the minimum at three heartbeats or more, as a shorter one stands for election
against a leader that is a few late heartbeats away.

**A follower that comes back.** A follower that was cut off or paused for longer than that
finds its lease on the leader run out. It asks the others whether it could win before it stands
(raft's pre-vote), and while they hear the leader they say no, so it follows on in the same term.
Before the node did so it stood at once, in a higher term, and deposed a leader that was well.
Measured with three release processes on a laptop, 50 writes a second to the leader and a
follower paused for 6 s, three rounds each: 42 to 70 of 1,000 writes were refused and the term rose
by two without the question, none was refused and the term stayed with it. A node that has lost the
majority does not stand either: it says that it knows no leader once it has heard nothing from the
last one for two `--election-max-ms`, and answers writes with 503.

**Stopping the leader.** A leader told to stop (SIGTERM) ends the requests in flight, ships what is
left of its log to the archive, and hands leadership over as the route below does before it goes, so
that the others do not wait out its lease. It gives up after `--election-max-ms` when no voter can take
over (`leadership_not_transferred`), and stops all the same. Measured as above with the writes sent
through a follower, three rounds each: 115 to 139 of 750 writes were refused (2.3 to 2.8 s) when
the leader just stopped; none is now, and the slowest write took 9 to 127 ms. Each hand-off is a new
term, so a group stopped one node after another ends in a higher one than it ran in: `seed` refuses a
`--vote-term` that is too low, and `restore` works it out.

The group test `failover_takeover` (`cargo test --test group -- --ignored --nocapture
failover_takeover`; `TAKEOVER_MODE=kill|pause`, `TAKEOVER_ROUNDS`, `TAKEOVER_HEARTBEAT`,
`TAKEOVER_MIN`, `TAKEOVER_MAX`) kills (SIGKILL) or pauses (SIGSTOP) the leader of three
processes on one machine while a client writes through a follower, and measures the time to a new
leader and to the first write the group answers 200 (a 503 is sent again at once). A debug build,
a laptop doing other work, a 250 ms heartbeat:

| Election | Leader | Rounds | A node leads: min, median, p90, max | A write lands: median, max |
|---|---|---|---|---|
| 1,500 to 3,000 ms | killed | 8 | 4.98 s, 5.91 s, 10.3 s, 10.7 s | 6.2 s |
| **750 to 1,500 ms** | killed | 14 | 2.23 s, 2.53 s, 2.68 s, 2.85 s | 2.54 s, 2.84 s |
| 750 to 1,500 ms | paused | 14 | 2.32 s, 2.72 s, 2.85 s, 2.91 s | 2.76 s, 2.99 s |
| 500 to 1,000 ms | killed | 14 | 1.56 s, 1.91 s, 2.00 s, 2.10 s | 2.02 s |

A first run of the paused leader, before a write that waits for a leader that has hung was let go
when the node learns another leads, had every write wait out the peer timeout (a dial that takes
the connect timeout, 1 s, and a connection that has stopped answering, 3 s): the median write
landed at 3.5 s and one round at 6.8 s. It is now released at once (`Writes::write` looks again at
the route when the leader it forwarded to is not the leader any more, twice at most), and lands
within 50 to 100 ms of the election. The outliers (5 to 14 s) of some runs came from a machine that was
busy with other work: a survivor's raft core was seen answering a vote 0.5 to 2 s late, behind an
fsync that took 38 ms at the median. The settings that were measured are the ones a group's own
network fault test runs with (250 ms, 750 to 1,500 ms).

**Handing leadership over.** `POST /v1/admin/transfer-leader?to=ID` (an admin route, sent to the
leader, 421 from any other node naming it) moves leadership to the voter `ID`, or, without `to`,
to the voter that answers the leader and is nearest its log. The old leader refuses writes at
once (the nodes that take them send them to whoever leads next), the voter stands for election
without waiting for a lease, and the route answers when it leads **and** has committed an entry of
its own term, `changed: true`. It follows the conventions of the membership routes: **idempotent**
(the voter leads already: 200 `changed: false`, from any node, so a request that timed out is
sent again as it was), one change at a time (409 `change_in_progress` while a membership change or
another hand-off is under way), and `409` `not_a_voter`, `unreachable` (no heartbeat answer
within an election timeout), `not_caught_up` (more than 1,000 entries behind) or `no_successor`
when it cannot be done, with nothing changed (a refusal that rests on a heartbeat is given after the
node has waited `--election-min-ms` for one: a leader elected a moment ago has heard none yet);
`404 not_a_member`; and `504 not_transferred` when the
voter did not lead within two election timeouts of the node's own (send it again: openraft's
request is idempotent, and the node asks it again every 20 ms for the first `--election-min-ms`,
because a request that arrives while the voter's log is a step behind the leader's is ignored).
`hashtally_raft_leader_transfers_total` counts the hand-offs this node made, and the
`leadership_transferred` event names the voter and how long it took. Measured with three
processes, three clients writing through the three nodes as fast as they can (a refused write is
sent again after 2 ms) and the leader handing leadership over and back 12 times, debug build, the
laptop at rest: the route answers after a median 39 ms (min 26, p90 51, max 349), and **no write is
answered for a median 25 ms (p90 29, max 316) from the moment of the request**, as the longest
quiet between answers across all three clients, 30 ms (p90 54, max 333) for the worst-off client.
`transfer_leader_write_gap` is the test (`TRANSFER_ROUNDS`). The in-process test counts every
acknowledged write of a load that runs through it and asserts that all are held after it.

**Removing the leader.** `DELETE /v1/admin/members/{id}` of the leader hands leadership to the
most caught-up voter that answers, as above, and answers **421 `leadership_handed_off`** naming
the new leader (`leader`), nothing yet removed: send the `DELETE` there. A voter is removed only if
the voters that remain have a **reachable majority** (the leader itself, and each of the others
that answered a heartbeat within an election timeout, count; learners are not asked): otherwise
409 `quorum_unreachable`, with `reachable` and `needed`, and the membership as it was. With no voter
to hand leadership to (409 `no_successor`) the leader is not removed either.

**Admin calls sent to a follower** keep the 421 that names the leader; they are not forwarded.
The membership holds the peer addresses, not the client addresses, so a follower could name the
leader's peer port and not where a client reaches it; and a forwarded change would need a message
of its own over the peer port and a timeout of its own (a change waits up to 30 s, a peer request
3 s), and an admin tool that is told who leads and resends costs one round trip. Every admin route
is idempotent, so the resend is safe. A client library or script follows `leader` in the 421.

**A disk that fails to sync.** A write that the log's `fdatasync` fails is never answered. The
log stops the group's node: openraft's core ends with the failure, and the node says it once as
the `node_failed` error event (with the cause) and in `failure` in `/status` and
`hashtally_raft_failed 1`; **`/readyz` is 503** (searches and writes answer 503 as for
a node that is not ready; `/healthz` stays 200, because the process is up), the other nodes stop
hearing it and elect a leader after the takeover window above if it led, and **restarting the node**
(it replays what is durable and rejoins) is what clears it. The node steps down by dying, not by a
vote: a leader that cannot write its log is not one a quorum is kept waiting for. The in-process
test (`a_leader_whose_sync_fails_is_never_acknowledged_...`) fails the sync of a leader under load
and checks that no write is answered 200 that the others do not hold, and that they elect.

**A disk that fills.** `--disk-full-pct` (config file `disk_full_pct`; default **95**; 0 turns it
off; at most 100) is a line on the percent of each of the node's two filesystems (`--store`, `--wal`)
that is used (as `df` says: used over used plus what a user can still write). A node that leads (or
a single node) that has a filesystem at the line **refuses writes with 503 `Retry-After: 30`** and
says why (`the disk is 96 percent full, at the line of 95 (--disk-full-pct): writes are refused until
space is freed`), through every node of a group (a follower's forward is refused by the leader's
answer, kind 6 on the forward connection, which a node of the earlier build cannot decode: upgrade a
group's nodes one at a time and expect a 503 from an old follower until they have all been). The
nodes **go on** serving searches, replicating, taking checkpoints and purging the log, which is how
space is freed; a follower at the line keeps appending what the leader sends and fails its log,
through the path above, if the disk is really full. The line is sampled once a second; it is lifted
when every filesystem is 2 points under it (so a node that sits at the line does not flap), and
the `disk_full` (warn) and `disk_free` (info) events name the path and the percent.
`hashtally_disk_total_bytes`, `..._free_bytes` and `..._used_ratio` (each with the `path` label:
`store`, `wal`) are the gauges the 80% alert is made from; `hashtally_disk_full` is 1 while the node
refuses writes and `hashtally_disk_writes_refused_total` counts them. The cost of the check on a write
is one relaxed load of a flag, and a write through a follower pays 62 ns for being
let go when its leader is replaced (a clone of the watch that carries the node's
state, a future that waits on it, a `select`: 60.0 to 62.0 ns over 7 rounds of 5 million
calls, against the 30 to 70 us of the hop it is added to: 0.1 %;
`what_letting_a_forwarded_write_go_costs`). Writes and searches, a build without
the change against one with it, on a laptop and one client on a kept connection
(`write_and_search_latency`, `GROUP_SERVER` names the binary, 1,000 requests of each
kind, the two builds alternating over 5 pairs of runs, release builds, medians of
the five p50s, with the range of them):

| | before | after |
|---|---|---|
| a write at the leader of three, p50 | 1.92 ms [1.89 to 3.01] | 1.94 ms [1.92 to 3.00] |
| a write at a follower, p50 | 1.99 ms [1.95 to 19.0] | 1.98 ms [1.96 to 1.98] |
| a search at a follower, p50 | 145 us [141 to 146] | 144 us [141 to 147] |
| a write at a single node, p50 | 1.35 ms [0.98 to 14.5] | 1.07 ms [0.99 to 16.5] |
| a search at a single node, p50 | 144 us [142 to 200] | 141 us [139 to 154] |

The medians are equal. What the ranges show is the disk and not the code: a write waits
for a sync, and on a laptop that other work shares the sync takes 15 to 40 ms now
and then, for either build (the ranges are runs that met such a sync; the others
are within 2 % of each other); searches use no disk and keep within 3 %.

**Reference ids that run out.** Every upsert that is not ignored, and every removal, takes a
reference id, a `u32`, and none is given twice: 100 writes a second give them all in 497 days,
however few references are live. A node that leads (or a single node) **refuses writes with 503
`Retry-After: 30`** once the ids given, and those the log may still ask for, are within 16 million of
the last (`the catalog has given 4278190079 reference ids, past the line of ...`), through every node of
a group and with the same kind 6 as a full disk. Searches, replication and checkpoints go on. Before
this line a write past the last id panicked in the apply path of every node. Waiting does not lift the
refusal: build the store anew from its source, which numbers the references from 0. The event is
`ids_exhausted` (error, once a start). The check costs a write 30 to 45 ns (`what_asking_for_room_costs`). Do it long before the line, for each id given costs a node about
73 bytes of memory whether or not it is live. Alerts:

| Expression | What it says |
|---|---|
| `hashtally_catalog_references > 1e7 and hashtally_catalog_references / hashtally_catalog_live_references > 16` | most of what the ids cost is spent on references that are gone: plan to build the store anew |
| `hashtally_catalog_references / hashtally_catalog_reference_limit > 0.25` (warn), `> 0.5` (page) | the ids are running out |
| `increase(hashtally_ids_writes_refused_total[5m]) > 0` | writes are refused for want of ids |

**`POST /v1/admin/checkpoint`** makes this node's checkpoint now, if none covers what it has
applied, and answers when it is made: `changed`, `node`, `snapshot` and `applied` (log positions).
It is the node's own, so any node of a group takes it (a follower too, and nothing is forwarded);
asked again with nothing applied in between it is `changed: false`; 409 `no_group` on a single node
(a node that leads its own log checkpoints on its schedule, `--checkpoint-ms` and
`--checkpoint-entries`; an on-demand checkpoint of one needs a message to the apply loop and is
not made); 504 `checkpoint_pending` if it is not finished in ten minutes (it goes on). **There is no
`POST /v1/admin/compact`**: the spec names the route and not what it does, and the only compaction
the catalog has is a full merge on the apply thread, which holds every write for as long as it
takes, at the size of the design a long time, and needs the room of a second copy. A route that
does that needs a background compaction in the catalog library, or a decision to hold the writes;
neither is made here.

### Write-path metrics

A node that writes reports these besides the checkpoints' (see [Checkpoints
and recovery](#checkpoints-and-recovery)) and the latencies of a write, its
queue, its wait for the log, its apply and the merges
(`hashtally_write_seconds`, `hashtally_write_queue_seconds`,
`hashtally_wal_sync_seconds`, `hashtally_write_hold_seconds`,
`hashtally_apply_seconds`, `hashtally_merge_*`):

| Metric | Type | What |
|---|---|---|
| `hashtally_wal_fdatasync_seconds` | histogram | each sync of the log, on the sync thread: the disk's share of a write (`hashtally_wal_sync_seconds` is what a batch waits, from its append to on disk) |
| `hashtally_wal_sync_batches` | histogram | batches of the log each sync covered: above 1 when writes arrived while the last sync ran |
| `hashtally_wal_sync_bytes` | histogram | bytes of records each sync made durable |
| `hashtally_write_batch_operations`, `hashtally_write_batch_bytes` | histogram | operations in, and bytes of, each batch written (the body as sent) |
| `hashtally_applied_lsn` | gauge | the log position of the last operation applied and served |
| `hashtally_wal_appended_lsn`, `hashtally_wal_durable_lsn` | gauge | the last position appended to the log, and the last a sync has made durable |
| `hashtally_wal_first_lsn` | gauge | the first position the log still holds (one past the last when it holds none): a checkpoint's purge moves it |
| `hashtally_wal_bytes` | gauge | bytes of the log's segment files |
| `hashtally_catalog_references`, `hashtally_catalog_live_references` | gauge | reference ids given, and those of them that are live (a node that only reads has these too) |
| `hashtally_catalog_keys` | gauge | keys known: with a live reference, or a record of their removal (a node that only reads has it too) |
| `hashtally_catalog_reference_limit` | gauge | ids given at which writes are refused |
| `hashtally_ids_writes_refused_total` | counter | writes refused because the ids are running out |

The sizes are histograms in steps of four: `le` 1, 4, 16 and so on for
counts, 64 B, 256 B, 1 KiB and so on for bytes. Their `_sum` and `_count`
give the totals: the syncs made, the operations and bytes written. The
positions give the lags by subtraction: appended less applied is the batches
the apply thread has not reached, appended less durable is the records
waiting for a sync, applied less `hashtally_checkpoint_lsn` is the log a
restart would replay, and appended less first is the log kept. They are read
from atomics at the scrape, so a scrape never waits for a write or a purge,
and a node that only reads has none of the gauges.

All of it is relaxed atomic adds and stores, no lock. A batch costs the log
thread two size counts (9 ns each, measured) and three stores under the lock
it holds already (1.3 ns) to publish the positions; a sync costs the sync
thread three counts and a store, shared by every batch it covers; the apply
thread, the search threads and the routes of a search do nothing new. The
scrape renders in 21 µs, 3.7 µs of it the new part, for 20 KB of text. Each
set of counters starts on a cache line of its own: with them packed, the sync
thread, the log thread and the apply thread took the lines from each other,
and the sync thread's CPU a write rose by 6 to 7 %.

Measured on the laptop, release builds, with and without them taking turns
(8 rounds after one that is dropped), on tmpfs so that the sync costs nothing
and the counters are as large a share as they get. 16 writers of 20-row
upserts with 200 searches a second (42,000 writes a second, 1.4 batches a
sync):

| | without | with |
|---|---|---|
| writes a second, median of rounds (range) | 41,657 (41,236 to 41,942) | 41,540 (40,013 to 41,938) |
| write p50 / p99 | 0.33 / 0.69 ms | 0.32 / 0.68 ms |
| search p50 / p99 | 1.01 / 2.12 ms | 0.99 / 2.11 ms |
| CPU a write: log thread / sync thread | 6.39 / 2.99 µs | 6.49 / 3.08 µs |
| CPU a write, all threads | 75.7 µs | 76.2 µs |

And 4 writers of 4,150-row upserts with 300 searches a second (6 rounds):
1,160 and 1,186 writes a second, search p50 1.79 and 1.80 ms, CPU a search
661 and 672 µs (the rounds of each span 630 to 990 µs): no difference larger
than the rounds' own spread, and the search path is not touched. On the
laptop's disk, shared with other jobs, a sync swung between 1.5 and 50 ms from
run to run, which hides anything here; the metric shows it.

### Measuring the log

```bash
cargo run --release --example wal_bench -- DIR [SECONDS] [RECOVERY_MIB]
```

`DIR` must be on the disk the log will live on (`/tmp` is often a RAM disk,
where a sync costs nothing); it is filled and removed. It runs one 33 KiB
record a call, a 1 MiB batch of 31 records a call, 8 threads sharing syncs,
reads, and opening a log of `RECOVERY_MIB`. The single-caller phases take
turns, round by round, with a plain `write` + `fdatasync` of the same bytes
to a file, so that the disk's moods fall on both, and print the median of the
rounds' medians with the range of the rounds.

A laptop with a consumer NVMe, ext4, 94% full, shared with other jobs (load
12 to 20), so the disk's own sync swings from 1 to 100 ms and more between
rounds; the software's share is the steady part:

| One caller | log | plain write + fdatasync |
|---|---|---|
| 33 KiB record: call until durable, median of rounds (range) | 2.57 ms (1.30 to 3.05) | 2.39 ms (1.14 to 3.00) |
| the `fdatasync` inside it | 2.14 ms (1.20 to 2.90) | |
| the call beyond its own `fdatasync`, p50 / p99 | 0.11 ms / 3.6 ms | |
| 1 MiB batch of 31: call until durable | 3.03 ms (2.71 to 80.5) | 3.64 ms (2.55 to 415) |
| the `fdatasync` inside it | 2.60 ms (2.15 to 79.8) | |
| the call beyond its own `fdatasync`, p50 / p99 | 0.50 ms / 0.84 ms | |

8 threads, one 33 KiB record a call: 827 records a second (27 MB/s), 4.3
records per sync, call p50 4.2 ms and p99 40.8 ms, `fdatasync` p50 2.2 ms
and p99 28.9 ms (the disk's, here; the spike's calm laptop measured 1.0 and
1.8 ms for one record, 2.1 and 2.8 ms for a MiB, and ticket 04's AWS figure is
0.49 and 1.15 ms). Reads from the page cache: one record 0.02 ms, 31 records
0.35 ms. On tmpfs, where the sync is free, the software alone is 32 us for a
33 KiB append (a plain write is 20 us), 36 us until the caller is woken, 0.49
ms for a MiB (the plain write 0.41 ms; the difference is the checksum at
about 12 GB/s).

## Crash loops

`tests/crash/` is the standing crash test of the write path (specification,
"Phases and gates"): the real server binary, killed again and again and cut
off from power, must lose no write it answered, and must hold what a model of
its writes says. A log that answers before its sync must fail it.

```bash
cargo test --test crash                      # a few rounds of each: part of cargo test
cargo test --release --test crash -- --ignored --nocapture kill_loop power_cut_loop mutant
```

- **A round.** The node starts over a store and a log kept from round to
  round, and is checked before it takes a write (below). Four writers send it
  upserts at new, equal and old versions, removals and batches from a seeded
  stream, each on keys of its own and one request at a time, and write down
  every answer: its status must be the one the version rule gives, its log
  positions must be consecutive and new. Then SIGKILL: after a random time, or
  from the shim (below) at the n-th sync, rename or unlink of a file, which
  lands kills inside a checkpoint or a log purge, where a timer almost never
  does; a few rounds are killed while the node opens its store. The flags make
  the node checkpoint every 3 to 80 operations, flush its write buffer every
  few references, merge on its own thread and roll its log every 1 KiB to
  32 KiB, or never (`--wal-segment-bytes`), so most kills fall on a node that
  is doing one of those. A store lasts 50 rounds, then a new one starts.
- **What a node may hold after a kill.** Every operation that was answered, at
  its log position, and no other change but a prefix of each request that was
  sent and not answered: a request's operations are appended together, so a
  crash keeps none of them, a part from the start, or all. Writers' keys do
  not overlap, so the order of their writes in the log changes no key. The
  next start is checked for exactly that: a lookup of every key (live, version,
  row count), every live reference's digest (`GET /v1/admin/digests`: the
  distinct rows and their checksum, computed from the model by the library's
  `ReferenceDigest::row_checksum`), and the log positions add up (the position
  the node recovered to is the last checked one, plus the operations answered
  since, plus those it kept of the requests cut off). What the node kept of
  the cut-off requests becomes the model, since the node has decided it.
  Not seen: which of two writers' cut-off requests came first in the log, and
  (beyond its log position) a kept write that changed nothing.
- **Power cuts.** SIGKILL keeps the page cache, so it cannot lose a byte that
  was written and not synced. In a power cut round the node runs under an
  `LD_PRELOAD` shim (`tests/crash/shim.c`, built with `cc`) that journals each
  `fsync` and `fdatasync` as it returns (the file and the length it covered),
  each truncation and each removal. After the kill every file of the store and
  the log is put back as a disk that kept only what was synced would hold it:
  cut to its synced length (a file never synced is emptied or removed), or kept
  a random part of its unsynced tail longer (a record torn in the middle), or
  kept as long with the tail zeroed (a file the crash extended and never
  wrote). Chosen at random for each round: the first half of the time, the
  others a quarter each. The shim sees the log's and the library's store's
  calls alike, so neither has a test hook. Its limits: only the bytes of files
  are modelled (a create, rename or unlink counts as durable at once, so a
  missing directory sync is not found, and neither is a rename that a real disk
  could undo); a synced byte that is overwritten in place stays (the log never
  does that, and the library's merge writer only before a file's last sync, so
  what is hidden is a missing last sync of such a file); hard links are ignored;
  a call that goes round libc, or a static binary, is invisible. Linux with
  glibc only.
- **The mutation check.** `--features mutant-ack-before-sync` makes the log
  answer an append before its sync (`Wal::append_records` returns a `Pending`
  that is already resolved). The test builds the server that way, runs 20 kill
  rounds, which must pass (nothing it wrote is lost to a kill), and then power
  cuts that drop every unsynced byte, which must fail within
  `CRASH_MUTANT_ROUNDS` (100) with a finding about the node (a lost write, a
  state no kill explains), not with an error of the harness. It fails in round
  1 to 5 in practice.
- **Credentials.** The node serves TLS and takes tokens, so each node of a round is
  started with a certificate and tokens that were made once for the test process
  (`tests/support/certs.rs`, `credentials.rs`), and the client (`tests/support/client.rs`) speaks
  TLS 1.3 to it and sends the token of each route's role. The harness adds no cost a
  node does not have in service.
- **Settings**, as environment variables: `CRASH_KILL_ROUNDS` (1000),
  `CRASH_POWER_ROUNDS` (200), `CRASH_SEED`, `CRASH_ROUNDS_PER_STORE` (50),
  `CRASH_DIR` (where the stores are made; the default is cargo's scratch
  directory), `CRASH_PROGRESS` (print a line every this many rounds),
  `CRASH_SERVER` (another server binary than the one cargo built) and
  `CRASH_MUTANT_SERVER` (a prebuilt mutant). The seed repeats the writes of a
  run, not the instant of a kill; a failed run keeps its store and says where,
  with the journal of the round and of the one before it (`journal.bin`,
  `journal.prev`), what the last power cut took (`last-revert.txt`), and the
  files as they were before it took it (`pre-revert/`).
- **Cost.** About 0.13 s a round with the stores on tmpfs (1,000 kills in 125 s,
  200 power cuts in 33 s) and 0.15 to 0.26 s a round on an NVMe disk (1,000
  kills in 152 to 258 s, 200 power cuts in 25 s), on a laptop doing other work.
  The shim does not need a disk that syncs: it decides what a sync made
  durable, so tmpfs tests the same thing with more writes a second; the disk
  gives the syncs their real duration. The loops fail unless they covered what
  they are for: answered writes, checkpoints, starts from a checkpoint and from
  a log, kills by the shim, cut-off writes the node kept, files left half
  written, and (power cuts) bytes lost.

`.github/workflows/nightly.yml` runs 1,000 kills and 200 power cuts on tmpfs and
on the runner's disk, then the mutation check, every night.

## Network faults

`tests/faults/` is the standing test of the replicated group (specification,
"Phases and gates", phase 2): three real server processes in containers, the
network between them made to misbehave, and the history of every write and
search checked by a model of what a correct service does. A node that answers a
write that was not committed, or a search that does not wait for the position it
was told to, must fail it.

```bash
cargo test --release --test faults -- --ignored --nocapture smoke    # every fault once, about 2 minutes
cargo test --release --test faults -- --ignored --nocapture full     # FAULTS_SECONDS (600) of random faults, a node replaced
cargo test --release --test faults -- --ignored --nocapture mutant   # every broken node must be caught
cargo test --release --test faults -- --ignored --nocapture rolling_upgrade   # an upgrade and a finalize, see Upgrades
cargo test --release --test faults -- --ignored --nocapture rollback          # an upgrade and a rollback
```

It needs Linux, `docker` (the containers take `NET_ADMIN`; the host needs the
`sch_netem`, `sch_prio` and `cls_u32` modules) and `go` (the checker is built
from `tests/faults/checker` into the run's directory; its two dependencies are
pinned in its `go.sum`). Nothing is left behind: the containers, volumes,
network and image of a run are labelled and removed when it ends or fails.

- **The cluster.** A bridge network of its own (a subnet nobody else uses) with
  a fixed address a node, and a small image: `debian:bookworm-slim`, `iproute2`
  and `iptables`, the server binary the test was pointed at (the host's release
  binary: `FAULTS_SERVER`, or the one cargo built) and its certificates (the peer
  port's, and the client port's with tokens, made for the run and mounted from the run's
  directory). A
  container has 512 MB, 2 CPUs and a volume of its own for its store and its
  log; it runs `hashtally-server` with the group flags, a short checkpoint
  period and a short log (`--checkpoint-entries 400 --raft-log-keep 50`), so that
  a node that was away is sent a checkpoint. The driver, on the host, reaches
  each node's client port on the container's address. Node 1 is started with
  `--bootstrap`.
- **The faults.** Applied from the host with `docker exec`, in the container's
  own network namespace, to the peer port (7000) only, so that the driver's
  requests are not part of what is broken.
  - *netem* (a `prio` qdisc, a filter for the peer port, `netem` on its third
    band): a delay with jitter (up to 100 ms and 60), loss (up to 5%),
    duplication (2%) and reordering (10%), a different draw on every node at
    every round, or none.
  - *iptables* (a chain `HT` that drops by destination address): the leader
    isolated from the others, a follower isolated, a pair cut both ways
    (a bridge), one direction cut (`a` cannot send to `b`, `b` can to `a`),
    each healed after 4 to 12 s.
  - *processes*: `docker kill -s KILL` of the leader or a follower and a start
    again (the container's network is made again, and the faults put back), and
    `docker pause` of either.
  - *leadership*: `POST /v1/admin/transfer-leader` hands leadership to a follower
    under the writes and the netem, and back to the first leader 1.5 s later, each
    sent again as the route says until a node answers 200 (the answer must name the
    node asked for). The time of each hand-off is printed with the takeovers
    (`hand-off`); the checker holds that no write that was answered is lost.
  - *membership*, once in a full run: a node is killed and lost with its disk,
    another node's newest checkpoint is copied out of its volume, a new node
    is seeded from it (`hashtally-server seed`), joins as a learner, is cut off
    from the group for four seconds while it catches up, is promoted, and the lost
    node is removed (ticket 24's routes), all under the same writes and netem.
  A round makes one fault, holds it, lifts it, waits until every node is up and
  agrees on a leader and none is far behind, and rests a few seconds. The
  smoke run is a fixed script (a quiet round, a hand-off of leadership, the leader isolated, the leader
  killed, a bridge, a follower paused, one way, a follower isolated); a full run
  is drawn from the seed (`FAULTS_SEED`), which repeats the faults and the
  workload but not the instant of anything.
- **The workload.** Six writer threads (`FAULTS_WRITERS`) send upserts at
  growing versions, removals, batches and, now and again, a write that the
  version rule turns away (an old version, or the last one again), to any of the
  nodes, a private slot of keys each and a few hot keys all share; a request that
  is not answered (a timeout, a 503, a reset) is sent again, to any node, until
  it is. Five reader threads send searches that carry `x-min-lsn` (strong: the
  highest position any answer has named so far; session: the reader's own) and
  lookups (`GET /v1/refs/{key}`), to any node, with a deadline. A key at version
  *v* is written with *v*+1 rows `(hash, t)` for `t` from 0 to *v*, so that a
  search for the one row `(hash, 0)` (the `probe` preset: `min_floor = 1`,
  `min_total_votes = 1`) answers *v*+1 votes: the search tells the version it
  saw, from the catalog at exactly the position it names.
- **The model** (Porcupine, one register for each key, `checker/model.go`). The
  state is the version and whether the key is live; an upsert at a version above
  the latest is `added` or `replaced` and sets it, one at or below it is
  `ignored`; a removal at a version above the latest is `removed`, otherwise
  `ignored`. A write that was answered is an operation that returned that status. A
  write that was **not** answered (a 503 from a node that could not reach a
  leader, a timeout, a connection lost) is indeterminate, as it must be: it may
  have been committed or not, and when: it is an operation that never returns
  (its return is after the last event), so the checker may place it anywhere
  after its call, or never. Retries of one write are one operation whose answer
  is the last attempt's: an `ignored` answer to a retry is allowed to hide an
  `added` that the first attempt did and did not report. A search that
  carried a position (`strong`) is a read of the register, and must be
  linearizable with the writes: it is held to the real time order of the writes
  that were answered before it began, and sees a state that some order of the
  others (in flight, indeterminate) can explain.
- **What else is checked** (`checker/invariants.go`), each of which needs no
  model of the register and holds on any correct run: log positions are unique
  and follow real time (a write answered after another was invoked has the higher
  position; so does one begun after a read that was answered); a search answered
  at a position below its `x-min-lsn` (`stale-read`), and the final reads, which
  must be at the position the group rested at; a read that does not see a write
  at or below its own position (`read-misses-write`), a version or content no
  write sent (`phantom-value`, `content-mismatch`: the rows of a version are
  known); two reads at one position that disagree, or a key whose version goes
  backwards as the position grows (`replica-divergence`, `version-backwards`);
  a node's position going down while its process lives (`lsn-backwards`; a start
  after a kill is a new process, and begins again from its checkpoint); a
  write answered 200 by a node that had been isolated before the write began
  (`ack-while-isolated`: an isolated node must answer 503, and does); the digests
  of every node at the end (`GET /v1/admin/digests`: rows are *v*+1 and their
  checksum is the one recomputed from the version, and every node's is the same).
  A lookup reads the node's key table as it is, which can be ahead of the position
  it names by the operations applied and not yet published (never behind it),
  so a lookup is held to those checks that a later state does not break.
- **The nightly job** (`.github/workflows/nightly.yml`, `network-faults`): installs
  the netem modules on the runner, runs the checker's own tests, builds the server
  and the mutants, runs the smoke run, a full run of 20 minutes
  (`FAULTS_SECONDS`, the `fault_seconds` input; the seed is the run's id, or the
  `seed` input) and the mutation check, and keeps the history, the nodes' logs
  and the checker's drawing of the keys that are not linearizable (`FAULTS_KEEP`,
  an artifact) of a failed run. A clean run is no anomalies, and also a run
  that covered what it is for (below).
- **The mutation check.** `--features mutant-ack-before-replication` makes a
  leader answer a write 100 ms after it handed it to the log even if it was not
  committed, with a position that it guesses; `--features mutant-ignore-min-lsn`
  makes a search answer at once without waiting for its `x-min-lsn`. The test
  runs the smoke script against each (`FAULTS_MUTANT_ACK_SERVER`,
  `FAULTS_MUTANT_MINLSN_SERVER`, prebuilt) and fails unless the checker finds
  anomalies: 150 for the first (duplicate positions, positions out of order,
  reads that miss a write that was answered, a register that is not
  linearizable, writes answered by an isolated node), 1,924 for the second
  (searches answered below their `x-min-lsn`, not linearizable).
- **Settings**, as environment variables: `FAULTS_SECONDS` (600), `FAULTS_SEED`,
  `FAULTS_WRITERS` (6), `FAULTS_READERS` (5), `FAULTS_VMAX` (100: a key's last
  version before its slot moves to a new one), `FAULTS_REPLACE=0` (no node
  replaced), `FAULTS_NETEM` (0: no netem, 1: drawn, 2: the worst profile all the time), `FAULTS_WRITE_PACE_MIN_MS` and
  `_MAX_MS` (15 and 60), `FAULTS_READ_PACE_MIN_MS` and `_MAX_MS` (10 and 40),
  `FAULTS_TAKEOVER_S` (25: how long the others have to elect a leader after
  the leader is isolated, killed or paused), `FAULTS_NODE_FLAGS` (more options for
  every node, as one string: `--election-min-ms 1500 --election-max-ms 3000` runs
  the earlier build's timers), `FAULTS_DIR` (where a run keeps its
  history; the default is cargo's scratch directory), `FAULTS_KEEP` (keep it
  when the run is clean), `FAULTS_SERVER`, `FAULTS_CHECKER` (a prebuilt checker).
  A run that finds an anomaly says where its history is; the checker reads it
  alone: `checker -history history.jsonl -viz dir -show 50`.
- **What it must cover.** The test fails unless every fault of the schedule was
  made, answers were got from every node, the leader was isolated and its writes
  were answered 503 and none 200, a new leader took over in time (a takeover is
  measured and printed: 2.1 to 3.7 s with the defaults, a 250 ms heartbeat and
  an election of 750 to 1,500 ms, under netem on every node; 4.7 to 6.3 s with
  the earlier 1.5 to 3 s), the node that was replaced was replaced, and every
  node was read at rest. The others must also have answered a write during an
  isolation of the leader of 8 s or more, but only if the takeover left them 3 s
  or more of it: a run whose takeover took most of the isolation prints a note
  that it asked nothing (the nightly of Dec 21 failed this way, with no anomaly in
  72,884 operations: a takeover of 7.95 s, under the earlier timers and a heavy
  netem draw, left a second of a 9 s cut, and the others answered 503 in it).
  The isolation of the leader now lasts as long as the takeover took and 4 s
  more (as many seconds times how slow the machine is) when that is longer than
  its draw of 8 to 14 s, so that the others always have the time.
- **A busy machine.** What is about the clock gets time, and what is about safety
  does not. The group's own formation says how slow the machine is (a few
  seconds is normal), and the takeover and start-up limits are given that many
  times as long (up to 12) when it is not. A group that has to settle after a fault
  is waited for as long as something moves (the slowest node's position, the
  leader, the term): it fails the run only if nothing has for 90 s, or after
  nine minutes in all. The checker's invariants take no account of time except
  the order of real time. It was checked with 24 busy
  loops and 4 writers that sync (a load average of 35 to 45 on 8 cores): the
  invariants held (no anomaly in 37,000 operations while the group formed in
  200 s and answered one write in ten), and it was the limits that failed
  until they were scaled. The older tests got the same care: a crash round's
  delay is counted from the first write the node answers (so that a node that is
  slow to start is not a round of nothing), a 504 from a node whose disk will not
  sync ("held back too long, nothing applied") is not a finding of the crash test,
  and the group tests' elections take a second or two, not 300 ms, and wait for
  "answered", not for a number of seconds.
- **Cost, and results.** About 2 minutes for the smoke run, with the image built
  (`debian:bookworm-slim` is a 116 MB layer; the server binary 15 MB); a full run
  is its `FAULTS_SECONDS` and 30 to 60 s more (the group is brought to rest, then
  every node is read for every key and its digests taken); the nightly's 1,200 s
  are about 21 minutes. Runs on a laptop that was doing other work, all with 0
  anomalies: 300 s, seeds 4 and 5, a node replaced in each: 11,800 and 12,500
  writes (of which 380 and 660 needed a second try), 130 keys, 33,000 and 36,000
  operations for Porcupine; 900 s, seed 6: 39,100 writes (28,000 requests answered
  and 4,200 not), 63,400 reads (61,000 answered), 388 keys, 107,600 operations for
  Porcupine (a quarter of a second), 24 isolations (15 of the leader: none of the
  writes begun at the old leader after the cut was answered 200), 12 kills, 12 pauses, 8
  bridges, 5 one-way cuts, a node replaced, and 27 takeovers of 3.2 to 8.8 s (a
  250 ms heartbeat, an election of 1.5 to 3 s, and the netem on the links). The
  node replacement takes 9 to 40 s from a copy of a checkpoint to a promoted
  learner (the longer when the disk was busy with other work). The two mutants: the
  smoke script finds 150 anomalies in the first and 1,900 in the second, in about
  2 minutes each. With the leadership fault added and the election of 750 to 1,500 ms,
  two runs of 600 s from the same seed, one with the earlier timers
  (`FAULTS_NODE_FLAGS`), no anomaly in 85,000 and 92,800 operations, and the same
  schedule (11 isolations of the leader, 7 kills, 6 pauses of the leader, 3 hand-offs
  of leadership and back, a node replaced), gave these takeovers, in ms:

  | Leaders lost (24) | min | median | p90 | max |
  |---|---|---|---|---|
  | election 1,500 to 3,000 ms (earlier) | 4,713 | 5,292 | 5,950 | 6,338 |
  | election 750 to 1,500 ms | 2,149 | 2,727 | 3,093 | 3,724 |

  (isolated, killed and paused leaders together: the isolated 4,731 to 6,338 and
  2,258 to 3,278, the killed 4,742 to 5,950 and 2,149 to 3,030, the paused 4,713 to 5,952
  and 2,478 to 3,724). The hand-offs, six in each run, took a median 191 ms (33 to 569)
  and 141 ms (59 to 710) from the request to the answer of the new leader, under the
  same netem. The nightly's 1,200 s that failed on coverage had takeovers of 4.6 to
  8.1 s with the earlier timers.
- **Limits.** The workload is small (hundreds of operations a second): it
  looks for ordering bugs, not throughput; the model is one register for each key,
  so that nothing is said of the order of writes to two keys beyond their log
  positions (a batch's operations have consecutive positions, which is
  checked); the faults are on the peer port and on whole processes, not on the
  disk (the power cuts are the crash test's and the failover rounds'); and a bug that needs a particular
  instant is found as often as that instant is hit, which the seeds and the
  nightly's length are for.

## Failover rounds

The standing test of phase 4 (specification, "Phases and gates"): the leader of a
group is lost 1,000 times a night under the clients' writes, and each time
another node must lead within 5 s, with no write that was answered lost. It is a
script of the network fault test (`tests/faults/failover.rs`), with its
containers, its netem, its workload and its checker.

```bash
cargo test --release --test faults -- --ignored --nocapture failover_rounds    # FAILOVER_ROUNDS (1000), about 6 s each
cargo test --release --test faults -- --ignored --nocapture a_disk_that_lies   # must be caught, about a minute
cargo test --release --test faults -- --ignored --nocapture mutant_that_forgets
```

- **A round** draws a netem for each node, loses the leader, waits for another
  node to lead and for a write to be answered, lets the clients write for a
  moment, gives the lost node back and waits until the group agrees and nobody is
  far behind. There is no rest between rounds. How the leader is lost is drawn from
  the seed:
  - *killed* (40%): SIGKILL, which keeps what the page cache holds;
  - *isolated* (40%): cut off from both others, both ways;
  - *its power cut* (15%): killed, and what it had not synced is lost with it;
  - *a blackout* (5%): the power of all three cut at one moment. Nobody can take
    over, so nothing is asked of the time, but only this finds a node that
    answers an append before its sync: a write that one node loses is still on
    another.
- **The power cuts** are the crash loops' (`tests/crash/shim.c` and `power.rs`,
  above, with their limits). A node's store and log are in a directory of the host
  instead of a volume, its server runs as the user that runs the test, under the
  shim, and after the kill the driver takes from the files what the shim's journal
  does not say was synced. The cut of several nodes is at one moment because each
  has a switch, a file (`HTSHIM_OFF`): once it is there no sync, truncation,
  rename or removal of that node returns, so nothing is answered on the strength of
  one while the nodes are killed one after another.
- **The time** is from the loss to the first answer in which another node says that
  it leads. The nodes are asked every 25 ms from before the loss, a node is
  killed by a signal to its process, and an isolation is one command that says when
  it was done: docker can take seconds to do either (8 s was seen for a
  `docker kill`), and that is not the group's time. A round slower than 4 s prints
  what the nodes said until then. The limit (`FAILOVER_LIMIT_MS`) is stretched on a
  slow machine as the other limits are, and the run says so.
- **What else is held.** Leaders only follow in the order of their terms and node
  ids (`leader-order`): in the mode of openraft that the server uses a term can
  have two leaders one after the other, the second of the higher id, and never the
  other way round. And a node whose power was cut still has the vote it had
  told of before (`forgotten-vote`), or it could vote twice.
- **The mutation checks.** A disk that lies about the log (`HTSHIM_LIE`: its syncs
  answer and are not journaled) stands for a node that answers an append before
  its sync: five blackouts lose nothing with an honest disk, and must lose
  answered writes with this one (after a checkpoint of each node, which keeps the
  membership: a group that has lost that too elects nobody, and shows nothing). Its nodes
  may differ for good after that, and one that finds out stops (`node_failed`), so that
  run alone is judged by what the clients were told whether or not the group comes to rest. `--features mutant-forget-vote` answers votes that
  it never writes, and three power cuts must find it (`FAULTS_MUTANT_VOTE_SERVER`,
  prebuilt).
- **The nightly job** (`failover-rounds`) shares the rounds out over four runners,
  250 each, with seeds of their own. The mutation checks are in `network-faults`.
- **Settings**: those of the network fault test, `FAILOVER_ROUNDS`,
  `FAILOVER_ROUNDS_PER_GROUP` (100: each group is new and has a history of its own to
  check), `FAILOVER_LIMIT_MS` (5000), and `FAILOVER_HOW` (`kill`, `isolate`, `power-cut` or
  `blackout`: every leader is lost that way).
- **Results**, on a laptop. The first rounds, without the connections that voters keep
  ready (see [the peer port](#the-peer-port)), found that they were
  needed: of 976 rounds two passed the limit, at 6.5 and 5.1 s, both with the leader cut off
  at 100 ms and 5% loss each way. No answered write was lost in the 900 of them whose
  histories were checked (a run that is stopped does not check its last group's). The worst case
  alone (`FAULTS_NETEM=2 FAILOVER_HOW=isolate`, 60 rounds, one seed, no write lost), in ms:

  | | median | p90 | max |
  |---|---|---|---|
  | a leader, without them | 3882 | 4094 | 4586 |
  | a leader, with them | 3280 | 3534 | 3654 |
  | a write, without them | 5198 | 5551 | 7733 |
  | a write, with them | 4536 | 4945 | 5385 |

  The 1,000 rounds with them, on four runners of GitHub (250 rounds and a seed each): no
  write lost, and in the 958 where a node was left to take over, a leader after 2.7 to 2.8 s
  in the median of each runner and 4.5 s at most.

## Upgrades

A group is upgraded one node at a time while it takes writes. Until the group is *finalized*
the upgrade is undone by installing the old release again; after it, only a restore from the
archive goes back. The specification's "Upgrades" is the rule and `tests/faults/upgrade.rs`
holds the nodes to it.

### Releases

- A **release** is a build whose peer protocol and file formats are frozen. Its number is
  `release::RELEASE` (2 here), which the peer hello carries (`wire::PROTOCOL` is the same number)
  and `/status` shows. A node takes a peer of its own release or one either side of it and refuses a
  bigger gap with an error frame that names the rule (`peer_release_refused` in the log,
  `hashtally_peer_hellos_refused_total{reason="gap"}`). Only two releases run together, and only while
  an upgrade is under way: finalize each release before the next upgrade.
- **Release 1 is commit `a5c7b2c`.** Nothing was deployed from it, but the upgrade tests build it from
  git (`PREVIOUS_RELEASE` in `tests/faults/main.rs`; a tag once there is one) and run it beside this tree.
  Between `f1122bb`, where the work on upgrades began, and `a5c7b2c` no byte of the peer protocol and no
  file format changed: the diff holds a refusal renamed (`DiskFull` to `NoRoom`, still reply kind 6), when
  the write queue flushes, the library's limits on ids and where `restore` starts. Reply kind 6 (a forwarded
  write that found no room) is release 1's. `the_frames_roles_entries_and_answers_of_a_release_are_the_ones_it_was_frozen_with`
  (`raft/net/tests.rs`) lists every frame, role, entry kind and reply of release 2 and fails if one is added
  or changed while the number stays: a new kind is a new release.
- openraft stays pinned (`=0.10.2`), so the protocol changes with this crate's code and not a dependency's.

### The level and the finalize

- **The level** is the release whose formats a group writes. A group that is not finalized is at
  `release.oldest` (1) whatever its nodes run, so every file a node of release 2 writes is one release 1
  reads: that is what makes the rollback a reinstall. `POST /v1/admin/finalize` raises it to 2 for the
  whole group, once, and it never falls.
- **The finalize is an entry of the log** (kind 5, the release as two bytes). Every node applies it in log
  order, so the nodes change at the same position and none writes release 2's formats before it. A node
  that starts again has the level from its log, from the checkpoint it starts at (format 3 records it,
  format 2 is release 1's and records none) or from the checkpoint it was seeded with. So a node killed
  after it applied the entry and before its next checkpoint comes back at level 2 by replaying its log; one that
  holds an entry that was never committed stays at level 1; a learner seeded from a group that is not finalized
  is at level 1, and from a finalized one at level 2 before it has heard from anybody; one of release 1
  added after the finalize is refused and counted. `raft/net/tests.rs` runs each on three or four nodes in a process.
- **A build that finds data it cannot read does not start and changes no file.** Release 1 over a finalized
  node's files exits non-zero naming the format (the upgrade test compares the log's files before and after);
  this release over data finalized at a later release says which to install, or that a finalized group is restored
  from the archive (`release::check`).
- **Formats.** The numbers are those `/status` shows under `release.formats`.

  | File | Release 1 wrote | Not finalized: written | Finalized: written | This release reads |
  |---|---|---|---|---|
  | log segment (`wal/*.wal`) and an archived chunk of the log | 1 | 1 | 1 (2 in the build the upgrade test uses) | 1 (1 and 2 there) |
  | a group's checkpoint metadata (in the manifest) | 2: position and membership | 2 | 3: position, level, membership | 2, 3 |
  | a single node's checkpoint metadata | 1 | 1 | 1 | 1 |
  | the library's manifest (`MANIFEST`) | 2 | 2 | 2 | 1, 2 |
  | an archived checkpoint's description (JSON) | 1 | 1 | 1 | 1 |
  | the record of the last drill in the archive (`drills/last.json`), new in release 2 | none | 1 | 1 | 1 |
  | peer hello (the first 11 bytes), the vote file, the purge record | | | | unversioned |

  A group that is not finalized archives only what release 1 reads (a chunk of the log is a segment with the
  header of the level it was staged at: `archive/log.rs` tests it), so release 1 restores what it archived
  and this release restores what release 1 archived. `tests/group/restore.rs` restores a group's archive to fifty positions on both
  sides of a finalize: those before come out as format 2 with no level, the others as format 3 at level 2. The
  only change release 2 makes is the group checkpoint's metadata, once finalized: format 3 is the first thing a
  group writes that release 1 cannot read, which is the point of the finalize. The upgrade test needs a file that release 1
  really refuses, so it runs a build with `--features next-formats`, which writes a finalized group's log
  segments in a format 2 (for the test and nothing else).
- **Peers.** A node of a finalized group also refuses a peer below the group's level (`below_level`), so release 1
  left running cannot rejoin. A new kind of frame or reply is sent only to a peer that said it has it.
- **`POST /v1/admin/finalize`** (admin role, to the leader; another node answers 421 and names it). The leader
  asks every other member, voters and learners, which release it runs, over a connection made now, and writes the entry only
  if all say this node's release. A member that says another, or does not answer, is named (409 `not_all_current`,
  `nodes: [{node, release}]`, `release` null if it did not answer) and nothing is written. The answer is
  `{changed, release, index, node}`; once the group is finalized, `changed: false` and `index: null`. Keep the `index`:
  the position before it is where a restore goes to take the group back. If the leader is lost meanwhile, the entry is
  in a quorum's log and the next leader commits it, or it is not and nothing is finalized; asked of the next
  leader while the old one is down, a finalize names that node, so ask again once it is back (`changed: false` if the entry made it).

### The procedure, and going back

1. **Before.** Every node ready and caught up, a checkpoint on each (`POST /v1/admin/checkpoint`: it is what a
   rollback starts from) and the archive current.
2. **The followers, then the leader.** Stop a follower with SIGTERM and wait for exit 0 (it syncs and checkpoints), install
   release 2, start it over the same volume with the same options, and wait for `/readyz` 200 and for `group.applied` to reach the leader's.
   `/status` says `release.release` 2, `release.level` 1, `finalized` false. Then the other follower; then
   `POST /v1/admin/transfer-leader?to=ID` to an upgraded node and the old leader. A group of three has no spare while a
   node is down, so each must be caught up before the next is stopped.
3. **Look.** All three say release 2 and `finalized` false (`release.peers` on the leader names what each last said). A
   finalize now with a node on release 1 is refused and names it. Nothing release 2 wrote is unreadable to release 1, so the
   group may stay here as long as it likes: this is the time to be unsure.
4. **Finalize**: `POST /v1/admin/finalize` to the leader, and keep the `index`. Every node says `finalized` and writes release 2's formats
   from the entry on. Do it before the next upgrade: a node of release 3 reads releases 2 and 3 only.
- **Before the finalize** the group goes back the same way, installing release 1 over each volume: release 2 wrote
  release 1's formats and a quorum is up throughout. A node replaced meanwhile (seeded from another's checkpoint) may run either release.
- **After the finalize** release 1 cannot read the group. Run `hashtally-server restore --at-position P` of this release, with `P` the position before
  the `index` (see "Restore"), and start release 1 over the result; what was written after `P` is lost, which is why to look at step 3 for as
  long as the group can. Starting a build of release 1 over such a restore was not run.

### What a node says

`GET /status` has a `release` object on every node of this release (a node of release 1 has none): `release`, `version`, `oldest`, `level`,
`finalized`, `formats` (what it writes and the ranges it reads) and, in a group, `peers` (the release each peer said and `seen_ms_ago`).
`GET /metrics` has `hashtally_release`, `hashtally_format_level`, `hashtally_finalized` and, in a group, `hashtally_peer_release{node}` and
`hashtally_peer_hellos_refused_total{reason="gap|below_level"}`. The log says `finalized` when the level rises, `finalize_committed` on the
leader that wrote the entry and `peer_release_refused` for each hello refused.

### Tests

- `cargo test --lib release checkpoint wal::tests raft::net::tests raft::pins archive::log`: the formats and the level that never falls; a checkpoint
  and a segment header of release 1's bytes read, and format 3 refused by a build that reads 2; a segment made in the format the level asks for when it
  is made, and one in a format no build reads, which stops the node and is not cut as a torn tail; the frozen frames; a chunk of the archive staged
  in the format of the level; and the nodes in a process described above, with one that says release 1: the finalize names it, is refused on a follower,
  and, once all run this release, is written once and raises the level everywhere, and a node killed after it, a follower and the leader, comes back at level 2.
- **The rolling upgrade and the rollback under load** (`tests/faults/upgrade.rs`, the harness of "Network faults", about two minutes each, `go` and
  `docker` needed):

  ```bash
  cargo test --release --test faults -- --ignored --nocapture rolling_upgrade   # upgrade and finalize
  cargo test --release --test faults -- --ignored --nocapture rollback          # upgrade, then back, no finalize
  cargo test --release --test faults -- --ignored --nocapture mutant_that_writes_the_new_formats   # must be caught
  ```

  Two real builds run: release 1 (built from `PREVIOUS_RELEASE` into a target directory of its own, fetching the commit if the checkout is shallow, or
  `FAULTS_PREVIOUS_SERVER`) and this release with `--features next-formats` (`FAULTS_NEXT_SERVER`). The group starts on release 1 with four writers and
  four readers (`FAULTS_WRITERS`, `FAULTS_READERS`) and 256 KiB segments.
  - *The upgrade*: every node has a checkpoint of release 1; a follower is stopped with SIGTERM (exit 0) and started on release 2; a node of release 1 is
    replaced by a learner of release 2 seeded from a checkpoint of a node of release 2; leadership is handed over and the old leader upgraded. With one node
    left on release 1 the finalize is refused and names it. Then it is asked of the leader, whose process is killed 0 to 60 ms later (before the entry is
    written, while it is, or after it is committed); the next leader is asked (it names the dead node or says the group is finalized), the old leader is
    started again and the finalize is asked until it is answered. Every node then says finalized, again is `changed: false`, and a follower killed at once
    comes back finalized. Each node makes a segment of format 2 and a checkpoint of format 3 at level 2; a hello at each peer port is answered for its own
    release, for release 1 only until the finalize, and with an error for a release two away; and release 1 over a finalized node's files fails naming the
    format and changes no file.
  - *The rollback*: every node is upgraded, a node is replaced by a learner of release 1 seeded from a checkpoint of release 2, and then each is put back on
    release 1 (followers, hand-off, old leader) with the same checks of the formats between (all of them release 1's) and `/status` without `release` at the end.
  - The history of each goes to the checker as any other run's (Porcupine, the positions, the digests of every node): 0 anomalies and every check above is
    the pass, with at least three changes of a node, a hand-off and, for the upgrade, a finalize. A broken rule is a finding of its own kind
    (`format-before-finalize`, `level-wrong`, `upgrade-rule`, `rollback-refused`).
  - *The mutant*: `--features mutant-early-format` writes release 2's formats whatever the level; the rollback run on it must report `format-before-finalize`.
  - `FAULTS_DRAIN=1` takes the clients off a node while it is stopped and started, as a balancer asking `/readyz` does. Each run prints the longest time
    with no write answered over each change of a node, hand-off and finalize. The nightly runs all three.

### What the runs showed

On a laptop with eight cores and other jobs running (a load average of 10 to 14 for most fault runs, 2 to 4 for the cost measurements), three nodes in docker over one disk.

- **The upgrade** (seeds 101, 202 and 303, twice: the second time with the finalize's leader lost inside the request) and **the rollback** (seeds 101, 202 and 303)
  all pass: 5,300 to 8,400 writes answered in a run (11,700 in the longest), none lost, 15,500 to 19,800 operations checked, 0 anomalies and every check above held.
  The finalize's leader was killed 38 and 15 ms into the request (it had answered, the entry was committed) and at once (no answer: the next leader found the entry committed
  and said `changed: false`); a loss before the entry reaches a quorum did not come up in those three, and the in-process test makes it. **The mutant** is caught as
  `format-before-finalize` at the first check after its nodes are upgraded (seed 101, twice).
- **How long writes wait**, the longest time with no write answered over each change, from those six runs, with the clients sending to a node while it is changed:

  | | changes | median | range |
  |---|---|---|---|
  | a node stopped and started on the other release: the group's writes | 24 | 1.0 s | 0.1 to 2.3 s |
  | the same: the writes that were sent to that node | 24 | 1.9 s | 0.8 to 4.0 s |
  | a hand-off of leadership | 9 | 0.17 s | 0.03 to 1.9 s |
  | the finalize, its leader lost | 3 | 2.5 s | 2.5 to 2.6 s |

  The two longest hand-offs are gaps that began at a node's change just before. The finalize is a failover: the leader's loss in "Failover rounds" takes 3.1 to 3.2 s in the
  median (the limit is 5 s). The wait at a node's change is the clients': each of the four writers picks a node at random for its next write, a node that is stopping or has just started
  holds it, and so all four soon wait on the same node. With `FAULTS_DRAIN=1` they leave the node while it is changed, and the group's own writes wait 0.03 to 0.06 s at every change
  and hand-off of a rollback (seed 404) and 0.03 s at three of the four of an upgrade (seed 505). The first node of that upgrade shows 1.8 s (0.8 s in an earlier drained
  upgrade, seed 404, which then failed on how it killed the leader): the two nodes that stay up answer no write from a third of a second after the stopped node's process is gone
  until docker has finished taking its container down, they answer reads meanwhile, and nothing is in their logs. It is probably the host, three nodes and docker's teardown
  sharing one disk, but that is not shown. Outside docker, four clients writing to the leader of a group of three as fast as it takes them while a follower was killed and started again (48 times,
  on both builds and with the builds mixed) had their slowest write at 66 to 118 ms, and the restarted follower answered a forwarded write 24 to 96 ms after it listened.
- **Cost.** The hot paths read one atomic, once per batch applied, per segment made and per checkpoint made. Seven rounds with the builds taking turns, on a quiet machine (three nodes with
  TLS; one client of 4,150-row writes, and four of 40-row writes), release 1 (`a5c7b2c`) and this tree: 356 and 359 writes a second and 4,102 and 4,127; 2.36 and 2.34 ms and 0.93 and 0.91 ms
  at the median, 8.20 and 8.08 ms and 1.57 and 1.57 ms at the 99th percentile; 1,371 and 1,347 µs and 488 and 482 µs of the leader's CPU a write. The leader's peak memory was 133 to 157 MiB
  on release 1 and 145 to 157 MiB on this tree in six of the seven rounds (the first had 197 and 257 MiB). `wal_bench` and `raft_log_bench` took turns three and two times: a durable write of
  33 KiB took 1.2 to 1.3 ms on both and 0.08 to 0.13 ms beyond its `fdatasync`. The 60 failover rounds (`FAULTS_NETEM=2 FAILOVER_HOW=isolate`, one seed, no write lost) took 3,199 ms (median),
  3,448 (90th) and 3,560 (longest) to a leader and 4,453, 4,914 and 6,669 to a write; the same rounds on release 1 took 3,121, 3,435, 3,582 and 4,377, 4,753, 5,699 (the 6.7 s write is one round).
  The smoke run passes.

## Container

```bash
docker build -f server/Dockerfile -t hashtally-server .     # from the repository root
docker run -p 8080:8080 -v /data/catalog:/catalog:ro -v /run/hashtally:/run/hashtally:ro \
    hashtally-server --dir /catalog --tls-cert /run/hashtally/node.pem \
    --tls-key /run/hashtally/node-key.pem --tokens /run/hashtally/tokens
```

The image (about 116 MB, Debian slim) runs as an unprivileged user and
listens on 0.0.0.0:8080. A directory mounted read-only can be served in
place; `--sync-from` needs the replica's directory writable.

## Dependency and image checks

CI looks at what the server is built from and at the image it ships in.

- **cargo-deny**, on every push and pull request (`ci.yml`, job `deny`), for the
  library and for the server, a workspace of its own with its own lockfile. The
  rules are in `deny.toml` at the root and in `server/deny.toml`.
  - *Advisories* (RustSec): any vulnerability fails, and so does a yanked
    version, an unmaintained crate and an unsound one, in any crate of the tree.
    `nightly.yml` runs this check again every night, since an advisory is
    published without a commit.
  - *Licenses*: an allow list of permissive ones (MIT, Apache-2.0 and
    Unicode-3.0 for the library, and ISC and BSD-3-Clause besides for the
    server), dev-dependencies included. Any other license fails until someone
    has read it. The one exception is `webpki-roots`, the Mozilla root
    certificates, which are data under CDLA-Permissive-2.0.
  - *Bans*: a wildcard version fails; two versions of a crate warn; the server
    may not pull in OpenSSL, `native-tls` or aws-lc (TLS is rustls on ring).
  - *Sources*: crates.io only, no other registry and no git dependency.

  By hand: `cargo install --locked cargo-deny`, then `cargo deny check` at the
  root and `cargo deny --locked check` in `server/`. The server's lockfile is
  checked as it is committed. The library's is not committed, so its check runs
  on what Cargo resolves that day and can start to fail without a commit.
- **Accepting what a check fails on.** A crate with a fix is updated, not
  accepted (`cargo update -p serde_json`). Otherwise edit the config in the pull
  request that needs it, with the reason beside the entry: an advisory in
  `advisories.ignore` as `{ id = "RUSTSEC-0000-0000", reason = "...", expiry =
  "2027-01-31" }` (the expiry makes it be read again), a license in
  `licenses.allow`, or in `licenses.exceptions` for one crate, a duplicate in
  `bans.skip`.
- **The checker's tests** (`ci.yml`, job `checker`): `gofmt`, `go vet` and
  `go test` in `tests/faults/checker`, on the Go version of its `go.mod`, so that
  a checker that is wrong is found on the push that made it so and not by a
  nightly that passes or fails for the wrong reason.
- **The image scan**, every night (`nightly.yml`, job `image-scan`): the image of
  [Container](#container) is built from `server/Dockerfile` (which compiles the
  server itself) and scanned with Trivy. A HIGH or CRITICAL vulnerability that has a
  fix fails the job; one with no fix yet does not. Trivy reads the Debian
  packages of the base image: the binary carries no list of its crates, so the
  crates are cargo-deny's. A fix that `debian:bookworm-slim` has not taken yet
  fails the night until the base image is rebuilt; to accept it meanwhile, add
  it to `server/.trivyignore.yaml` with a `statement` and an `expired_at` date.
  By hand, on an image built as above:

  ```bash
  trivy image --scanners vuln --severity HIGH,CRITICAL --ignore-unfixed \
      --ignorefile server/.trivyignore.yaml hashtally-server
  ```
