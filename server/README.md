# hashtally-server

A search node for [hashtally](../README.md) catalogs over HTTP. One
process serves one catalog, a catalog directory or a snapshot file, and
swaps in a new one when the writer saves, without stopping searches.

It is deliberately thin: hyper (through axum) for HTTP/1.1, a binary
request body, and searches on a fixed set of threads that each keep their
own `Scratch`. On a laptop over loopback it adds about 60 µs to a search
at the median (`examples/overhead.rs`, below).

It only reads. Additions and removals go through the writer's
`CatalogStore`; this server picks up each `save`.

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
| `--deadline-ms` | 1000 | longest a search may take, arrival to answer |
| `--min-floor` | 2 | lowest vote floor any search runs with |
| `--max-votes` | 2^26 | per-search memory cap (`SearchOptions::max_votes`) |
| `--poll-ms` | 2000 | how often the source is checked for a new catalog |
| `--drain-ms` | 0 | after SIGTERM, how long to keep answering while `/readyz` says no |
| `--verify` | off | run every check of a load instead of the trusted load |

## API

### `POST /search`

The body is the clip's rows: `(hash, time)` pairs, each two little-endian
`u32`s, 8 bytes a row. The query string may set:

| Parameter | Default | |
|---|---|---|
| `floor` | `vote_floor(rows, 16, 0.02)` | `min_total_votes`, raised to `--min-floor` |
| `max_times` | 64 | times kept per query hash; 0 keeps all |
| `fanout` | 64 | postings per `(hash, reference)` that vote; 0 lets all vote |
| `offset_tolerance` | 2 | bins around the best Δ left out of the noise |
| `min_noise_bins` | 10 | fewer noise bins report zero noise statistics |

An `x-deadline-ms` header can shorten the deadline, never extend it.

```json
{
  "generation": 7,
  "version": 3,
  "candidates": [
    {"reference": 42, "total_votes": 812, "delta": 1200, "votes": 655,
     "first_time": 3, "last_time": 2980, "noise_bins": 41,
     "noise_mean": 3.1, "noise_std_dev": 1.4, "noise_max": 9}
  ]
}
```

`reference` is the catalog's own id. `generation` is the manifest
generation searched (`null` for a snapshot); `version` counts the loads
since the server started.

| Status | When |
|---|---|
| 200 | candidates, possibly none |
| 400 | a body that is not whole pairs, an unknown parameter, a bad header |
| 413 | a body over `--max-body` |
| 422 | the search refused: too many votes, or a vote total overflowed |
| 503 | not ready (starting or draining), or the queue is full (`retry-after: 1`) |
| 504 | the deadline passed |

Every error body is `{"error": "..."}`.

### Health and metrics

- `GET /healthz`: 200 while the process runs (liveness).
- `GET /readyz`: 200 once a catalog is loaded, 503 while draining
  (readiness).
- `GET /status`: the catalog served as JSON (generation, version,
  postings, references, segments, heap bytes, queued searches).
- `GET /metrics`: Prometheus text: searches by outcome, request and search
  latency histograms, queued searches, reloads and their failures, sync
  failures, and the catalog's gauges.

## A Python client

```python
import httpx
import numpy as np

client = httpx.Client(base_url="http://search-node:8080", timeout=2.0)

def search(rows: np.ndarray, **params) -> list[dict]:
    """rows: an (n, 2) array of (hash, time)."""
    body = np.ascontiguousarray(rows, dtype="<u4").tobytes()
    response = client.post("/search", content=body, params=params,
                           headers={"x-deadline-ms": "500"})
    response.raise_for_status()
    return response.json()["candidates"]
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

- Point the readiness probe at `/readyz` and the liveness probe at
  `/healthz`. Set `--drain-ms` a little longer than your load balancer
  takes to notice an unready node, so a rolling restart drops no searches.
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
