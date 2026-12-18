"""Plain httpx and NumPy against a hashtally-server: a search with a preset and
an override, a search with a deadline, a lookup by key, and the retry rule.

    HASHTALLY_CA=ca.pem HASHTALLY_SEARCH_TOKEN=... \
        python examples/client.py [NODE_URL ...]   # default https://127.0.0.1:8080

A node speaks TLS and takes tokens. HASHTALLY_CA is the PEM file of the authority
that signed the node's certificate; the client trusts that and nothing else, and
speaks TLS 1.3 only. HASHTALLY_SEARCH_TOKEN is a token of the `search` role, which
searches and lookups take; it is sent as `authorization: Bearer ...` and is read
from the environment, never from the command line, where other users see it.

It expects the demo catalog (`cargo run --example demo_catalog -- DIR`) served
with `--config examples/demo.toml`; `sh examples/run-client.sh` builds it, makes
credentials, starts a node and runs this against it. Each step checks its
answer, so the script fails when a node answers otherwise. Several NODE_URLs are
several nodes of one group: a retry goes to the next one.
"""

import os
import ssl
import sys
import time

import httpx
import numpy as np


# The demo catalog has three references. Reference k has the key
# 00000000-0000-4000-8000-00000000000k and 400 rows: row i is the hash below
# at time 100 + 30 i (the formula of examples/demo_catalog.rs).
def demo_key(k: int) -> str:
    return f"00000000-0000-4000-8000-{k:012x}"


def demo_rows(k: int) -> np.ndarray:
    i = np.arange(400, dtype=np.uint64)
    hashes = (i * 2654435761 + (k + 1) * 0x9E3779B9) % 2**32
    return np.column_stack((hashes, 100 + 30 * i))


def demo_clip(k: int) -> np.ndarray:
    """The last 300 rows of reference k, heard 40 time units earlier."""
    clip = demo_rows(k)[100:].copy()
    clip[:, 1] -= 40
    return clip


def tls_context(ca_file: str) -> ssl.SSLContext:
    """TLS 1.3 that trusts the authority in ca_file and no other."""
    context = ssl.create_default_context(cafile=ca_file)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


class Client:
    """One httpx client, reused so that connections stay open."""

    def __init__(self, nodes: list[str], ca_file: str, token: str, timeout: float = 2.0):
        self.nodes = [node.rstrip("/") for node in nodes]
        self.http = httpx.Client(
            timeout=timeout,
            verify=tls_context(ca_file),
            headers={"authorization": f"Bearer {token}"},
        )

    def request(self, method: str, path: str, attempts: int = 4, **kwargs) -> httpx.Response:
        """Send a request, applying the one retry rule: on a 503 or a connection
        error, try again, on the next node (another node is fine). Anything else
        is the answer, a 504 included: a search too slow for its deadline would
        be too slow again, and a 401 or 403 would be the same on any node: a
        token the nodes do not have, or one of another role."""
        outcome = None
        for attempt in range(attempts):
            node = self.nodes[attempt % len(self.nodes)]
            try:
                response = self.http.request(method, node + path, **kwargs)
            except (httpx.NetworkError, httpx.ConnectTimeout, httpx.RemoteProtocolError) as e:
                outcome, wait = repr(e), 0.1 * 2**attempt
            else:
                if response.status_code != 503:
                    return response
                outcome, wait = "503 " + response.text, float(response.headers.get("retry-after", 1))
            print(f"  retrying after {outcome}")
            if attempt + 1 < attempts:
                time.sleep(min(wait, 5.0))
        raise RuntimeError(f"{method} {path}: gave up after {attempts} attempts: {outcome}")

    def search(
        self,
        rows: np.ndarray,
        preset: str | None = None,
        deadline_ms: int | None = None,
        **options: int,
    ) -> list[dict]:
        """The candidates for rows, an (n, 2) array of (hash, time). preset names
        a set of options from the node's configuration; options (min_total_votes,
        min_best_votes, fanout, offset_tolerance, min_noise_bins, max_times)
        replace the preset's. deadline_ms can only shorten the node's deadline."""
        params = {k: v for k, v in {"preset": preset, **options}.items() if v is not None}
        headers = {} if deadline_ms is None else {"x-deadline-ms": str(deadline_ms)}
        response = self.request(
            "POST",
            "/v1/search",
            # Two little-endian u32s a row. JSON-encoding thousands of numbers
            # can take longer than the search.
            content=rows.astype("<u4").tobytes(),
            params=params,
            headers=headers,
        )
        response.raise_for_status()
        return response.json()["candidates"]  # each has "key", a UUID string

    def lookup(self, key: str) -> dict | None:
        """Whether the key is live, its version and its rows; None if unknown."""
        response = self.request("GET", f"/v1/refs/{key}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()


def main(nodes: list[str]) -> None:
    ca_file, token = os.environ.get("HASHTALLY_CA"), os.environ.get("HASHTALLY_SEARCH_TOKEN")
    if not ca_file or not token:
        sys.exit("set HASHTALLY_CA (the authority's PEM file) and HASHTALLY_SEARCH_TOKEN")
    client = Client(nodes, ca_file, token)

    print("a call without the token is refused")
    bare = httpx.Client(timeout=2.0, verify=tls_context(ca_file))
    refused = bare.post(nodes[0].rstrip("/") + "/v1/search", content=b"")
    assert refused.status_code == 401, refused
    print(f"  401 {refused.json()['error']}")

    print("lookup by key")
    found = client.lookup(demo_key(1))
    assert found and found["live"] and found["rows"] == 400, found
    print(f"  {found['key']}: live, version {found['version']}, {found['rows']} rows")
    assert client.lookup(demo_key(9)) is None
    print(f"  {demo_key(9)}: unknown")

    print("search, with the default preset")
    candidates = client.search(demo_clip(2))
    assert [c["key"] for c in candidates] == [demo_key(2)], candidates
    best = candidates[0]
    print(f"  {best['key']}: {best['votes']} votes at delta {best['delta']}")
    assert best["delta"] == 40 and best["votes"] == 300

    print("search, with a preset and an override")
    candidates = client.search(demo_clip(0), preset="loose", fanout=16)
    assert [c["key"] for c in candidates] == [demo_key(0)], candidates
    print(f"  loose, fanout=16: {candidates[0]['key']}")
    # An option no reference reaches: the override is in force.
    assert client.search(demo_clip(0), preset="loose", min_best_votes=400) == []
    print("  loose, min_best_votes=400: nothing reaches it")

    print("search, with a deadline")
    assert client.search(demo_clip(1), deadline_ms=500)
    print("  500 ms: answered")
    response = client.request(
        "POST", "/v1/search", content=demo_clip(1).astype("<u4").tobytes(),
        headers={"x-deadline-ms": "0"},
    )
    assert response.status_code == 504, response
    print(f"  0 ms: {response.status_code} {response.json()['error']}")

    print("the retry rule: the first node refuses connections")
    retrying = Client(["https://127.0.0.1:1", *nodes], ca_file, token)
    found = retrying.lookup(demo_key(0))
    assert found and found["live"], found
    print(f"  answered by the next node: {found['key']} is live")

    print("ok")


if __name__ == "__main__":
    main(sys.argv[1:] or ["https://127.0.0.1:8080"])
