#!/bin/sh
# Run examples/client.py against a node that serves a small keyed catalog:
# build the catalog, start the node on a free port, run the client, stop the
# node. The client's exit status is this script's.
#
#   sh examples/run-client.sh      (from server/; python3 with httpx and numpy)
set -eu
cd "$(dirname "$0")/.."

work=$(mktemp -d)
pid=
cleanup() {
    if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
    rm -rf "$work"
}
trap cleanup EXIT

cargo run --locked --quiet --example demo_catalog -- "$work/catalog"
cargo build --locked --quiet --bin hashtally-server
"${CARGO_TARGET_DIR:-target}/debug/hashtally-server" \
    --dir "$work/catalog" --config examples/demo.toml --listen 127.0.0.1:0 \
    >"$work/log" &
pid=$!

# The node logs the address it bound when it listens.
addr=
for _ in $(seq 1 100); do
    addr=$(sed -n 's/.*"event":"listening".*"addr":"\([^"]*\)".*/\1/p' "$work/log")
    if [ -n "$addr" ]; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then
        cat "$work/log" >&2
        echo "the node stopped" >&2
        exit 1
    fi
    sleep 0.1
done
if [ -z "$addr" ]; then
    cat "$work/log" >&2
    echo "the node did not start" >&2
    exit 1
fi

python3 examples/client.py "http://$addr"
