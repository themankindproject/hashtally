# The image of the network-fault tests (server/tests/faults): the release
# server built on the host, and what a fault needs inside the container: tc
# (netem) and iptables, which the driver runs with `docker exec`. The server
# links glibc 2.34 at most, which bookworm has. The build context is a
# directory the driver makes: this file and the binary.
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends iproute2 iptables \
 && rm -rf /var/lib/apt/lists/*
COPY hashtally-server /usr/local/bin/hashtally-server
ENTRYPOINT ["hashtally-server"]
