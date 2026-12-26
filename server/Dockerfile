# syntax=docker/dockerfile:1
# The service, built from the repository root:
#
#   docker build -f server/Dockerfile -t hashtally-server .
#
# Serve a catalog directory, or build one offline from an export:
#
#   docker run -p 8080:8080 -v /data/catalog:/catalog:ro \
#       -v /run/hashtally:/run/hashtally:ro hashtally-server \
#       --listen 0.0.0.0:8080 --dir /catalog \
#       --tls-cert /run/hashtally/node.pem --tls-key /run/hashtally/node-key.pem \
#       --tokens /run/hashtally/tokens
#
# The node serves TLS and checks tokens; it does not start without a
# certificate, its key and a tokens file (the files are the deployment's: the
# README's Security section says what they hold and how they are rotated).
#   docker run -v /data:/data hashtally-server \
#       import --from /data/export.rowbinary --dir /data/catalog
#
# The AVX2 kernels are chosen at run time, so one image serves every x86-64
# host. TLS to S3 carries its own root certificates (webpki-roots), so the
# runtime image needs no CA bundle.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
# The registry and the build directory are cache mounts: a rebuild after a
# source change recompiles the workspace, not every dependency.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/server/target \
    cd server \
 && cargo build --release --locked \
 && cp target/release/hashtally-server /hashtally-server

FROM debian:bookworm-slim
COPY --from=build /hashtally-server /usr/local/bin/hashtally-server
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["hashtally-server"]
CMD ["--help"]
