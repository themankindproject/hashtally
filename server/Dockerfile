# The search server, built from the repository root:
#
#   docker build -f server/Dockerfile -t hashtally-server .
#   docker run -p 8080:8080 -v /data/catalog:/catalog:ro hashtally-server --dir /catalog
#
# The AVX2 kernels are chosen at run time, so one image serves every x86-64
# host.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cd server \
 && cargo build --release --locked \
 && cp target/release/hashtally-server /hashtally-server

FROM debian:bookworm-slim
COPY --from=build /hashtally-server /usr/local/bin/hashtally-server
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["hashtally-server", "--listen", "0.0.0.0:8080"]
