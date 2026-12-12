#!/bin/sh
# A local S3-compatible server for the S3 half of tests/archive.rs and the
# archive_throughput example: VersityGW (Apache-2.0, a 125 MB image) with
# its posix backend, in Docker. No test touches real AWS.
#
#   eval "$(sh tests/s3-local.sh start)"   # starts it and exports the test settings
#   cargo test --locked --test archive
#   sh tests/s3-local.sh stop
#
# The data lives in a Docker volume that `stop` removes. Settings (environment):
# HASHTALLY_S3_PORT (19070), HASHTALLY_S3_CONTAINER (hashtally-test-s3),
# HASHTALLY_S3_IMAGE (ghcr.io/versity/versitygw:v1.12.0), which others of
# the same kind can replace: the suite passed on RustFS as well.
set -eu

port=${HASHTALLY_S3_PORT:-19070}
name=${HASHTALLY_S3_CONTAINER:-hashtally-test-s3}
image=${HASHTALLY_S3_IMAGE:-ghcr.io/versity/versitygw:v1.12.0}
access=hashtally
secret=hashtally-test-secret
bucket=hashtally-test
endpoint=http://127.0.0.1:$port

case "${1:-}" in
start)
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker volume rm -f "$name-data" >/dev/null 2>&1 || true
    docker run -d --name "$name" -p "127.0.0.1:$port:7070" -v "$name-data:/data" \
        -e ROOT_ACCESS_KEY="$access" -e ROOT_SECRET_KEY="$secret" \
        "$image" posix /data >/dev/null
    # Up when it answers anything at all, then make the bucket.
    tries=0
    until [ "$(curl -s -o /dev/null -w '%{http_code}' "$endpoint/" || true)" != 000 ]; do
        tries=$((tries + 1))
        if [ "$tries" -ge 60 ]; then
            echo "s3-local: no answer from $endpoint after 30 s" >&2
            docker logs "$name" >&2 || true
            exit 1
        fi
        sleep 0.5
    done
    code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
        --user "$access:$secret" "$endpoint/$bucket")
    if [ "$code" != 200 ]; then
        echo "s3-local: creating the bucket gave HTTP $code" >&2
        docker logs "$name" >&2 || true
        exit 1
    fi
    echo "s3-local: $name serves $endpoint, bucket $bucket" >&2
    echo "export HASHTALLY_TEST_S3_ENDPOINT=$endpoint"
    echo "export HASHTALLY_TEST_S3_ACCESS_KEY=$access"
    echo "export HASHTALLY_TEST_S3_SECRET_KEY=$secret"
    echo "export HASHTALLY_TEST_S3_BUCKET=$bucket"
    ;;
stop)
    docker rm -f "$name" >/dev/null
    docker volume rm -f "$name-data" >/dev/null
    echo "s3-local: $name removed" >&2
    ;;
*)
    echo "usage: sh tests/s3-local.sh start|stop" >&2
    exit 2
    ;;
esac
