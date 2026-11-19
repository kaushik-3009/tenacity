#!/bin/sh
# Local Postgres for development and the Postgres backend's tests/benchmarks
# (ADR-0024). Bound to 127.0.0.1 only, with trust auth: no credentials.
#   TENACITY_TEST_POSTGRES='postgres://tenacity@127.0.0.1:55432/tenacity?sslmode=disable'
set -e
docker run -d --name tenacity-pg --memory 1g \
  -e POSTGRES_USER=tenacity -e POSTGRES_DB=tenacity -e POSTGRES_HOST_AUTH_METHOD=trust \
  -p 127.0.0.1:55432:5432 postgres:17 "$@"
