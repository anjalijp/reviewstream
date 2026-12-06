#!/usr/bin/env bash
# Runs the database integration tests against a throwaway Postgres on its own
# Docker network. Nothing is published to the host and everything is removed after.
set -euo pipefail

GO_IMAGE=${GO_IMAGE:-golang:1.27.4-trixie}
NET=rs-test
PG=rs-test-postgres

cleanup() {
  docker rm -f "$PG" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create "$NET" >/dev/null
# trust auth: no password needed for a private, short-lived test database.
docker run -d --name "$PG" --network "$NET" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19-alpine >/dev/null

echo "waiting for postgres..."
# Check over TCP: during first-start setup Postgres only listens on a local socket.
until docker exec "$PG" pg_isready -q -h 127.0.0.1 -U postgres; do sleep 1; done

docker run --rm --network "$NET" \
  -v "$PWD":/src -w /src -v rs-gomod:/go/pkg/mod -v rs-gobuild:/root/.cache/go-build \
  -e TEST_DATABASE_URL="postgres://postgres@$PG:5432/postgres?sslmode=disable" \
  "$GO_IMAGE" go test -race -count=1 -v ./internal/database/
