# syntax=docker/dockerfile:1
# One Dockerfile for both services: pick which binary to build with
#   docker build --build-arg SERVICE=producer .
#
# Stage 1 compiles with the full Go toolchain; stage 2 ships only the binary,
# so the runtime image is small and has no compiler, shell or package manager.

ARG GO_VERSION=1.27.4

FROM golang:${GO_VERSION}-trixie AS build
ARG SERVICE
WORKDIR /src

# Download modules first so this layer is cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY cmd ./cmd
COPY internal ./internal

# confluent-kafka-go wraps librdkafka (C), so cgo must be on. The bundled static
# librdkafka targets glibc, which is why the runtime image below is Debian-based.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    test -n "$SERVICE" && \
    CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM gcr.io/distroless/base-debian13:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
