# syntax=docker/dockerfile:1
# Usage: docker build --build-arg SERVICE=producer|consumer|api .

ARG GO_VERSION=1.27.4

FROM golang:${GO_VERSION}-trixie AS build
ARG SERVICE
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY cmd ./cmd
COPY internal ./internal

# librdkafka is C, so cgo is on; it needs glibc, hence a Debian runtime image.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    test -n "$SERVICE" && \
    CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM gcr.io/distroless/base-debian13:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
