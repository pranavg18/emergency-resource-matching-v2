# Build from the repository root (the Go module is shared by both binaries):
#   docker build -t emergency/coordinator -f cmd/coordinator/Dockerfile .
FROM golang:1.27-alpine AS build
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY internal internal
COPY cmd/coordinator cmd/coordinator
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator

# Static binary: no shell, package manager or libc.
FROM gcr.io/distroless/static-debian13
COPY --from=build /out/coordinator /coordinator
# The same uid the Kubernetes manifests run as (runAsUser 10001).
USER 10001:10001
EXPOSE 8000
ENTRYPOINT ["/coordinator"]
