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
# A new Docker named volume takes the owner of the image directory it is
# mounted on, so /data must already belong to the runtime user.
RUN mkdir -p /out/data

# Static binary: no shell, package manager or libc.
FROM gcr.io/distroless/static-debian13
COPY --from=build /out/coordinator /coordinator
COPY --from=build --chown=10001:10001 /out/data /data
# The same uid the Kubernetes manifests run as (runAsUser and fsGroup 10001).
USER 10001:10001
ENV DATA_DIR=/data
VOLUME ["/data"]
EXPOSE 8000
ENTRYPOINT ["/coordinator"]
