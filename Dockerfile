# syntax=docker/dockerfile:1.7
# VerityDB multi-stage image (FTTDB-P12-01 rev 1.0).
# Pin exact digest when building in a release environment with Docker access.
# NOTE: Container runtime verification in this development environment is BLOCKED
# (Docker engine is not installed on the Windows host or WSL2 guest).

FROM golang:1.27-bookworm AS builder

WORKDIR /src

# Copy module declarations first for deterministic layer caching.
COPY go.mod ./
RUN go mod verify

# Copy repository source (filtered strictly by .dockerignore).
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY pkg/ ./pkg/

# Build static Linux binaries with -trimpath and zero test-only fault hooks.
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -o /out/verityd ./cmd/verityd && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -o /out/verityctl ./cmd/verityctl && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -o /out/veritycluster ./cmd/veritycluster

# Minimal non-root static runtime image with zero shell, curl, or build toolchain.
FROM gcr.io/distroless/static-debian12:nonroot AS runtime

COPY --from=builder /out/verityd /usr/local/bin/verityd
COPY --from=builder /out/verityctl /usr/local/bin/verityctl
COPY --from=builder /out/veritycluster /usr/local/bin/veritycluster
COPY --chown=65532:65532 configs/cluster.compose.example.json /etc/veritydb/cluster.json

# Non-root numeric UID/GID matching distroless nonroot.
USER 65532:65532

# Peer RPC port (internal bridge network ONLY — never publish on host) and client HTTP port.
EXPOSE 17000 18000

# Passive local readiness probe (no logged read barrier, no shell/curl dependency).
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=3 \
  CMD ["/usr/local/bin/verityd", "health", "--addr", "127.0.0.1:18000", "--timeout-ms", "2000"]

# Exec-form entrypoint ensures SIGTERM reaches verityd directly for graceful shutdown.
ENTRYPOINT ["/usr/local/bin/verityd"]
CMD ["--help"]
