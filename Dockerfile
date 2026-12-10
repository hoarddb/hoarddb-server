# syntax=docker/dockerfile:1
# Base image decision. Both stages are digest-pinned: a tag can be re-pointed
# upstream, so a tag alone makes a build irreproducible and lets a retag change
# what ships without a diff here.
#   runtime  alpine:3.24      supported Alpine (a release is maintained for about
#                             two years; 3.20 left support in April 2026).
#   builder  golang:1.26-alpine, whose toolchain matches go.mod; it never ships.
# Why Alpine and not distroless static: `docker exec` into a node to debug is
# how developers find a problem at 3am, and a multi-node setup usually needs a
# shell to install each node's key before the first start. Distroless would drop
# the shell, busybox and apk, a smaller attack surface, at the price of both of
# those. The runtime stage runs as uid 1000 either way.
# Bump process: `docker buildx imagetools inspect alpine:3.24` (and the golang
# tag), paste the new "Digest:" after the @, and rebuild. Do this monthly and on
# every Alpine security advisory for musl, busybox or ca-certificates.

# ---- Build stage ----
# --platform=$BUILDPLATFORM pins this stage to the *host* architecture even
# under a multi-platform `buildx build --platform linux/amd64,linux/arm64`,
# so the Go compiler always runs natively (no QEMU emulation for the build
# itself) and cross-compiles via GOOS/GOARCH instead — CGO_ENABLED=0 and pure
# Go (Badger included) make that the fast path. TARGETOS/TARGETARCH
# are buildx-populated automatically from the --platform value; only the
# final stage below needs emulation (or a native runner) to execute the
# resulting binary's architecture.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine@sha256:9ce231b28998b32e116927c61aa5c406183061d4f3f2d61b292c88e7f6bdf7ca AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /src
COPY go.mod go.sum ./
# go.mod replaces Badger with the patched copy in third_party/ (see
# third_party/README.md); go mod download reads its go.mod,
# so it has to be in place first.
COPY third_party/ ./third_party/
# Every module in go.mod is public, so the download needs no credential. git
# stays installed for the go command's direct fetch, which it falls back to
# when the module proxy does not have a module.
RUN go mod download

COPY . ./
ARG VERSION=devel
ARG COMMIT=
ARG BUILD_DATE=
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-s -w -X github.com/hoarddb/hoarddb-server/version.Version=${VERSION} -X github.com/hoarddb/hoarddb-server/version.Commit=${COMMIT} -X github.com/hoarddb/hoarddb-server/version.BuildDate=${BUILD_DATE}" -o /hoarddb-server ./cmd/server
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-s -w -X github.com/hoarddb/hoarddb-server/version.Version=${VERSION} -X github.com/hoarddb/hoarddb-server/version.Commit=${COMMIT} -X github.com/hoarddb/hoarddb-server/version.BuildDate=${BUILD_DATE}" -o /hoarddb ./cmd/cli

# Copy licence files from the repo root (from builder's /src/.. scope).
# These are needed at runtime to satisfy the BSL 1.1 "conspicuously display"
# requirement and to provide third-party licence attribution.
COPY LICENSE /licenses/hoardDB/LICENSE
COPY THIRD-PARTY-LICENSES.txt /licenses/hoardDB/THIRD-PARTY-LICENSES.txt
COPY NOTICE /licenses/hoardDB/NOTICE

# ---- Runtime stage ----
FROM alpine:3.24@sha256:294b683cb724975bec92580e1e685676bd4b50bda910ddb8c51d4cabeaec77e6

RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -g 1000 hoarddb && \
    adduser -u 1000 -G hoarddb -s /bin/sh -D hoarddb

COPY --from=builder /hoarddb-server /usr/local/bin/hoarddb-server
COPY --from=builder /hoarddb /usr/local/bin/hoarddb
COPY --from=builder /licenses /licenses

# Data directory. The code default is ./data (portable); the image
# pins /data explicitly so container data keeps landing on the volume.
ENV HOARDDB_DATA_DIR=/data
# Build-time assertion: the image keeps /data even though the code default is
# portable. Fails the build if the ENV is dropped.
RUN test "$HOARDDB_DATA_DIR" = "/data"
RUN mkdir -p /data && chown hoarddb:hoarddb /data

# The binary listens on loopback by default, and loopback inside a
# container is unreachable through `docker run -p`. The image therefore opts in
# to every interface, as the MongoDB and PostgreSQL images do; what is
# reachable from outside is decided by which ports you publish. A clustered
# node overrides HOARDDB_LISTEN with its own address.
ENV HOARDDB_LISTEN=0.0.0.0:4433
ENV HOARDDB_TCP_LISTEN=0.0.0.0:7433
ENV HOARDDB_METRICS_LISTEN=0.0.0.0:9433

# A container is never asked for its root password and never generates one:
# the first start refuses until it is given HOARDDB_ROOT_PASSWORD (or
# HOARDDB_ROOT_PASSWORD_FILE), and only the password's hash is kept, in
# /data/ring (the cluster's state). An image cannot carry a password: one baked in here would
# be known to everyone who pulls it.
#   docker run -e HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' -p 7433:7433 hoarddb
ENV HOARDDB_REQUIRE_ROOT_PASSWORD=true

USER hoarddb
WORKDIR /data

# 7433 is the client/driver port (config.DefaultConfig().TCP.Listen), and
# `docker run -p 7433:7433` is all a single node needs. 4434 (the port of
# HOARDDB_LISTEN plus one) is the node-to-node listener, which every node
# binds. Every node is a cluster member and binds its peer listener on 4433
# (HOARDDB_CLUSTER_LISTEN, by default HOARDDB_LISTEN); 4433 is not listed
# because peers reach it on the network the nodes share, not through a
# published port. Publish it only when a node outside your Docker network
# must reach this one, on an address you choose.
# The metrics endpoint (9433, on by default inside the image) is not listed
# either: a container's `-p` reaches any port a process binds, and publishing it
# is the operator's decision.
EXPOSE 7433 4434

ENTRYPOINT ["hoarddb-server"]
