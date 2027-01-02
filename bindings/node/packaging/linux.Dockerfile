# Builds the Linux binaries against glibc 2.28, the oldest that Node.js 22 supports.
# Binaries built on a newer system would not load on an older one. From the
# repository root:
#   docker build -f bindings/node/packaging/linux.Dockerfile --output bindings/node/build .
FROM golang:1.27.5-bookworm AS go
FROM node:22-bookworm-slim AS node

FROM almalinux:8 AS build
RUN dnf install -y -q gcc glibc-devel
COPY --from=go /usr/local/go /usr/local/go
COPY --from=node /usr/local/include/node /usr/local/include/node
ENV PATH=/usr/local/go/bin:$PATH NODE_INCLUDE=/usr/local/include/node
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN bindings/node/build.sh

FROM scratch
COPY --from=build /src/bindings/node/build/orisun.node /src/bindings/node/build/liborisun.so /
