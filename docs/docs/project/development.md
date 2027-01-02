---
title: Development
description: Build, test, and document Orisun.
---

## Requirements

- Go 1.27.5+
- Docker for integration tests
- `task` for optional development workflows
- Bun 1.3.13 for the documentation site

## Common Commands

```bash
go test ./...
go build ./...
go fmt ./...
go vet ./...
```

`task --list` shows shortcuts for these. `docker compose up -d` starts a PostgreSQL
database on port `5434`; set `ORISUN_PG_PASSWORD=password@1` to use it.

Tests that run complete stores, including a three-node cluster, are in
`internal/e2e`. See [Benchmarks](../operations/benchmarks.mdx) for performance
tests.

Check that the backends stay separate and that no gRPC or protobuf dependency
returns:

```bash
./scripts/verify_embedded_dependencies.sh
```

## Node.js package

`bindings/node` wraps the C library in `bindings/c`. Building needs Node.js 22 and a C
compiler:

```bash
cd bindings/node
npm run build
npm test
```

Set `ORISUN_TEST_POSTGRES` to run the store tests on PostgreSQL as well, for example
`{"host":"127.0.0.1","port":5434,"database":"orisun","user":"postgres","password":"password@1"}`.

The Node.js workflow packs the binaries for every system, then installs and tests those
packages. It does not publish them.

## Documentation

Run the documentation site locally:

```bash
cd docs
bun install
bun run start
```

Build the static site:

```bash
cd docs
bun run build
```

The GitHub Pages workflow runs the same frozen install and build:

```bash
bun install --frozen-lockfile
bun run build
```
