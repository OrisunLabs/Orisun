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
