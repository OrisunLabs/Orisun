---
id: getting-started
title: Getting Started
description: Embed Orisun in a Go application, create a boundary, and save the first event.
slug: /getting-started
---

Orisun is an event database that runs inside your application. You import a Go
package, start a store, and call it directly. There is no Orisun server to
deploy and no network API between your code and the store.

:::note
These pages describe the unreleased version. Release `0.18.0` and earlier also
ran as a standalone gRPC server with client libraries. If you use that server,
select your release in the version menu, and see
[Moving from the server](./operations/moving-from-the-server) before upgrading.
:::

This page uses Go. For Node.js, start with [Node.js Embedding](./embedding/node).

## Before you start

You need Go 1.27.5 or later. Add the module at the revision you intend to run:

```bash
go get 'github.com/OrisunLabs/Orisun@<revision>'
```

## Choose a backend

| Backend | Package | Best for | Multiple processes |
| --- | --- | --- | --- |
| SQLite | `embedded/sqlite` | One process with no separate database | No |
| PostgreSQL | `embedded/postgres` | Several processes sharing one log, or database-managed operations | Yes |

Each package links only its own backend. Both stores have the same methods, so
you can start with SQLite and move to PostgreSQL later.

## Run with SQLite

This program starts a store, creates the `orders` boundary, saves one event, and
reads it back:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/embedded/sqlite"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
)

func main() {
	ctx := context.Background()

	cfg, err := config.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	store, err := sqlite.Start(ctx, cfg, logging.InitializeDefaultLogger(cfg.Logging))
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	if err := ensureBoundary(ctx, store, boundary.Definition{
		Name:        "orders",
		Description: "Order events",
		Placement:   boundary.Placement{Backend: "sqlite", Namespace: "orders"},
	}); err != nil {
		log.Fatal(err)
	}

	position, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{
		EventType: "OrderPlaced",
		Data:      map[string]any{"customer_id": "c-1", "amount": 45},
		Metadata:  map[string]any{"source": "checkout"},
	}}, "orders", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("saved at", *position)

	events, err := store.GetEvents(ctx, &orisun.GetEventsRequest{Boundary: "orders", Count: 100})
	if err != nil {
		log.Fatal(err)
	}
	for _, event := range events {
		fmt.Println(event.EventType, event.Data)
	}
}

// ensureBoundary creates a boundary unless it exists, then waits until this
// process can use it.
func ensureBoundary(ctx context.Context, store *sqlite.Store, definition boundary.Definition) error {
	_, err := store.CreateBoundary(ctx, definition)
	if err != nil && eventstore.CodeOf(err) != eventstore.CodeAlreadyExists {
		return err
	}
	for store.RequireBoundaryActive(definition.Name) != nil {
		current, err := store.GetBoundary(ctx, definition.Name)
		if err != nil {
			return err
		}
		if current.Status == boundary.StatusFailed {
			return fmt.Errorf("provision %s: %s", definition.Name, current.LastError)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}
```

Run it:

```bash
go run .
```

```text
saved at {1 1}
OrderPlaced {"amount":45,"customer_id":"c-1"}
```

Running it again adds another event, because this save is unconditional. Data is
kept in `./data/orisun` unless you change
[`ORISUN_SQLITE_DIR` and `ORISUN_NATS_STORE_DIR`](./operations/configuration).

What the program does:

- `config.LoadConfig` reads `ORISUN_` environment variables and fills in defaults.
  You can also set fields on the returned value.
- `sqlite.Start` opens storage and starts an embedded NATS server in the same
  process. It opens no network port.
- `CreateBoundary` records the definition and returns before storage is ready.
  `ensureBoundary` waits for this process to finish installing it.
- `SaveEventsV2` with `nil` observations is an unconditional append. Commands that
  read before writing should pass what they read; the [Tutorial](./tutorial)
  builds that loop.

## Run with PostgreSQL

Start a database:

```bash
docker run --rm -p 5434:5432 \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=orisun \
  postgres:17-alpine
```

Then change three things in the program:

```go
import "github.com/OrisunLabs/Orisun/embedded/postgres"

store, err := postgres.Start(ctx, cfg, logging.InitializeDefaultLogger(cfg.Logging))
defer store.Close(context.Background())

// PostgreSQL places a boundary in a schema, which several boundaries may share.
Placement: boundary.Placement{Backend: "postgres", Namespace: "public"},
```

The defaults match the container above. For another database, set
`ORISUN_PG_HOST`, `ORISUN_PG_PORT`, `ORISUN_PG_USER`, `ORISUN_PG_PASSWORD`, and
`ORISUN_PG_NAME`. Orisun creates its own schemas and tables; the database itself
must exist.

## Next steps

- Build a command with a consistency check in the [Tutorial](./tutorial).
- Learn the model in [Command Context Consistency](./concepts/command-context-consistency).
- Look up calls in the [Store API](./api/eventstore).
- Plan production settings with [Deployment](./operations/deployment).
