---
title: Go Embedding
description: Start, configure, and stop an Orisun store inside a Go application.
---

Orisun runs inside your Go process. [Getting Started](../getting-started) has a
complete program, and the [Store API](../api/eventstore) lists every call. This
page covers how the store fits into an application.

Go is the only supported host language today. Applications in other languages can
stay on the `0.18.0` server and its clients.

## Choose a package

- `embedded/postgres` links the PostgreSQL backend.
- `embedded/sqlite` links the SQLite backend.

Neither pulls in the other backend. Pin an exact version or revision in `go.mod`.

## Configure

`config.LoadConfig` reads the `ORISUN_` [environment variables](../operations/configuration)
and fills in defaults. You can also set fields in code:

```go
cfg, err := config.LoadConfig()
if err != nil {
	return err
}
cfg.Sqlite.Dir = "/var/lib/myapp/events"
cfg.Nats.StoreDir = "/var/lib/myapp/nats"

store, err := sqlite.Start(ctx, cfg, logging.InitializeDefaultLogger(cfg.Logging))
```

The store stops when `ctx` is canceled, so pass a context that lives as long as
the application, not one from a request.

Share one store across the whole process. It is safe for concurrent use, and
concurrent saves are grouped into shared commits.

## NATS

Orisun uses NATS to wake subscriptions and to hold leases. By default each store
starts an embedded NATS server in your process. It listens on port `4224` on every
interface and does not ask for credentials, so firewall that port. Two stores on
one machine need different ports; set `cfg.Nats.Port` to `-1` to pick a free one.

To use a NATS server you already run, with JetStream enabled, pass it to `Start`.
Orisun then opens no port of its own:

```go
store, err := sqlite.Start(ctx, cfg, logger, sqlite.WithNATSURL("nats://localhost:4222"))
store, err := sqlite.Start(ctx, cfg, logger, sqlite.WithNATSConnection(conn))
store, err := sqlite.Start(ctx, cfg, logger, sqlite.WithJetStream(js))
```

`embedded/postgres` has the same options. `store.NATSConnection()` and
`store.JetStream()` return whichever connection the store uses.

## Several processes

With PostgreSQL, any number of processes may open the same database. They share
boundaries, subscription leases, and consistency checks. Connect them through one
NATS server or cluster so that a commit in one process promptly wakes
subscriptions in the others. See [Deployment](../operations/deployment#several-processes).

SQLite supports one process at a time. `Start` refuses a configuration with NATS
clustering enabled.

## Startup

`Start` returns once the boundaries already in the catalog are installed. It
upgrades storage from `0.13.0` and later; see the
[upgrade policy](../operations/upgrading-event-envelope).

:::warning
With PostgreSQL, a failure while connecting to the database or preparing its
schema ends the whole process instead of returning an error from `Start`. Check
that the database is reachable first if your application must survive that.
:::

## Shutdown

Close the store before the process exits:

```go
store.Close()                     // embedded/sqlite
store.Close(context.Background()) // embedded/postgres
```

`Close` stops subscriptions and background work and closes the NATS resources that
Orisun created. It does not close a connection you passed in.
