---
title: Moving from the Server
description: Replace the gRPC server and its clients with an embedded store.
---

The release after `0.18.0` removes the standalone server. Orisun is now a library
that runs inside your application, in [Go](../embedding/go) or
[Node.js](../embedding/node).

## What is removed

- the gRPC API, its reflection and health services, and the protobuf definitions
- the `orisun-pg` and `orisun-sqlite` binaries and the Docker images
- the Go, Node.js, and Java clients, which cannot talk to an embedded store
- OpenTelemetry export, pprof, and RPC metrics, which the server set up; the host
  application now owns these
- `GetEventCount`, `Ping`, and `GetServerInfo`

Applications in other languages, or that need a network API, should stay on
`0.18.0`.

## What stays the same

Event data, positions, boundaries, indexes, and consistency rules are unchanged.
An embedded store opens the same PostgreSQL database or SQLite files that the
`0.18.0` server used. Saved consumer positions stay valid.

## Replace client calls

These are the Go calls. [Node.js Embedding](../embedding/node) covers the Node.js
ones.

| Client call | Embedded store |
| --- | --- |
| `SaveEventsV2` | [`SaveEventsV2`](../api/eventstore#saveeventsv2) |
| `GetEvents` | [`GetEvents`](../api/eventstore#getevents) |
| `GetLatestByCriteria` | [`GetLatestByCriteria`](../api/eventstore#getlatestbycriteria) |
| `SubscribeToEvents` | [`SubscribeToEvents`](../api/eventstore#subscribetoevents), which blocks and stops on a handler error |
| `GetWriteContext` | [`GetWriteContext`](../api/eventstore#getwritecontext) |
| `CreateIndex`, `DropIndex`, `ListIndexes`, `GetIndex` | [`CreateBoundaryIndex`](../api/eventstore#createindex) and related |
| `CreateBoundary`, `GetBoundary`, `ListBoundaries` | The same names; see [Boundaries](../api/admin) |
| `OptimisticConcurrencyException` or `ALREADY_EXISTS` | `eventstore.CodeOf(err) == eventstore.CodeAlreadyExists` |

`GetEvents` no longer rejects a count outside 1 to 10,000. Zero means 1,000, and a
larger count is reduced to 10,000.

## Steps

1. Upgrade the server to `0.18.0` and confirm that every boundary is active.
2. Add an embedded store to the application, with the same `ORISUN_PG_*` or
   `ORISUN_SQLITE_*` settings and admin boundary as the server.
3. Back up the storage and the NATS directory.
4. Stop the server. SQLite files must never be open in two processes, and a running
   server would hold the subscription names your application needs.
5. Start the application. Check that `ListBoundaries` reports every boundary as
   `ACTIVE`, then that a save and a subscription work.
6. Remove the settings that no longer exist: `ORISUN_GRPC_*`, `ORISUN_ADMIN_PORT`,
   `ORISUN_OTEL_*`, `ORISUN_PPROF_*`, and `ORISUN_NATS_PORT`. They are ignored.

If you cluster embedded NATS, set `ORISUN_NATS_CLUSTER_PASSWORD` to the same value on
every node. `Start` refuses a cluster without one, and nodes cannot join servers from
`0.18.0`, which did not authenticate each other.

If several applications shared one server, each can embed a store against the same
PostgreSQL database. Every one of them then has full access to all boundaries in
it. Connect them to one NATS server so that they wake each other's subscriptions.
