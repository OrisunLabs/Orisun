---
id: overview
title: What is Orisun?
description: What Orisun is, the guarantees it makes, and where to start.
slug: /
---

Orisun is an open-source event database for decisions that must stay correct as facts change. It preserves complete event history and lets applications declare the events a command depends on. Orisun commits the resulting events only if that declared context is still current, then delivers matching committed events sequentially within each subscription.

Orisun runs inside your application. You import a Go or Node.js package and call it
directly; there is no server to deploy and no network API. Release `0.18.0` and
earlier also shipped a gRPC server with client libraries. To keep using that
server, stay on `0.18.0` and select it in the version menu; to leave it, see
[Moving from the server](operations/moving-from-the-server.md).

The mechanism behind that promise is **Command Context Consistency**: commands query the exact events they depend on, and writes succeed only if that context has not changed.

It stores the event log transactionally in PostgreSQL or SQLite, and delivers committed events from backend reads with Core NATS wake-ups, including
catch-up replay and live subscriptions. Storage, consistency checks,
notification relays, and indexes ship as one library.

## Guarantees

- **Decisions scoped to real context.** A write carries every query-level observation the command depended on and commits only if all of those contexts are unchanged. You do not need to force every invariant into a single stream.
- **Content-scoped consistency checks.** Carry query-level observations into `SaveEventsV2` and save only while every context the command read is current.
- **Replay from durable progress.** Each subscription reads matching events from its backend cursor. Missed hints are recovered through a subscription-owned idle watchdog while NATS is healthy. Consumers persist their own checkpoints and handle at-least-once replay.
- **Ordered subscriptions.** Each subscription delivers matching events in ascending boundary position order.
- **Runtime boundary management.** New and imported physical boundaries are
  durable lifecycle events, provisioned without restarting the application or
  maintaining a startup boundary list.
- **Same API on every backend.** SQLite and PostgreSQL expose the
  same Go methods, so an application can change backends without changing its
  event code.

## How it works

1. **Store** events transactionally in the selected backend.
2. **Check** command consistency by querying the event subset the command depends on.
3. **Notify** subscriptions with empty, transient Core NATS boundary hints.
4. **Deliver** matching events through ordered backend reads, using subscription cursors and NATS idle watchdog hints for recovery.

## Quick start

SQLite is the fastest way to start: the event log, indexes, and embedded NATS all
run in your process, with no separate database. Follow
[Getting Started](getting-started.md#run-with-sqlite) for a complete program.

Move to PostgreSQL when several processes must share one event log, or when you
want database-managed operations. SQLite supports one process only.

## Pick your path

| Goal | Read first | Then read |
| --- | --- | --- |
| Try Orisun locally | [Getting Started](getting-started.md) | [Tutorial](tutorial.md) |
| Add Orisun to a Go service | [Go Embedding](embedding/go.md) | [Storage Backends](concepts/storage-backends.md) |
| Add Orisun to a Node.js service | [Node.js Embedding](embedding/node.md) | [Storage Backends](concepts/storage-backends.md) |
| Move an application off the gRPC server | [Moving from the server](operations/moving-from-the-server.md) | [Go Embedding](embedding/go.md) |
| Model a business invariant | [Command Context Consistency](concepts/command-context-consistency.md) | [Positions](concepts/positions.md) |
| Save, query, and subscribe | [Store API](api/eventstore.md) | [Delivery Guarantees](concepts/delivery-guarantees.md) |
| Upgrade existing storage | [Storage upgrade policy](operations/upgrading-event-envelope.md) | [Deployment](operations/deployment.md#notification-transport) |
| Create or attach boundaries | [Boundaries](api/admin.md#boundary-lifecycle) | [Boundary configuration](operations/configuration.md#boundary-management) |
| Prepare production settings | [Configuration](operations/configuration.md) | [Deployment](operations/deployment.md) |
| Debug a running node | [Troubleshooting](operations/troubleshooting.md) | [Observability](operations/observability.md) |

## When Orisun fits

Use Orisun when:

- commands need to read event history before deciding what to write,
- stale context would make an otherwise valid command unsafe,
- consistency depends on a subset of events, not always a fixed stream,
- projectors need to recover from downtime without relying only on broker retention,
- you want the event store, subscriptions, and indexes inside your application instead of in another service.

Choose another tool when you only need transient messaging or a general-purpose queue with no durable event-log semantics. See [Comparing Orisun](comparison.md) for how Orisun differs from Kafka, EventStoreDB, PostgreSQL `LISTEN/NOTIFY`, and NATS JetStream.
