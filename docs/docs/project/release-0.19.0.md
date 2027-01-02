---
title: Release v0.19.0
description: Rules, event types, views, and reactions are events in the log, so an application's logic can live in Orisun.
---

## Changes

**An application's logic can now live in its event log.** You save definitions as
events, and Orisun enforces or runs them:

- [Rules](https://orisunlabs.github.io/Orisun/docs/concepts/rules) check each event before
  it is saved. They can also answer a request, such as `Enroll`, by recording facts,
  such as `Enrolled`, in the same save.
- [Functions](https://orisunlabs.github.io/Orisun/docs/concepts/rule-expressions) name
  a calculation, such as the daily interest of a loan, so that other definitions can call
  it instead of repeating it.
- [Event types](https://orisunlabs.github.io/Orisun/docs/concepts/event-types) state which
  fields an event has. Events that differ are refused.
- [Views](https://orisunlabs.github.io/Orisun/docs/concepts/views) are rows that Orisun
  keeps up to date from the events of a boundary.
- [Reactions](https://orisunlabs.github.io/Orisun/docs/concepts/reactions) save a request
  for each row of a view that is due, in the same boundary or another one.

All of it is optional. An application that saves no definitions can save, read, and
subscribe as before. You can write definitions as JSON or as
[short text](https://orisunlabs.github.io/Orisun/docs/concepts/rule-notation).

Definitions stay in your log, so their
[format](https://orisunlabs.github.io/Orisun/docs/concepts/definition-format) keeps its meaning
from this version on. Names that start with `$` are kept free for later versions.

Also new, over gRPC and for Go applications that embed Orisun:

- `Query` covers paged reads, the latest event for each criterion, following new events,
  and reading views.
- `DryRunRule` judges a boundary's history by a rule before you enable it, and lists the
  indexes it needs. `PreviewView` and `PreviewReaction` show what a definition would do.
- `needs_rule` on an event refuses the save unless a rule applies to it. In Go, it is
  `NeedsRule`.

`GetServerInfo` reports `SERVER_CAPABILITY_QUERY` and `SERVER_CAPABILITY_DEFINITIONS` if a server
has them. Check before you rely on `needs_rule`, because earlier servers ignore it. The Go, Node.js,
and Java clients have methods for the new calls. See the
[EventStore API](https://orisunlabs.github.io/Orisun/docs/api/eventstore#query).

Applications that embed Orisun can also supply the time that it gives to events, with
`WithClock`.

Fixed on PostgreSQL: a save whose data the database refuses, such as text with the escape
`\u0000`, no longer fails other saves in the same batch.

## Breaking changes

- **Index definitions are events.** `CreateIndex` and `DropIndex` work as before for
  indexes that Orisun created. They no longer adopt or remove an index that it did not
  create.
- **The first application event of a new boundary is not at the first position.** Every
  boundary starts with five rules about its indexes. Code that writes to Orisun's tables
  directly, such as a test helper, can collide with them.
- **Event types that start with `$` belong to Orisun.** Callers can save only the
  [definitions](https://orisunlabs.github.io/Orisun/docs/concepts/rules#system-events), and
  queries return such events only if they name the type. This includes the `$BoundaryCreated`,
  `$BoundaryActivated`, `$BoundaryProvisioningFailed`, and user events of the admin boundary. The
  upgrade stops, changing nothing, if an application has saved events of any other type with `$`.
- **Metadata fields that start with `$` belong to Orisun.** Saves that send one are refused.
- **Unknown request fields are refused.** The gRPC server used to ignore fields and enum values
  that it does not know, and now returns `INVALID_ARGUMENT`. Upgrade servers before clients.
- **A SQLite directory can be open in only one process.** A second one fails to start.

## Before you use rules

- Recording an event type with a rule is permanent. Callers can never save that type
  themselves again, even after the rule is retired.
- Index the fields that a rule looks up first. Rules run while the boundary's write lock
  is held.
- If a boundary lacks the rule for a request, the request is stored and nothing else
  happens. Set `needs_rule` to have it refused.

## Upgrade

Upgrades run automatically at startup. Storage from v0.13.0 onward is supported.
When upgrading from a version before v0.18.0, follow the release notes of the versions
in between as well.

1. Back up the complete installation.
2. For a cluster, stop every old node, start one upgraded node, and wait for every
   catalogued boundary to initialize before starting the rest.
3. Check `ListIndexes`, and call `CreateIndex` for any index that is not `READY`.

| Backend | Storage change from v0.18.0 |
| --- | --- |
| PostgreSQL | Boundary schemas move from version `6` to `7`. Index definitions move into the log. |
| SQLite | Event databases move from version `11` to `12`. Index definitions move into the log. |

Events are not copied and indexes are not rebuilt. Earlier releases cannot open upgraded
storage, so rolling back means restoring the backup.

Existing events keep their positions, so external consumers keep their stored positions.

## Distribution

PostgreSQL-only and SQLite-only binaries are published for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.19.0-pg` and `0.19.0-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
