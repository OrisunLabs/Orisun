---
title: Release v0.15.0
description: SQLite stores the event envelope in typed columns, with an automatic storage upgrade.
---

## Changes

SQLite stores the event envelope (`__eventId`, `__eventType`, positions,
`__writeId`, `__dateCreated`, and `__metadata`) in typed columns and keeps only
application fields in `data`. The event log is clustered by `global_id`, and the
separate position counter table is gone. Criteria, CCC checks, index definitions,
and live subscription filters on reserved `__*` fields select the same events as
before, and returned events are unchanged.

SQLite now rejects direct prepared saves whose `data` sets reserved root fields,
matching API ingress. Previously those fields were silently overwritten.

Server builds, container images, and CI use Go 1.27.4; source builds require
Go 1.27.4 or newer. Dependencies are updated, including `nats.go` 1.56.0,
OpenTelemetry 1.48.0, `golang.org/x/crypto` 0.60.0, and `modernc.org/sqlite`
1.64.0.

## Upgrade

SQLite event versions 6 (v0.13.0), 7 (v0.14.0), and 8 (v0.14.1 to v0.14.3)
upgrade automatically to version 9 at startup, inside one savepoint. The upgrade
rewrites every event and rebuilds every index, regenerating managed indexes from
their stored definitions. Event IDs, positions, write contexts, application
values, and metadata are preserved. Metadata remains at version 2.

Plan for the SQLite upgrade before starting v0.15.0:

- Upgrade time grows linearly with boundary size, and the server accepts traffic
  only afterwards. As a guide, 5 million events of roughly 1 KB took about two
  minutes on an Apple M1 Pro SSD. Measure a copy of your largest boundary.
- Keep free disk space of about 2.5 times the event database size. The file
  stays about 1.5 times its previous size afterwards; run `VACUUM` offline to
  reclaim it.
- Index rebuilds sort on disk in SQLite's temporary directory. In containers
  where that directory is a memory-backed `tmpfs`, point `SQLITE_TMPDIR` at a
  disk-backed directory for the first start.
- The upgrade refuses to run, changing nothing, if an event holds an unknown
  top-level `__*` field or a write ID that disagrees with its position.

Back up the complete installation and stop existing processes before upgrading.
SQLite remains single-node. Earlier binaries reject event version 9, so rollback
requires stopping the upgraded process and restoring the pre-upgrade backup. Do
not lower schema markers manually.

PostgreSQL storage, public APIs, and configuration are unchanged; the PostgreSQL
upgrade needs no migration. See the
[storage upgrade policy](https://orisunlabs.github.io/Orisun/docs/operations/upgrading-event-envelope)
for the full upgrade and rollback procedure.

## Distribution

PostgreSQL-only and SQLite-only binaries are published for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.15.0-pg` and `0.15.0-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
