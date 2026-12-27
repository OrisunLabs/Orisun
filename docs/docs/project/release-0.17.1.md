---
title: Release v0.17.1
description: Fix SQLite connections left in a transaction by a canceled read.
---

## Fixes

On the SQLite backend, canceling a `GetLatestByCriteria` call while it was
running could return its connection to the pool with the transaction still open.
A client disconnect or request timeout was enough to trigger it. Until the
server restarted, later requests on that connection could:

- fail with `cannot start a transaction within a transaction`,
- read an old snapshot and miss events saved later,
- fail to save, in memory mode, where reads and writes share one connection.

The transaction now always ends before the connection is reused, including after
a cancellation. See [issue #39](https://github.com/OrisunLabs/Orisun/issues/39).

PostgreSQL is not affected.

## Upgrade

Public APIs, configuration, and storage schema versions are unchanged from
v0.17.0. Upgrading from v0.17.0 requires no storage migration or checkpoint
changes. When upgrading from an earlier version, follow the v0.17.0 release notes
first.

Restarting into this version clears any connection left in the broken state.

## Distribution

PostgreSQL-only and SQLite-only binaries are available for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.17.1-pg` and `0.17.1-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
