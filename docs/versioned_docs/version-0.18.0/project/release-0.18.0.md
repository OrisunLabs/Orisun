---
title: Release v0.18.0
description: Users and request authentication are removed, and event counts are exact.
---

## Changes

**Orisun no longer has users and does not authenticate requests.** Any client that
can reach the gRPC port can read and write every boundary, manage indexes, and
create boundaries. Restrict access with network policy or mutual TLS before
upgrading.

- Users, roles, credentials, and sessions are removed from the server.
- `GetEventCount` counts every event exactly once. On SQLite, a new boundary's
  count was usually one too high. On both backends, a restart at the wrong moment
  could count an event twice.

## Breaking changes

- The server refuses to start while `ORISUN_ADMIN_USERNAME`,
  `ORISUN_ADMIN_PASSWORD`, or `ORISUN_AUTH_SESSION_TTL` is set. This keeps a
  deployment that relied on credentials from silently becoming open.
- These Admin RPCs are removed and return `UNIMPLEMENTED`: `CreateUser`,
  `DeleteUser`, `ChangePassword`, `SetUserBoundaryPermissions`, `ListUsers`,
  `ValidateCredentials`, and `GetUserCount`.
- `authorization` and `x-auth-token` request headers are ignored.
- Go embedding API: removed `config.AppConfig.Auth`, `orisun.User`, `orisun.Role`,
  `orisun.Roles`, `orisun.UserContextKey`, and their related constants.

Existing clients can keep sending a username and password, which the server
ignores. Their user-management methods fail. The admin health check in older
Node.js clients also fails, because it calls `GetUserCount`.

## Upgrade

Upgrades run automatically at startup. Storage from v0.13.0 onward is supported.
When upgrading from a version before v0.17.0, follow the v0.17.0 release notes
as well.

1. Restrict access to the gRPC port. See
   [Security](https://orisunlabs.github.io/Orisun/docs/operations/security).
2. Unset the three settings listed above.
3. Back up the complete installation.
4. For a cluster, stop every old node, start one upgraded node, and wait for every
   catalogued boundary to initialize before starting the rest.

| Backend | Storage change from v0.17.x |
| --- | --- |
| PostgreSQL | None. Event counts that are already wrong are not recomputed. |
| SQLite | Metadata databases move from version `2` to `3`, and event counts are recomputed from the event log. Event databases are unchanged. |

Earlier releases cannot open upgraded SQLite metadata databases, so rolling back
means restoring the backup.

Event positions are unchanged, so external consumers keep their stored positions.
Existing user events and tables, including password hashes, are left in place and
no longer read. The security page explains which tables you can drop.

## Distribution

PostgreSQL-only and SQLite-only binaries are published for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.18.0-pg` and `0.18.0-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
