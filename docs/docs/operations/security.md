---
title: Security
description: How to restrict access to an Orisun server, which does not authenticate requests.
---

Orisun has no users, roles, or credentials. Any client that can reach the gRPC
port can read and write every boundary, manage indexes, rules, functions, and event types, and create boundaries.
Access control belongs to the network and transport around the server.

:::warning
The server listens on all interfaces. Do not expose `ORISUN_GRPC_PORT` to
untrusted networks without mutual TLS or an authenticating proxy in front of it.
:::

## Restrict access

- **Network policy.** Allow only trusted clients to reach the gRPC port,
  PostgreSQL, and NATS cluster routes.
- **Mutual TLS.** Set `ORISUN_GRPC_TLS_ENABLED=true` and
  `ORISUN_GRPC_TLS_CLIENT_AUTH_REQUIRED=true` to reject clients without a
  certificate signed by `ORISUN_GRPC_TLS_CA_FILE`. See
  [TLS settings](./configuration#tls-settings). A certificate grants full access;
  it does not select permissions.
- **Embedding.** Go applications can run the store
  [in process](../embedding/go) and expose no Orisun port to clients.

Boundaries are not an access-control mechanism. Run separate servers when
applications must not share event data.

Also treat unexpected definitions in the boundary catalog as privileged
configuration changes, and see the
[Deployment security checklist](./deployment#security-checklist).

## Upgrade from a version with users

- The server refuses to start while `ORISUN_ADMIN_USERNAME`,
  `ORISUN_ADMIN_PASSWORD`, or `ORISUN_AUTH_SESSION_TTL` is set. Restrict access as
  described above, then unset them.
- `authorization` and `x-auth-token` request headers are ignored.
- The user RPCs (`CreateUser`, `DeleteUser`, `ChangePassword`, `ListUsers`,
  `ValidateCredentials`, `GetUserCount`, and `SetUserBoundaryPermissions`) return
  `UNIMPLEMENTED`.
- Existing user events and tables, including password hashes, are left in place
  and are no longer read. On PostgreSQL the tables are `{admin_boundary}_users`
  and `{admin_boundary}_users_count` in the admin schema; on SQLite they are
  `users` and `users_count` in each `{boundary}_metadata.db`. You can drop them
  once you no longer need to roll back.
