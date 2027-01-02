---
title: Security
description: What an embedded Orisun store exposes, and how to restrict it.
---

Orisun has no users, roles, or credentials. Code that holds the store can read and
write every boundary. Authorize requests in your application before it calls
Orisun.

## Network ports

A store in a single process opens no network port. Its embedded NATS server accepts
only connections from inside your process.

[Clustering embedded NATS](./deployment#several-processes) opens two:

| Port | Listens on | Access |
| --- | --- | --- |
| `ORISUN_NATS_CLUSTER_PORT` (`6222`) | `ORISUN_NATS_CLUSTER_HOST` | The cluster username and password |
| A random client port | `127.0.0.1` | A random token that never leaves the process |

:::warning
Cluster traffic, including the password, is not encrypted. Keep the cluster port on
a private network. If nodes must connect across an untrusted one, give `Start` a
[NATS connection of your own](../embedding/go#nats) that uses TLS.
:::

Event data does not pass through NATS, but anyone who joins the cluster can disturb
leases and subscription wake-ups.

## Storage

- Anyone who can reach the PostgreSQL database with its credentials has full access
  to the events. Keep the password in a secret store, and set `ORISUN_PG_SSLMODE`
  when the connection crosses a network; the default is `disable`.
- SQLite files are not encrypted. Restrict the directory to the user that runs your
  application.

Boundaries are not an access-control mechanism. Use separate databases for
applications that must not share event data.

## Leftover user data

Versions before `0.18.0` stored users. Their events and tables, including password
hashes, are left in place and no longer read. On PostgreSQL the tables are
`{admin_boundary}_users` and `{admin_boundary}_users_count` in the admin schema; on
SQLite they are `users` and `users_count` in each `{boundary}_metadata.db`. You can
drop them once you no longer need to roll back.
