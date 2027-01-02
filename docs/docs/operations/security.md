---
title: Security
description: What an embedded Orisun store exposes, and how to restrict it.
---

Orisun has no users, roles, or credentials. Code that holds the store can read and
write every boundary. Authorize requests in your application before it calls
Orisun.

## Network ports

An embedded store offers no API over the network, but its embedded NATS server does
open ports in your process:

| Port | When | Access |
| --- | --- | --- |
| `4224` (`ORISUN_NATS_PORT`) | Always, unless you supply NATS | Every interface, no authentication |
| `6222` (`ORISUN_NATS_CLUSTER_PORT`) | `ORISUN_NATS_CLUSTER_ENABLED=true` | `ORISUN_NATS_CLUSTER_HOST`, no authentication |

:::warning
Do not let untrusted networks reach these ports. Event data does not pass through
NATS, but anyone who can connect can disturb leases and subscription wake-ups.
:::

Block the ports with a firewall or network policy. To open none, give `Start` a
[NATS connection of your own](../embedding/go#nats), secured with NATS
authentication and TLS.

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
