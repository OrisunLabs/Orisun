---
title: Admin API
description: Manage boundaries and read lightweight operational counts.
---

The Admin service handles the event-backed boundary catalog and
lightweight operational statistics. It does not manage event indexes; index
management belongs to the EventStore service so embedded deployments can manage
indexes without exposing Admin.

Admin is available in every server flavor:

- PostgreSQL server
- SQLite-only server

Orisun does not authenticate requests: any client that can reach the gRPC port
can call Admin. See [Security](../operations/security).

## Methods

| Method | Purpose |
| --- | --- |
| `CreateBoundary` | Define and asynchronously provision new or existing physical storage. |
| `ListBoundaries` | Rebuild and return the boundary catalog. |
| `GetBoundary` | Return one boundary and its current lifecycle state. |
| `GetEventCount` | Return event count for a boundary. |

## Boundary lifecycle

Boundary definitions and lifecycle transitions are durable events in the admin
boundary. `CreateBoundary` appends a definition event and returns after that
append commits; physical provisioning continues asynchronously.

| Status | Meaning |
| --- | --- |
| `BOUNDARY_LIFECYCLE_STATUS_PROVISIONING` | The definition is durable, but the backend, runtime registry, notification relay, and projectors may not be ready yet. |
| `BOUNDARY_LIFECYCLE_STATUS_ACTIVE` | Shared physical provisioning completed. Each server independently installs the activated boundary before accepting requests for it. |
| `BOUNDARY_LIFECYCLE_STATUS_FAILED` | A provisioning attempt failed and no later activation has been recorded. Inspect `last_error`; the server retries the definition independently with capped exponential backoff. |

Do not send EventStore requests until `GetBoundary` reports `ACTIVE`. A
successful definition RPC is not proof that provisioning succeeded. In a
cluster, a node can briefly return `FAILED_PRECONDITION` after the shared
catalog becomes `ACTIVE` while that node finishes its local runtime install.
The status then carries an `ErrorInfo` detail with domain `orisun` and reason
`BOUNDARY_NOT_ACTIVE`. Retry only that reason, or temporarily remove the lagging
node from routing; other `FAILED_PRECONDITION` errors are not transient. Failed
definitions remain in the catalog and cannot be re-created under the same name;
the existing definition continues to be retried and may later transition from
`FAILED` to `ACTIVE`.

`BoundaryInfo` also reports:

| Field | Meaning |
| --- | --- |
| `placement` | The durable backend and immutable physical namespace recorded by the definition event. |
| `last_error` | Recorded provisioning error; empty after activation. |
| `definition_position` | Position of the definition event in the admin boundary. |
| `status_position` | Position of the latest lifecycle event. |

There is currently no rename, placement update, or delete RPC. A boundary name
has one immutable definition.

### Placement rules

| Runtime backend | `placement.backend` | `placement.namespace` |
| --- | --- | --- |
| PostgreSQL | `postgres` | PostgreSQL schema name. Multiple boundaries may share a schema because physical objects are boundary-prefixed. |
| SQLite | `sqlite` | Must exactly equal the boundary name. Files are created or opened beneath `ORISUN_SQLITE_DIR`. |

Boundary and PostgreSQL schema identifiers use the portable identifier
contract: 1–63 characters, starting with a letter or underscore, followed by
letters, digits, or underscores.

## CreateBoundary

Use `CreateBoundary` to define a boundary and idempotently ensure its physical
storage:

```bash
grpcurl -plaintext -d @ localhost:5005 orisun.Admin/CreateBoundary <<EOF
{
  "name": "orders",
  "description": "Order lifecycle events",
  "placement": {
    "backend": "postgres",
    "namespace": "public"
  }
}
EOF
```

The response initially contains `BOUNDARY_LIFECYCLE_STATUS_PROVISIONING`.

Use the same command to attach restored storage in the current format or the
supported `0.13.0` upgrade format. Older storage formats are rejected:

```bash
grpcurl -plaintext -d @ localhost:5005 orisun.Admin/CreateBoundary <<EOF
{
  "name": "orders",
  "description": "Restored orders",
  "placement": {
    "backend": "postgres",
    "namespace": "orders"
  }
}
EOF
```

The provisioner uses the same initialization and activation flow in both cases.
There is no import flag or startup discovery. Use the original boundary name
when attaching its existing tables or SQLite files; changing the name selects
different physical storage. See
[Boundary management](../operations/configuration#boundary-management).

## ListBoundaries

```bash
grpcurl -plaintext localhost:5005 orisun.Admin/ListBoundaries
```

The response includes active, provisioning, and failed definitions. Use it for
readiness checks and operational inventory.

## GetBoundary

```bash
grpcurl -plaintext \
  -d '{"name":"orders"}' \
  localhost:5005 orisun.Admin/GetBoundary
```

An unknown name returns `NOT_FOUND`.

### Definition errors

| gRPC code | Typical cause |
| --- | --- |
| `INVALID_ARGUMENT` | Missing placement, invalid name, or empty backend/namespace. |
| `ALREADY_EXISTS` | A definition already exists for that name, including definitions currently `FAILED`. |
| `NOT_FOUND` | `GetBoundary` cannot find the requested definition. |

Backend and namespace compatibility is checked by the asynchronous provisioner.
An incompatible non-empty placement can therefore make the definition RPC
succeed and the boundary subsequently become `FAILED`.

## GetEventCount

Counts are maintained by background projections and may briefly lag a successful
write. They are operational statistics, not CCC observations.

```bash
grpcurl -plaintext \
  -d '{"boundary":"orders"}' \
  localhost:5005 orisun.Admin/GetEventCount
```

## Proto source

The Admin protobuf source lives at [`proto/admin.proto`](https://github.com/OrisunLabs/Orisun/blob/main/proto/admin.proto).
