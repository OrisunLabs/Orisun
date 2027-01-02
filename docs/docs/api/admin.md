---
title: Boundaries
description: Create boundaries and follow them until they are ready to use.
---

A boundary is an independent event log with its own order of positions. Create
one for each group of events whose rules must be checked together. The `*Store`
from `embedded/sqlite` and `embedded/postgres` manages them.

| Method | Purpose |
| --- | --- |
| `CreateBoundary` | Define a boundary. Its storage is created in the background. |
| `GetBoundary` | Return one boundary and its state. |
| `ListBoundaries` | Return every boundary. |
| `RequireBoundaryActive` | Return `nil` once this process can use the boundary. |

A new store contains only its admin boundary, which records these definitions as
events.

## CreateBoundary

```go
created, err := store.CreateBoundary(ctx, boundary.Definition{
	Name:        "orders",
	Description: "Order lifecycle events",
	Placement:   boundary.Placement{Backend: "postgres", Namespace: "public"},
})
```

`boundary` is the package `github.com/OrisunLabs/Orisun/boundary`.

| Backend | `Placement.Backend` | `Placement.Namespace` |
| --- | --- | --- |
| PostgreSQL | `postgres` | The schema. Several boundaries may share one. |
| SQLite | `sqlite` | The boundary name, exactly. |

Names and schemas are 1 to 63 characters, start with a letter or underscore, and
contain only letters, digits, and underscores. This applies to both backends.

A definition cannot be renamed, moved, or deleted.

## Boundary lifecycle

`CreateBoundary` returns with status `PROVISIONING`. Storage is created afterward.

| Status | Meaning |
| --- | --- |
| `PROVISIONING` | The definition is saved; storage may not exist yet. |
| `ACTIVE` | Storage is ready. Each process then installs the boundary before accepting calls for it. |
| `FAILED` | The last attempt failed. `LastError` says why. Orisun keeps retrying, so the status can still become `ACTIVE`. |

`ACTIVE` is shared by every process, so a process can see it just before it has
finished its own installation. Wait on `RequireBoundaryActive`, and use
`GetBoundary` to notice a failure:

```go
// ensureBoundary creates a boundary unless it exists, then waits until this
// process can use it.
func ensureBoundary(ctx context.Context, store *sqlite.Store, definition boundary.Definition) error {
	_, err := store.CreateBoundary(ctx, definition)
	if err != nil && eventstore.CodeOf(err) != eventstore.CodeAlreadyExists {
		return err
	}
	for store.RequireBoundaryActive(definition.Name) != nil {
		current, err := store.GetBoundary(ctx, definition.Name)
		if err != nil {
			return err
		}
		if current.Status == boundary.StatusFailed {
			return fmt.Errorf("provision %s: %s", definition.Name, current.LastError)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}
```

Do not create a failed boundary again. The name is taken, and Orisun is already
retrying it.

## GetBoundary and ListBoundaries

```go
orders, err := store.GetBoundary(ctx, "orders")
all, err := store.ListBoundaries(ctx)
```

Besides the definition and status, each result has `LastError`,
`DefinitionPosition`, and `StatusPosition`. The positions are in the admin
boundary.

## Attach restored storage

`CreateBoundary` also attaches storage that already exists, such as a restored
backup whose admin boundary is missing. Use the original name and placement,
because the name selects the tables or files. The storage must be in a
[supported format](../operations/upgrading-event-envelope).

## Errors

| Code | Cause |
| --- | --- |
| `CodeInvalidArgument` | Invalid name, or a missing backend or namespace. |
| `CodeAlreadyExists` | The boundary is already defined, in any status. |
| `CodeNotFound` | `GetBoundary` found no such boundary. |

The backend and namespace are checked while provisioning. A placement that does
not fit the running backend is accepted and then reported as `FAILED`.
