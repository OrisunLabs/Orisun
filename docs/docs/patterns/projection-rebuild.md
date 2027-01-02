---
title: Projection Rebuild
description: Rebuild a read model from the durable event log without losing events.
---

The durable event log in PostgreSQL or SQLite is the source of
truth; every read model is derived from it. That means any projection can be
rebuilt from scratch at any time, including after a bug fix, a schema change in
the read model, or a corrupted store. You do not depend on JetStream retention
for correctness; you depend on the log. See
[Delivery Guarantees](../concepts/delivery-guarantees).

## When to rebuild

- you fixed a bug in the projector and need the corrected read model,
- you added a new read model to an existing boundary,
- a projection store was corrupted or lost,
- you changed the shape of the read model and want a clean recompute.

## The rebuild loop

A rebuild is a catch-up subscription that starts from the beginning position and re-applies every event to a fresh target:

1. **Stop or divert** the live projector so it is not writing while you rebuild.
2. **Reset the target** by truncating or dropping the read model so re-applied events rebuild cleanly.
3. **Subscribe from the start** with `AfterPosition` set to `eventstore.BeginningPosition()`, which is `{0, 0}`. This is the beginning cursor for reads and subscriptions; see [Positions](../concepts/positions#empty-and-beginning-positions).
4. **Apply idempotently** because delivery is at least once, and a rebuild may revisit events. Deduplicate by the event's `position`, which is its identity within the boundary, or by a domain ID the event carries in its data.
5. **Checkpoint after each side effect is durable**, then transition to live delivery. The subscription continues reading the backend as new events arrive, triggered by boundary hints and subscription-owned idle watchdog hints.

## Example

Use a distinct `SubscriberName` for the rebuild (or stop the old one first) so its subscriber-name lease does not collide with the live projector.
Store rebuild checkpoints separately in your own projection storage. Returning an error stops delivery; subscribe again from the last durable checkpoint. Commit the read-model update and its checkpoint in one transaction where possible, as below, so that no event is applied twice.

```go
// Reset the target read model first, for example by truncating it.
after := eventstore.BeginningPosition() // or the rebuild's last checkpoint

err := store.SubscribeToEvents(ctx, eventstore.SubscribeRequest{
	Boundary:       "accounts",
	SubscriberName: "balance-projector-rebuild",
	AfterPosition:  &after,
}, func(ctx context.Context, event eventstore.ReadEvent) error {
	tx, err := readModel.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := apply(ctx, tx, event); err != nil {
		return err
	}
	if err := saveCheckpoint(ctx, tx, event.Position); err != nil {
		return err
	}
	return tx.Commit()
})
```

## Cut over

Before switching readers, capture a target position or an application marker
and verify the rebuild has durably processed it. The subscription has no
separate catch-up-complete message; an empty read is not proof that concurrent
writes have stopped. Once it reaches your chosen cutover point, switch readers
to the rebuilt model. If you used a separate `SubscriberName`, redirect reads to the new store and retire the old projector. If you reset in place, the live projector simply continues from its new checkpoint.

## Speed up large rebuilds

- **Index the filter fields.** A filtered rebuild (for example only `OrderPlaced` events) scans the boundary table without an index. [Create a partial index](../concepts/indexing#partial-index) on the filtered field first.
- **Rebuild in parallel by boundary.** Boundaries are independent, so rebuild each on its own subscriber.
- **Page instead of stream** if you want bounded concurrency: use `GetEvents` with increasing `FromPosition` and apply page by page, then start the live subscription from the last position.

## Summary

| Step | Why |
| --- | --- |
| Reset the target first | So re-applied events rebuild, not append |
| Start from `{0, 0}` | Beginning cursor that replays the whole log |
| Apply idempotently | Redelivery must not double-apply |
| Checkpoint after durability | Resume safely; replay between side effects and checkpoints remains possible |
| Index filter fields | Avoid full-table scans on filtered rebuilds |
