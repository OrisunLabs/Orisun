---
title: Idempotency & Retry
description: Make commands safe to retry and consumers safe to reprocess.
---

Orisun gives you two distinct idempotency problems to solve, and a mechanism for each:

- **Write side:** a command may need to be retried (contention, a timeout, or a lost database connection). Retrying must not double-apply the business decision.
- **Read side:** delivery is [at least once](../concepts/delivery-guarantees#at-least-once-delivery), so a projector can see the same event more than once. Reprocessing must not double-apply a side effect.

## Write side: CCC can make a retry self-conflicting

Orisun does not provide a uniqueness constraint or an idempotency-key table. A CCC observation makes a retry self-conflicting only when the committed
command advanced at least one of its observed queries:

1. Read the command context (`GetLatestByCriteria` or a complete `GetEvents` query), then retain its exact query and latest matching position as one observation.
2. Pass every observation to `SaveEventsV2`.
3. Make sure at least one event produced by the command matches an observed query.
4. If the save committed and the exact request is retried, that observation is now stale, so Orisun returns `CodeAlreadyExists` rather than writing a duplicate.

If none of the written events match any observed query, the observations remain
current and the same request can commit again. In that shape, CCC still protects
the business decision against concurrent context changes, but it is not a retry
deduplicator. Add an explicit command-id criterion to the context, as shown below.

So `CodeAlreadyExists` after a retry means *"something moved this context."* That
may be the first attempt, or it may be a competing command; always re-read and
inspect the resulting state before deciding what happened.

:::note
The store does **not** deduplicate writes. Events have no caller-supplied ID and
no unique constraint; an event's identity is the position Orisun assigns when it
commits. CCC prevents a repeated write only under the matching-query condition
described above, so retry recognition is something your command carries in its
own event data.
:::

### Carry a command-stable ID in event data

Generate an operation ID once, when the command is first accepted, and reuse it
on every retry of that command. Store it in the event `data` under a domain name,
such as `moneyDebitedId` for a debit, and add a criterion for it to the command's
context query. A UUIDv7 works well when it is generated once and carried with the
command; what breaks idempotency is generating a fresh value on every attempt.

Because the ID is part of the context query, a retried command sees its own
committed event: an exact retry of the save gets `CodeAlreadyExists`, and a re-read
finds the event under the command-ID criterion, so the command can stop instead
of deciding again. Index the ID field if the boundary is large; see
[Indexing](../concepts/indexing).

### Retry loop

On `CodeAlreadyExists`, re-read the context. If the command-ID criterion now matches, an earlier attempt committed and the command is done. Otherwise re-decide, because the invariant may no longer hold. Loop until the save commits, the command is found committed, or the decision is no longer valid:

```go
// Stable for this command. Do not generate a new ID on each attempt.
debitID := "018f2d5e-00a1-7000-8000-0000000000a1"
accountID := "018f2d5e-2001-7000-8000-000000000001"

criteria := []orisun.ReadCriterion{
	{Tags: []orisun.ReadTag{
		{Key: "__eventType", Value: "AccountOpened"},
		{Key: "accountOpenedId", Value: accountID},
	}},
	{Tags: []orisun.ReadTag{{Key: "scopes.accountOpenedId", Value: accountID}}},
	// The command's own ID: matches only if an earlier attempt committed.
	{Tags: []orisun.ReadTag{
		{Key: "__eventType", Value: "MoneyDebited"},
		{Key: "moneyDebitedId", Value: debitID},
	}},
}

for {
	latest, err := store.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{
		Boundary: "accounts",
		Criteria: criteria,
	})
	if err != nil {
		return err
	}
	if latest.Matches[2].Found {
		return nil // an earlier attempt committed this debit
	}

	current, err := balance(latest.Matches[0], latest.Matches[1])
	if err != nil {
		return err
	}
	if current < amount {
		return ErrInsufficientFunds // no longer valid; stop
	}

	_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{
		EventType: "MoneyDebited",
		Data: map[string]any{
			"moneyDebitedId":         debitID,
			"amount":                 amount,
			"balanceAfter":           current - amount,
			"scopes.accountOpenedId": accountID,
		},
	}}, "accounts", []*orisun.ConsistencyObservation{observe(criteria, latest)})
	if eventstore.CodeOf(err) != eventstore.CodeAlreadyExists {
		return err // nil, or a real failure
	}
	// The context changed between read and write, so read and decide again.
}
```

`balance` and `observe` are the helpers from the [Tutorial](../tutorial#2-describe-what-a-transfer-reads).

### Ambiguous failures: "maybe it committed"

A canceled context or a lost database connection during a save is ambiguous because the command may have committed. Treat it like a conflict: re-read the context. Because the command-stable ID is in the event data and in the context query, the re-read finds your own committed event if the first attempt succeeded; do not apply it again. If it finds nothing, re-run business validation before retrying. Resending the exact save is also safe: if the first attempt committed, the observation is stale and Orisun returns `CodeAlreadyExists`. A blind retry is safe only when the original write necessarily advanced one of the reused observations.

## Read side: deduplicate in the projector

Because delivery is at least once, a projector must treat `apply(event)` as idempotent. An event's identity within its boundary is its `position` (`commit_position`, `prepare_position`), so deduplicate by position, or by a domain ID the event carries in its data (such as `moneyDebitedId`). Two common approaches:

- **Idempotent writes:** make the side effect a keyed upsert keyed by the event's position or domain ID, so applying the same event twice converges. Simplest.
- **Processed-event table:** record each processed position or domain ID; skip events already seen. Needed when the side effect is not naturally idempotent (e.g. appending to an external ledger). Because delivery within a boundary is ordered by position, a projector can also skip any event at or before the last position it applied.

Persist the projector checkpoint **after** the side effect is durable, so a restart resumes from the last fully-applied event rather than re-emitting it. See [Delivery Guarantees](../concepts/delivery-guarantees).

## Summary

| Concern | Mechanism |
| --- | --- |
| Make a committed retry conflict | Write into at least one reused CCC observation query |
| Recognize a retried command | Command-stable ID in event data and in the context query |
| Don't double-apply on redelivery | Consumer dedup by position or domain ID |
| Recover from an unclear failure | Re-read the context before retrying |
