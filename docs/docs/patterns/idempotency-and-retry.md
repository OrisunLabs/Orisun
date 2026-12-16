---
title: Idempotency & Retry
description: Make commands safe to retry and consumers safe to reprocess.
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

Orisun gives you two distinct idempotency problems to solve, and a mechanism for each:

- **Write side:** a command may need to be retried (network blip, contention, or a lost response). Retrying must not double-apply the business decision.
- **Read side:** delivery is [at least once](../concepts/delivery-guarantees#at-least-once-delivery), so a projector can see the same event more than once. Reprocessing must not double-apply a side effect.

## Write side: CCC can make a retry self-conflicting

Orisun does not provide a uniqueness constraint or an idempotency-key table. A CCC observation makes a retry self-conflicting only when the committed
command advanced at least one of its observed queries:

1. Read the command context (`GetLatestByCriteria` or a complete `GetEvents` query), then retain its exact query and latest matching position as one observation.
2. Pass every observation to `SaveEventsV2.consistency`.
3. Make sure at least one event produced by the command matches an observed query.
4. If the save committed and the exact request is retried, that observation is now stale, so Orisun returns `ALREADY_EXISTS` rather than writing a duplicate.

If none of the written events match any observed query, the observations remain
current and the same request can commit again. In that shape, CCC still protects
the business decision against concurrent context changes, but it is not a retry
deduplicator. Add an explicit command-id criterion to the context, as shown below.

So `ALREADY_EXISTS` after a retry means *"something moved this context."* That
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
committed event: an exact retry of the save gets `ALREADY_EXISTS`, and a re-read
finds the event under the command-ID criterion, so the command can stop instead
of deciding again. Index the ID field if the boundary is large; see
[Indexing](../concepts/indexing).

### Retry loop

On `ALREADY_EXISTS`, re-read the context. If the command-ID criterion now matches, an earlier attempt committed and the command is done. Otherwise re-decide, because the invariant may no longer hold. Loop until the save commits, the command is found committed, or the decision is no longer valid:

<Tabs groupId="client-lang">
  <TabItem value="go" label="Go" default>

```go
// Stable for this command. Do not call uuid.NewString() on each attempt.
moneyDebitedID := "018f2d5e-00a1-7000-8000-0000000000a1"
accountOpenedID := "018f2d5e-2001-7000-8000-000000000001"
accountCriteria := []*eventstore.Criterion{
	{Tags: []*eventstore.Tag{
		{Key: "__eventType", Value: "AccountOpened"},
		{Key: "accountOpenedId", Value: accountOpenedID},
	}},
	{Tags: []*eventstore.Tag{{Key: "scopes.accountOpenedId", Value: accountOpenedID}}},
	// The command's own ID: matches only if an earlier attempt committed.
	{Tags: []*eventstore.Tag{
		{Key: "__eventType", Value: "MoneyDebited"},
		{Key: "moneyDebitedId", Value: moneyDebitedID},
	}},
}

for {
	latest, err := client.GetLatestByCriteria(ctx, &eventstore.GetLatestByCriteriaRequest{
		Boundary: "accounts",
		Criteria: accountCriteria,
	})
	if err != nil {
		return err
	}
	if latest.Results[2].Event != nil {
		return nil // an earlier attempt committed this debit
	}

	balance := readBalance(latest) // application reads carried state
	if balance < amount {
		return ErrInsufficientFunds // no longer valid; stop
	}

	_, err = client.SaveEventsV2(ctx, &eventstore.SaveEventsV2Request{
		Boundary: "accounts",
		Consistency: []*eventstore.ConsistencyObservation{{
			Query:    &eventstore.Query{Criteria: accountCriteria},
			Position: latest.ContextPosition,
		}},
		Events: []*eventstore.EventToSave{{
			EventType: "MoneyDebited",
			Data:      `{"moneyDebitedId":"` + moneyDebitedID + `","amount":40,"balanceAfter":` + bal(balance-amount) + `,"scopes.accountOpenedId":"` + accountOpenedID + `"}`,
		}},
	})
	if err == nil {
		return nil
	}

	var conflict *orisun.OptimisticConcurrencyException
	if !errors.As(err, &conflict) {
		return err // a real failure, not a concurrency signal
	}
	// Context changed between read and write, so loop re-reads and re-decides.
}
```

  </TabItem>
  <TabItem value="node" label="Node.js">

```typescript
const moneyDebitedId = '018f2d5e-00a1-7000-8000-0000000000a1'; // stable per command
const accountOpenedId = '018f2d5e-2001-7000-8000-000000000001';
const accountCriteria = [
  { tags: [
    { key: '__eventType', value: 'AccountOpened' },
    { key: 'accountOpenedId', value: accountOpenedId },
  ] },
  { tags: [{ key: 'scopes.accountOpenedId', value: accountOpenedId }] },
  // The command's own ID: matches only if an earlier attempt committed.
  { tags: [
    { key: '__eventType', value: 'MoneyDebited' },
    { key: 'moneyDebitedId', value: moneyDebitedId },
  ] },
];

for (;;) {
  const latest = await client.getLatestByCriteria({
    boundary: 'accounts',
    criteria: accountCriteria,
  });
  if (latest.results[2].event) return; // an earlier attempt committed this debit

  const balance = latest.results[1].event?.data.balanceAfter
    ?? latest.results[0].event?.data.balance
    ?? 0;
  if (balance < amount) throw new Error('insufficient funds');

  try {
    await client.saveEventsV2({
      boundary: 'accounts',
      consistency: [{
        query: { criteria: accountCriteria },
        position: latest.contextPosition,
      }],
      events: [{
        eventType: 'MoneyDebited',
        data: {
          moneyDebitedId,
          amount,
          balanceAfter: balance - amount,
          'scopes.accountOpenedId': accountOpenedId,
        },
      }],
    });
    return;
  } catch (error) {
    if (!error.message.includes('AlreadyExists')) throw error;
    // Context changed between read and write, so loop re-reads and re-decides.
  }
}
```

  </TabItem>
  <TabItem value="java" label="Java">

```java
String moneyDebitedId = "018f2d5e-00a1-7000-8000-0000000000a1"; // stable per command
String accountOpenedId = "018f2d5e-2001-7000-8000-000000000001";
Eventstore.Query accountQuery = Eventstore.Query.newBuilder()
    .addCriteria(Eventstore.Criterion.newBuilder()
        .addTags(Eventstore.Tag.newBuilder().setKey("__eventType").setValue("AccountOpened").build())
        .addTags(Eventstore.Tag.newBuilder().setKey("accountOpenedId").setValue(accountOpenedId).build())
        .build())
    .addCriteria(Eventstore.Criterion.newBuilder()
        .addTags(Eventstore.Tag.newBuilder().setKey("scopes.accountOpenedId").setValue(accountOpenedId).build())
        .build())
    // The command's own ID: matches only if an earlier attempt committed.
    .addCriteria(Eventstore.Criterion.newBuilder()
        .addTags(Eventstore.Tag.newBuilder().setKey("__eventType").setValue("MoneyDebited").build())
        .addTags(Eventstore.Tag.newBuilder().setKey("moneyDebitedId").setValue(moneyDebitedId).build())
        .build())
    .build();

while (true) {
    Eventstore.GetLatestByCriteriaResponse latest = client.getLatestByCriteria(
        Eventstore.GetLatestByCriteriaRequest.newBuilder()
            .setBoundary("accounts")
            .addAllCriteria(accountQuery.getCriteriaList())
            .build());
    if (latest.getResults(2).hasEvent()) return; // an earlier attempt committed this debit

    long balance = readBalance(latest); // application reads carried state
    if (balance < amount) throw new IllegalStateException("insufficient funds");

    try {
        client.saveEventsV2(Eventstore.SaveEventsV2Request.newBuilder()
            .setBoundary("accounts")
            .addConsistency(Eventstore.ConsistencyObservation.newBuilder()
                .setQuery(accountQuery)
                .setPosition(latest.getContextPosition()))
            .addEvents(Eventstore.EventToSave.newBuilder()
                .setEventType("MoneyDebited")
                .setData(debitJson(moneyDebitedId, accountOpenedId, amount, balance - amount))
                .build())
            .build());
        return;
    } catch (OptimisticConcurrencyException conflict) {
        // Context changed between read and write, so loop re-reads and re-decides.
    }
}
```

  </TabItem>
  <TabItem value="grpcurl" label="grpcurl">

`grpcurl` is not suited to retry loops because it makes one call. Use it to reproduce a single conflict:

```bash
grpcurl -plaintext -H "$AUTH" -d @ localhost:5005 orisun.EventStore/SaveEventsV2 <<EOF
{
  "boundary": "accounts",
  "consistency": [{
    "position": {"commit_position": 2, "prepare_position": 1},
    "query": {"criteria": [
      {"tags": [
        {"key": "__eventType", "value": "AccountOpened"},
        {"key": "accountOpenedId", "value": "018f2d5e-2001-7000-8000-000000000001"}
      ]},
      {"tags": [{"key": "scopes.accountOpenedId", "value": "018f2d5e-2001-7000-8000-000000000001"}]},
      {"tags": [
        {"key": "__eventType", "value": "MoneyDebited"},
        {"key": "moneyDebitedId", "value": "018f2d5e-00a1-7000-8000-0000000000a1"}
      ]}
    ]}
  }],
  "events": [{
    "event_type": "MoneyDebited",
    "data": "{\"moneyDebitedId\":\"018f2d5e-00a1-7000-8000-0000000000a1\",\"amount\":40,\"balanceAfter\":60,\"scopes.accountOpenedId\":\"018f2d5e-2001-7000-8000-000000000001\"}"
  }]
}
EOF
```

  </TabItem>
</Tabs>

### Ambiguous failures: "maybe it committed"

A timeout *after* the server received the save but *before* you got the response is ambiguous because the command may have committed. Treat it like a conflict: re-read the context. Because the command-stable ID is in the event data and in the context query, the re-read finds your own committed event if the first attempt succeeded; do not apply it again. If it finds nothing, re-run business validation before retrying. Resending the exact save is also safe: if the first attempt committed, the observation is stale and Orisun returns `ALREADY_EXISTS`. A blind retry is safe only when the original write necessarily advanced one of the reused observations.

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
| Recover from a lost response | Re-read the context before retrying |
