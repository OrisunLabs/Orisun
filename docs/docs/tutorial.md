---
id: tutorial
title: "Tutorial: A Consistent Ledger"
description: Build an account ledger end to end with Command Context Consistency, indexes, and a live subscription.
---

This tutorial builds a small account ledger and walks through the core Orisun
workflow: save events, scope a consistency check with a query, handle a
concurrency conflict, index the query fields, and keep a read model current.

Start from the SQLite program in [Getting Started](./getting-started). The code
below uses its imports plus `encoding/json` and `errors`.

## The scenario

Money moves between two accounts by transfer. A transfer posts two events in the same atomic write: a debit on the source account and a credit on the destination account. That is the double-entry invariant: the two legs of a transfer commit together or not at all, so the ledger's total balance never drifts. The additional invariant: an account must not be debited below zero. If two transfers are decided from the same source balance, both must not commit. Command Context Consistency gives the application that protection.

Following the [scoping events](./patterns/event-scopes) pattern, an account has no separate entity identity. It *is* its `AccountOpened` event. Later events reference that event's own ID, not a hand-rolled `account_id` foreign key.

Create the ledger's boundary with the `ensureBoundary` function from Getting
Started:

```go
err = ensureBoundary(ctx, store, boundary.Definition{
	Name:        "accounts",
	Description: "Ledger",
	Placement:   boundary.Placement{Backend: "sqlite", Namespace: "accounts"},
})

```

## 1. Open two accounts

`AccountOpened` is a scope root: the command that opens the account generates a stable ID once and records it in the payload as `accountOpenedId`, and that ID becomes the account's identity. The observation says "no such account existed when I looked". Its position, `{-1, -1}`, means the query matched nothing:

```go
func openAccount(ctx context.Context, store *sqlite.Store, id string, balance int) error {
	position := orisun.NotExistsPosition() // no event matched
	_, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{
		EventType: "AccountOpened",
		Data:      map[string]any{"accountOpenedId": id, "balance": balance},
	}}, "accounts", []*orisun.ConsistencyObservation{{
		Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{
			{Key: "__eventType", Value: "AccountOpened"},
			{Key: "accountOpenedId", Value: id},
		}}}},
		Position: &position,
	}})
	return err
}
```

Open the source account with a balance of 100 and the destination with 0:

```go
source := "018f2d5e-2001-7000-8000-000000000001"
destination := "018f2d5e-2002-7000-8000-000000000002"

if err := openAccount(ctx, store, source, 100); err != nil {
	return err
}
if err := openAccount(ctx, store, destination, 0); err != nil {
	return err
}
```

Opening the same account twice fails with `CodeAlreadyExists`. The two opens are
independent contexts, so they could run concurrently.

Orisun makes the event type available to queries as `__eventType`. You do not
need to repeat it in `Data`.

## 2. Describe what a transfer reads

A transfer's context spans both accounts: the source balance decides whether the debit is valid, and neither account may have moved since the read. Each account needs two criteria, its `AccountOpened` root and any later event scoped to it:

```go
func accountCriteria(ids ...string) []orisun.ReadCriterion {
	var criteria []orisun.ReadCriterion
	for _, id := range ids {
		criteria = append(criteria,
			orisun.ReadCriterion{Tags: []orisun.ReadTag{
				{Key: "__eventType", Value: "AccountOpened"},
				{Key: "accountOpenedId", Value: id},
			}},
			orisun.ReadCriterion{Tags: []orisun.ReadTag{
				{Key: "scopes.accountOpenedId", Value: id},
			}},
		)
	}
	return criteria
}

// observe pairs the criteria a command read with the position it saw.
func observe(criteria []orisun.ReadCriterion, latest orisun.LatestByCriteriaBatch) *orisun.ConsistencyObservation {
	query := &orisun.Query{}
	for _, criterion := range criteria {
		tags := make([]*orisun.Tag, len(criterion.Tags))
		for i, tag := range criterion.Tags {
			tags[i] = &orisun.Tag{Key: tag.Key, Value: tag.Value, Operator: tag.Operator}
		}
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: tags})
	}
	return &orisun.ConsistencyObservation{
		Query: query,
		Position: &orisun.Position{
			CommitPosition:  latest.ContextCommitPosition,
			PreparePosition: latest.ContextPreparePosition,
		},
	}
}
```

The `scopes.accountOpenedId` criterion deliberately omits `__eventType`: it matches any later event scoped to that account, whether a debit or a credit, so the read always returns the account's freshest movement.

`observe` turns the same criteria into the consistency observation for the save.
Its one position belongs to the complete four-criterion OR query, not to any
single criterion. See
[one OR query, one position](./concepts/command-context-consistency#one-or-query-one-position).

Each movement carries the balance after it, so the current balance needs only the
latest event:

```go
// balance prefers the latest movement and falls back to the opening event.
func balance(opened, moved orisun.LatestCriterionMatch) (int, error) {
	if !opened.Found {
		return 0, errors.New("account is not open")
	}
	var state struct {
		Balance      int `json:"balance"`
		BalanceAfter int `json:"balanceAfter"`
	}
	if moved.Found {
		err := json.Unmarshal([]byte(moved.Event.Data), &state)
		return state.BalanceAfter, err
	}
	err := json.Unmarshal([]byte(opened.Event.Data), &state)
	return state.Balance, err
}
```

## 3. Transfer with a double-entry write

`GetLatestByCriteria` returns the latest match of every criterion from one
snapshot. The decision, `from < t.Amount`, lives in application code. The save
posts both legs in one call, so either both commit or neither does:

```go
type Transfer struct {
	// Generated once per command and reused on every retry.
	DebitID, CreditID string
	From, To          string
	Amount            int
}

var ErrInsufficientFunds = errors.New("insufficient funds")

func transfer(ctx context.Context, store *sqlite.Store, t Transfer) error {
	criteria := accountCriteria(t.From, t.To)
	latest, err := store.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{
		Boundary: "accounts",
		Criteria: criteria,
	})
	if err != nil {
		return err
	}

	// Matches line up with the criteria: two per account.
	from, err := balance(latest.Matches[0], latest.Matches[1])
	if err != nil {
		return err
	}
	to, err := balance(latest.Matches[2], latest.Matches[3])
	if err != nil {
		return err
	}
	if from < t.Amount {
		return ErrInsufficientFunds
	}

	_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
		{
			EventType: "MoneyDebited",
			Data: map[string]any{
				"moneyDebitedId":         t.DebitID,
				"amount":                 t.Amount,
				"balanceAfter":           from - t.Amount,
				"scopes.accountOpenedId": t.From,
			},
		},
		{
			EventType: "MoneyCredited",
			Data: map[string]any{
				"moneyCreditedId":        t.CreditID,
				"amount":                 t.Amount,
				"balanceAfter":           to + t.Amount,
				"scopes.accountOpenedId": t.To,
				"scopes.moneyDebitedId":  t.DebitID,
			},
		},
	}, "accounts", []*orisun.ConsistencyObservation{observe(criteria, latest)})
	return err
}
```

The credit links back to its debit through `scopes.moneyDebitedId`, so the two
legs can be found from either side without an invented transfer ID.

The save commits only if the complete query still has the same latest matching
position. If either account has moved, both legs are rejected.

### When the command performs another read

If the transfer also reads a daily-limit policy in a separate call, keep that
read as a second observation:

```go
[]*orisun.ConsistencyObservation{
	observe(criteria, latest),
	observe(limitCriteria, latestLimit),
}
```

Do not merge positions or keep only the newest one. Each position describes only
its own complete query. `SaveEventsV2` checks both in the write transaction and
rejects the whole transfer if either changed.

## 4. Handle the conflict

If two transfers were decided against the same balance, one save loses the race
with `CodeAlreadyExists`. That is a concurrency signal, not a fault. Read again
and decide again; the transfer may no longer be valid:

```go
func transferWithRetry(ctx context.Context, store *sqlite.Store, t Transfer) error {
	for {
		err := transfer(ctx, store, t)
		if eventstore.CodeOf(err) != eventstore.CodeAlreadyExists {
			return err // nil, a business rejection, or a real failure
		}
		// An account moved after the read: read again and decide again.
	}
}
```

With a balance of 100, four concurrent transfers of 30 end with three commits and
one `ErrInsufficientFunds`, in every interleaving.

Generate `DebitID` and `CreditID` once per transfer and reuse them on every retry. Adding a `moneyDebitedId` criterion to the context also lets a retry find its own committed transfer after an unclear failure instead of posting it twice. See [Idempotency & Retry](./patterns/idempotency-and-retry) for the full pattern.

## 5. Index the query fields

Transfers filter on the account root (`__eventType` plus `accountOpenedId`) and on
later movements (`scopes.accountOpenedId`). Create both indexes when the
application starts; repeating the same definition is harmless:

```go
func createIndexes(ctx context.Context, store *sqlite.Store) error {
	if err := store.CreateBoundaryIndex(ctx, "accounts", "account_root",
		[]orisun.BoundaryIndexField{{JsonKey: "accountOpenedId", ValueType: "text"}},
		[]orisun.BoundaryIndexCondition{{Key: "__eventType", Operator: "=", Value: "AccountOpened"}},
		orisun.IndexCombinatorAND,
	); err != nil {
		return err
	}
	return store.CreateBoundaryIndex(ctx, "accounts", "account_scope",
		[]orisun.BoundaryIndexField{{JsonKey: "scopes.accountOpenedId", ValueType: "text"}},
		nil, orisun.IndexCombinatorAND,
	)
}
```

The read and the consistency check can now both use them. See
[Indexing](./concepts/indexing).

## 6. Project to a read model

A subscription replays history and then continues with new events as they commit.
It calls your function with one event at a time, in position order:

```go
func project(ctx context.Context, store *sqlite.Store, apply func(eventstore.ReadEvent) error) error {
	after := eventstore.BeginningPosition() // or the last checkpoint you saved
	return store.SubscribeToEvents(ctx, eventstore.SubscribeRequest{
		Boundary:       "accounts",
		SubscriberName: "balance-projector",
		AfterPosition:  &after,
	}, func(_ context.Context, event eventstore.ReadEvent) error {
		// Update the read model and save event.Position in one transaction.
		return apply(event)
	})
}
```

`SubscribeToEvents` blocks, so run it in its own goroutine. It returns when the
context is canceled or the function returns an error.

Save the event's position with the read model and start from it after a restart.
Delivery is at least once, so skip any event at or before the saved position. See
[Delivery Guarantees](./concepts/delivery-guarantees).

## What you built

- A consistency boundary scoped by event content across two accounts, not a fixed stream or an entity table. See [Command Context Consistency](./concepts/command-context-consistency).
- Accounts identified by the `accountOpenedId` in their `AccountOpened` event. See [Event Scopes](./patterns/event-scopes).
- A double-entry write where a debit and its credit commit together or not at all.
- A command that refuses to act on stale balances, and retries safely.
- Indexes that keep the context query fast.
- A recoverable projection over the same event log.
