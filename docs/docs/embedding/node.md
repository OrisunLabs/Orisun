---
title: Node.js Embedding
description: Run an Orisun store inside a Node.js application.
---

`@orisun/embedded` runs the same store as the Go packages, inside your Node.js
process. There is no server to start.

```bash
npm install @orisun/embedded
```

npm also installs the binaries for your system. You need neither Go nor a C compiler.

| Requirement | Supported |
| --- | --- |
| Node.js | 22 or newer |
| Linux | x64 and ARM64, with glibc 2.28 or newer |
| macOS | 13 or newer, Intel and Apple silicon |

Alpine Linux and Windows are not supported. In Docker, use a Debian-based image such
as `node:22-slim`.

## First program

```js title="app.mjs"
import { open, BEGINNING } from '@orisun/embedded';

const store = await open({ dir: './data' });
await store.ensureBoundary('orders');

await store.append({
  boundary: 'orders',
  events: [{ type: 'OrderPlaced', data: { orderId: 'o-1', amount: 45 } }],
});

for await (const event of store.subscribe({ boundary: 'orders', name: 'printer', after: BEGINNING })) {
  console.log(event.type, event.data.orderId);
  break;
}

await store.close();
```

`ensureBoundary` creates the boundary if it is missing and waits until you can use it.

## Open a store

With only `dir`, the store keeps SQLite files there. Only one store can use a
directory at a time, so do not run a SQLite store in Node.js cluster mode or in
several processes.

For PostgreSQL, pass the connection settings:

```js
const store = await open({
  dir: './data',
  postgres: { host: 'localhost', port: 5432, database: 'shop', user: 'app', password: process.env.DB_PASSWORD },
  natsUrl: 'nats://localhost:4222',
});
await store.ensureBoundary('orders', { schema: 'sales' });
```

| Option | Meaning |
| --- | --- |
| `dir` | SQLite files and the state of embedded NATS. Optional if you set both `postgres` and `natsUrl`. |
| `postgres` | `host`, `port`, `database`, `user`, `password`, `adminSchema`, `sslMode`. What you leave out comes from the [environment](../operations/configuration), then the defaults. |
| `natsUrl` | A NATS server with JetStream to use in place of the embedded one. Processes that share a database [should share one](../operations/deployment#several-processes). |
| `logLevel` | `debug`, `info`, `warn` (the default), or `error`. |

`schema` is where PostgreSQL keeps the boundary. It defaults to the boundary's name
and cannot change later.

## Save with a consistency check

Read the context, decide, then save with the position you read at. If a matching event
was saved in between, `append` rejects with `ALREADY_EXISTS` and saves nothing.

```js
async function cancelOrder(orderId) {
  const criteria = [{ orderId }];
  const { events: [last], position } = await store.latest({ boundary: 'orders', criteria });
  if (last?.type !== 'OrderPlaced') throw new Error('only a placed order can be cancelled');

  await store.append({
    boundary: 'orders',
    events: [{ type: 'OrderCancelled', data: { orderId } }],
    consistency: [{ criteria, position }],
  });
}
```

See [Command Context Consistency](../concepts/command-context-consistency) for the
model and [Idempotency & Retry](../patterns/idempotency-and-retry) for retries.

## Criteria

Criteria are a list of objects. An event matches if it meets every condition of any
one object:

```js
await store.read({
  boundary: 'orders',
  criteria: [
    { __eventType: 'OrderPlaced', amount: { gte: 40, lt: 100 } },
    { __eventType: 'OrderCancelled' },
  ],
});
```

The operators are `eq`, `ne`, `gt`, `gte`, `lt`, and `lte`. `read` also takes `count`,
`descending`, and `from`, a position that is included in the result.

## Subscribe

`subscribe` yields saved events after `after`, then new ones as they arrive. Orisun
waits for your loop body, so events never pile up in memory.

- Save `event.position` together with your own changes, and pass it as `after` when you
  start again. Orisun does not store it, and can deliver an event twice after a crash.
- A `name` can be in use once. A second loop with the same name fails with
  `ALREADY_EXISTS`.
- Leaving the loop releases the name. Closing the store ends the loop without an error.

## Indexes

```js
await store.createIndex({
  boundary: 'orders',
  name: 'placed_amount',
  fields: [{ key: 'amount', type: 'numeric' }],
  where: { __eventType: 'OrderPlaced' },
});
```

Use `listIndexes` and `dropIndex` to manage them. Index conditions do not support `ne`.
See [Indexing](../concepts/indexing).

## Errors

Orisun rejects with an `OrisunError`, whose `code` is one of the
[error codes](../api/eventstore#error-codes) in capitals, such as `ALREADY_EXISTS` or
`INVALID_ARGUMENT`.

## Shutdown

Orisun leaves signals to your application. Close the store before you exit:

```js
process.once('SIGTERM', async () => {
  await store.close();
  process.exit(0);
});
```

`close` lets running saves and reads finish. A store that a worker thread opened closes
when that worker stops.

## Limits

- Open one store and share it. Threads in one process cannot open the same SQLite
  directory twice.
- Event `data` goes through `JSON.parse`, so integers above `Number.MAX_SAFE_INTEGER`
  lose precision. Store them as strings.
