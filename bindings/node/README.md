# @orisun/embedded

The [Orisun](https://orisunlabs.github.io/Orisun/) event store, running inside your
Node.js process on SQLite or PostgreSQL.

```js
import { open } from '@orisun/embedded';

const store = await open({ dir: './data' });
await store.ensureBoundary('orders');
await store.append({ boundary: 'orders', events: [{ type: 'OrderPlaced', data: { orderId: '1' } }] });
console.log(await store.read({ boundary: 'orders' }));
await store.close();
```

Needs Node.js 22 or newer on Linux with glibc 2.28 or newer, or on macOS. It does not
run on Alpine Linux or Windows.
