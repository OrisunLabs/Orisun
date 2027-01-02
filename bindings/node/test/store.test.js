'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { test } = require('node:test');
const { Worker } = require('node:worker_threads');
const { open, BEGINNING, NOT_EXISTS } = require('..');

function tempDir(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'orisun-node-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

const sqlite = { name: 'sqlite', create: (t) => ({ dir: tempDir(t), logLevel: 'error' }) };

// Set ORISUN_TEST_POSTGRES to {"host","port","database","user","password"} as JSON. Each
// test gets its own schemas.
const postgres = {
  name: 'postgres',
  create: (t) => ({
    dir: tempDir(t),
    logLevel: 'error',
    postgres: { ...JSON.parse(process.env.ORISUN_TEST_POSTGRES), adminSchema: `test_${randomBytes(6).toString('hex')}` },
  }),
};

async function openStore(t, options = sqlite.create(t)) {
  const store = await open(options);
  t.after(() => store.close().catch(() => {}));
  await store.ensureBoundary('orders', options.postgres && { schema: options.postgres.adminSchema });
  return store;
}

function testEachBackend(name, run) {
  test(`${name} (sqlite)`, (t) => run(t, sqlite));
  test(`${name} (postgres)`, { skip: !process.env.ORISUN_TEST_POSTGRES && 'ORISUN_TEST_POSTGRES is not set' }, (t) => run(t, postgres));
}

const placed = (order, extra) => ({ type: 'Placed', data: { order, ...extra }, metadata: { source: 'test' } });

testEachBackend('saved events survive closing and opening the store', async (t, backend) => {
  const options = backend.create(t);
  let store = await openStore(t, options);
  const position = await store.append({ boundary: 'orders', events: [placed('1', { note: 'é 🎉' }), placed('2')] });
  await store.close();

  store = await openStore(t, options);
  const events = await store.read({ boundary: 'orders' });
  assert.deepEqual(events.map((e) => e.data), [{ order: '1', note: 'é 🎉' }, { order: '2' }]);
  assert.deepEqual(events[1].position, position);
  assert.deepEqual(events[0].metadata, { source: 'test' });
  assert.ok(events[0].createdAt instanceof Date && !Number.isNaN(events[0].createdAt.getTime()));
  assert.equal((await store.read({ boundary: 'orders', criteria: [{ order: '2' }] })).length, 1);
});

testEachBackend('a stale context is rejected', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  const criteria = [{ order: '1' }];
  const before = await store.latest({ boundary: 'orders', criteria });
  assert.deepEqual(before, { events: [null], position: NOT_EXISTS });

  const save = () => store.append({
    boundary: 'orders', events: [placed('1')], consistency: [{ criteria, position: before.position }],
  });
  const results = await Promise.allSettled(Array.from({ length: 20 }, save));
  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1);
  for (const { reason } of results.filter((r) => r.status === 'rejected')) assert.equal(reason.code, 'ALREADY_EXISTS');
  const after = await store.latest({ boundary: 'orders', criteria });
  assert.equal(after.events[0].data.order, '1');
});

testEachBackend('invalid events are rejected with a code', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  for (const events of [[], [{ type: '' }], [{ type: 'A', data: [1] }], [{ type: 'A', metadata: 'text' }]]) {
    await assert.rejects(store.append({ boundary: 'orders', events }), { code: 'INVALID_ARGUMENT' });
  }
  await assert.rejects(store.read({ boundary: 'missing' }), { code: 'FAILED_PRECONDITION' });
});

testEachBackend('more idle subscriptions than worker threads do not block the store', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  const loops = Array.from({ length: 12 }, async (_, i) => {
    const seen = [];
    for await (const event of store.subscribe({ boundary: 'orders', name: `s${i}`, after: BEGINNING })) {
      seen.push(event.data.order);
      if (seen.length === 2) return seen;
    }
  });
  await store.append({ boundary: 'orders', events: [placed('first')] });
  await new Promise((resolve) => setTimeout(resolve, 300));
  await fs.promises.stat('.'); // Uses a worker thread.
  await store.append({ boundary: 'orders', events: [placed('second')] });
  for (const seen of await Promise.all(loops)) assert.deepEqual(seen, ['first', 'second']);
});

testEachBackend('a subscription resumes after a position and frees its name', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  const first = await store.append({ boundary: 'orders', events: [placed('1')] });
  await store.append({ boundary: 'orders', events: [placed('2'), placed('3')] });
  for (const [after, expected] of [[BEGINNING, '1'], [first, '2']]) {
    for await (const event of store.subscribe({ boundary: 'orders', name: 'projector', after })) {
      assert.equal(event.data.order, expected);
      break;
    }
  }
});

testEachBackend('a name that is in use is refused, and closing ends the running loop', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  await store.append({ boundary: 'orders', events: [placed('1')] });
  const running = store.subscribe({ boundary: 'orders', name: 'projector', after: BEGINNING });
  await running.next();
  await assert.rejects(store.subscribe({ boundary: 'orders', name: 'projector', after: BEGINNING }).next(), { code: 'ALREADY_EXISTS' });

  const waiting = running.next();
  await Promise.all([store.close(), store.close()]);
  assert.deepEqual(await waiting, { value: undefined, done: true });
  await assert.rejects(store.read({ boundary: 'orders' }), { code: 'UNAVAILABLE' });
});

function run(script, dir) {
  const child = spawn(process.execPath, ['-e', script, dir], { cwd: path.join(__dirname, '..'), stdio: ['ignore', 'pipe', 'inherit'] });
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk; child.emit('output', output); });
  return { child, exited: new Promise((resolve) => child.on('close', (code, signal) => resolve({ code, signal, output }))) };
}

testEachBackend('indexes can be created, listed, and dropped', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  const definition = {
    boundary: 'orders', name: 'placed_amount', fields: [{ key: 'order' }, { key: 'amount', type: 'numeric' }],
    where: { __eventType: 'Placed', amount: { gte: 10 } },
  };
  await store.append({ boundary: 'orders', events: [placed('1', { amount: 15 }), placed('2', { amount: 5 })] });
  await store.createIndex(definition);
  await store.createIndex(definition);
  await assert.rejects(store.createIndex({ ...definition, fields: [{ key: 'other' }] }), { code: 'ALREADY_EXISTS' });
  await assert.rejects(store.createIndex({ ...definition, where: { amount: { ne: 1 } } }), TypeError);

  assert.deepEqual(await store.listIndexes({ boundary: 'orders' }), [{
    name: 'placed_amount', any: false, state: 'ready',
    fields: [{ key: 'order', type: 'text' }, { key: 'amount', type: 'numeric' }],
    conditions: [{ key: '__eventType', operator: '=', value: 'Placed' }, { key: 'amount', operator: '>=', value: '10' }],
  }]);
  const found = await store.read({ boundary: 'orders', criteria: [{ __eventType: 'Placed', amount: { gte: 10 } }] });
  assert.deepEqual(found.map((e) => e.data.order), ['1']);

  await store.dropIndex({ boundary: 'orders', name: 'placed_amount' });
  assert.deepEqual(await store.listIndexes({ boundary: 'orders' }), []);
});

testEachBackend('closing ends a loop that is busy with an event', async (t, backend) => {
  const store = await openStore(t, backend.create(t));
  await store.append({ boundary: 'orders', events: [placed('1'), placed('2')] });
  let handled = 0;
  for await (const _ of store.subscribe({ boundary: 'orders', name: 'projector', after: BEGINNING })) {
    handled++;
    await store.close();
  }
  assert.equal(handled, 1);
});

test('an unreachable database rejects the call and does not delay the end of the process', async (t) => {
  await assert.rejects(open({ dir: tempDir(t), logLevel: 'error', postgres: { host: '127.0.0.1', port: 1 } }), /connect to PostgreSQL/);

  const silent = net.createServer(() => {}).listen(0, '127.0.0.1');
  t.after(() => silent.close());
  await once(silent, 'listening');
  const connected = once(silent, 'connection');
  const { exited } = run(`
    require('.').open({ dir: process.argv[1], logLevel: 'error', postgres: { host: '127.0.0.1', port: ${silent.address().port} } });
    setTimeout(() => process.exit(3), 500);`, tempDir(t));
  const [socket] = await connected;
  t.after(() => socket.destroy());
  const started = Date.now();
  assert.equal((await exited).code, 3);
  assert.ok(Date.now() - started < 5000);
});

test('a directory belongs to one store until it closes', async (t) => {
  const dir = tempDir(t);
  const inUse = { code: 'FAILED_PRECONDITION', message: /already in use/ };
  const openElsewhere = () => run(`
    require('.').open({ dir: process.argv[1], logLevel: 'error' })
      .then((store) => store.close())
      .then(() => console.log('opened'), (error) => console.log(error.code));`, dir).exited;

  let store = await openStore(t, { dir, logLevel: 'error' });
  await assert.rejects(open({ dir, logLevel: 'error' }), inUse);
  assert.equal((await openElsewhere()).output, 'FAILED_PRECONDITION\n');
  await store.append({ boundary: 'orders', events: [placed('1')] }); // The refused stores did no harm.

  await store.close();
  assert.equal((await openElsewhere()).output, 'opened\n');
  store = await openStore(t, { dir, logLevel: 'error' });
  assert.equal((await store.read({ boundary: 'orders' })).length, 1);
});

test('the application handles its own signals', async (t) => {
  const { child, exited } = run(`
    const { open } = require('.');
    open({ dir: process.argv[1], logLevel: 'error' }).then(async (store) => {
      process.on('SIGTERM', async () => { await store.close(); console.log('closed'); process.exit(7); });
      await store.ensureBoundary('orders');
      await store.append({ boundary: 'orders', events: [{ type: 'A' }] });
      // Signal only once the loop runs: subscribing to a closed store is an error.
      for await (const _ of store.subscribe({ boundary: 'orders', name: 's', after: { commit: 0, prepare: 0 } })) console.log('ready');
    });`, tempDir(t));
  await new Promise((resolve) => child.once('output', resolve));
  child.kill('SIGTERM');
  const { code, output } = await exited;
  assert.match(output, /closed/);
  assert.equal(code, 7);
});

test('an open but idle store lets the process exit', async (t) => {
  const { exited } = run(`require('.').open({ dir: process.argv[1], logLevel: 'error' }).then(() => console.log('open'));`, tempDir(t));
  assert.deepEqual(await exited, { code: 0, signal: null, output: 'open\n' });
});

// Stops a worker that runs the script with `open` and `dir`, once it posts a message.
async function stopWorker(dir, script) {
  const worker = new Worker(`
    const { parentPort, workerData: { dir, module } } = require('node:worker_threads');
    const { open } = require(module);
    (async () => { ${script} })();`, { eval: true, workerData: { dir, module: path.join(__dirname, '..') } });
  await new Promise((resolve, reject) => worker.once('message', resolve).once('error', reject));
  await worker.terminate();
}

test('stopping a worker during its calls releases its store', async (t) => {
  const dir = tempDir(t);
  for (let i = 0; i < 5; i++) {
    await stopWorker(dir, `
      const store = await open({ dir, logLevel: 'error' });
      await store.ensureBoundary('orders');
      store.subscribe({ boundary: 'orders', name: 's' }).next();
      await store.append({ boundary: 'orders', events: [{ type: 'A' }] });
      parentPort.postMessage('running');
      for (;;) await store.append({ boundary: 'orders', events: [{ type: 'A' }] });`);
  }
  const store = await openStore(t, { dir, logLevel: 'error' });
  assert.ok((await store.read({ boundary: 'orders' })).length >= 5);
});

test('stopping a worker while it opens a store releases the directory', async (t) => {
  for (let i = 0; i < 5; i++) {
    const dir = tempDir(t);
    await stopWorker(dir, `open({ dir, logLevel: 'error' }); parentPort.postMessage('opening');`);
    await (await open({ dir, logLevel: 'error' })).close();
  }
});

test('stopping a worker leaves the stores of other threads open', async (t) => {
  const store = await openStore(t);
  await stopWorker(tempDir(t), `await open({ dir, logLevel: 'error' }); parentPort.postMessage('open');`);
  await store.append({ boundary: 'orders', events: [placed('1')] });
});
