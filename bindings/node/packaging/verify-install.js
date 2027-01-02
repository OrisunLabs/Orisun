'use strict';

// Installs the packages in a directory into a new project, as an application would,
// and uses a store. npm runs offline, so nothing can come from the registry.
//   node verify-install.js <directory> [--unsupported]
// With --unsupported, the system must be refused with an explanation.

const assert = require('node:assert/strict');
const { execFileSync, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const [directory, unsupported] = process.argv.slice(2);
const project = fs.mkdtempSync(path.join(os.tmpdir(), 'orisun-install-'));
const manifest = { private: true, dependencies: {}, optionalDependencies: {} };
for (const file of fs.readdirSync(directory).filter((name) => name.endsWith('.tgz'))) {
  const [, platform] = file.match(/^orisun-embedded-(?:([a-z]+-[a-z0-9]+)-)?\d/);
  const group = platform ? manifest.optionalDependencies : manifest.dependencies;
  group[platform ? `@orisun/embedded-${platform}` : '@orisun/embedded'] = `file:${path.resolve(directory, file)}`;
}
assert.equal(Object.keys(manifest.dependencies).length, 1, 'the main package is missing');
fs.writeFileSync(path.join(project, 'package.json'), JSON.stringify(manifest));
execFileSync('npm', ['install', '--offline', '--no-audit', '--no-fund'], { cwd: project, stdio: 'inherit' });
console.log('installed:', fs.readdirSync(path.join(project, 'node_modules/@orisun')).join(', '));

fs.writeFileSync(path.join(project, 'app.mjs'), `
  import { open } from '@orisun/embedded';
  const store = await open({ dir: './data' });
  await store.ensureBoundary('orders');
  await store.append({ boundary: 'orders', events: [{ type: 'Placed', data: { order: '1' } }] });
  for await (const event of store.subscribe({ boundary: 'orders', name: 'app', after: { commit: 0, prepare: 0 } })) {
    console.log(event.type, event.data.order);
    break;
  }
  await store.close();
`);
const { status, signal, stdout, stderr } = spawnSync(process.execPath, ['app.mjs'], { cwd: project, encoding: 'utf8', timeout: 60_000 });
if (unsupported) {
  assert.match(stderr, /does not run on Alpine/);
  assert.equal(status, 1);
  console.log('refused with an explanation');
} else {
  assert.deepEqual({ status, signal, stdout }, { status: 0, signal: null, stdout: 'Placed 1\n' }, stderr);
  console.log('a store works');
}
fs.rmSync(project, { recursive: true });
