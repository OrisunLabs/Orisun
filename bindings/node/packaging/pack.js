'use strict';

// Writes npm packages to dist/:
//   node packaging/pack.js main            the package that applications install
//   node packaging/pack.js linux-x64       the binaries in build/, for one system
// npm installs only the binaries that fit the system, as optional dependencies.

const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const platforms = require('../platforms.json');

const root = path.join(__dirname, '..');
const { private: _, scripts, files, ...common } = require('../package.json');

function pack(manifest, sources) {
  const stage = fs.mkdtempSync(path.join(os.tmpdir(), 'orisun-pack-'));
  try {
    for (const source of [...sources, 'README.md', '../../LICENSE']) {
      fs.copyFileSync(path.join(root, source), path.join(stage, path.basename(source)));
    }
    fs.writeFileSync(path.join(stage, 'package.json'), `${JSON.stringify(manifest, null, 2)}\n`);
    const dist = path.join(root, 'dist');
    fs.mkdirSync(dist, { recursive: true });
    execFileSync('npm', ['pack', '--silent', '--pack-destination', dist], { cwd: stage, stdio: 'inherit' });
  } finally {
    fs.rmSync(stage, { recursive: true });
  }
}

const target = process.argv[2];
if (target === 'main') {
  const optionalDependencies = Object.fromEntries(platforms.map((platform) => [`${common.name}-${platform}`, common.version]));
  pack({ ...common, files, optionalDependencies }, files);
} else if (platforms.includes(target)) {
  const [system, cpu] = target.split('-');
  const { main, types, ...shared } = common;
  pack({
    ...shared,
    name: `${common.name}-${target}`,
    description: `${target} binaries for ${common.name}`,
    os: [system],
    cpu: [cpu],
    ...(system === 'linux' && { libc: ['glibc'] }),
  }, ['build/orisun.node', `build/liborisun.${system === 'darwin' ? 'dylib' : 'so'}`]);
} else {
  console.error(`usage: node packaging/pack.js main|${platforms.join('|')}`);
  process.exit(1);
}
