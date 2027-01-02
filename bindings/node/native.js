'use strict';

const fs = require('node:fs');
const path = require('node:path');
const platforms = require('./platforms.json');

// Go libraries crash the process when they load under musl, so this must be known
// before anything is loaded.
function usesMusl() {
  if (process.platform !== 'linux') return false;
  process.report.excludeNetwork = true; // Looking up network names can be slow.
  return !process.report.getReport().header.glibcVersionRuntime;
}

function load() {
  const platform = `${process.platform}-${process.arch}`;
  if (usesMusl()) {
    throw new Error('@orisun/embedded does not run on Alpine or other musl-based Linux. Use an image with glibc, such as node:22-slim.');
  }
  const local = path.join(__dirname, 'build', 'orisun.node'); // Exists in a source checkout only.
  if (fs.existsSync(local)) return require(local);
  if (!platforms.includes(platform)) {
    throw new Error(`@orisun/embedded does not support ${platform}. It supports ${platforms.join(', ')}.`);
  }
  const name = `@orisun/embedded-${platform}`;
  try {
    return require(`${name}/orisun.node`);
  } catch (cause) {
    if (cause.code !== 'MODULE_NOT_FOUND') throw cause;
    throw new Error(
      `${name} is not installed. Install @orisun/embedded on the system that runs it, without omitting optional dependencies.`,
      { cause },
    );
  }
}

module.exports = load();
