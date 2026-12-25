'use strict';

// The export of a file that is a handler: `worker: { file, name }`. Loaded
// where it runs, and once a thread.

const { pathToFileURL } = require('node:url');

const { ConfigError } = require('../errors.js');

const files = new Map();
const loadHandler = async (file, name) => {
  let loaded = files.get(file);
  if (loaded === undefined) {
    const url = file.startsWith('file:') ? file : pathToFileURL(file).href;
    loaded = import(url);
    files.set(file, loaded);
    // One that did not load may be there the next time.
    loaded.catch(() => files.delete(file));
  }
  const exported = await loaded;
  const found = name === 'default' ? exported.default : (exported[name] ?? exported.default?.[name]);
  if (typeof found === 'function') return found;
  throw new ConfigError(`${file} exports no function '${name}'`);
};

module.exports = { loadHandler };
