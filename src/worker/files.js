'use strict';

// The files threads load: where one is, and the export of one that is a
// handler — `worker: { file, name }` — loaded where it runs, once a thread.

const path = require('node:path');
const { fileURLToPath, pathToFileURL } = require('node:url');

const { ConfigError } = require('../errors.js');

const isFileUrl = (file) => (file instanceof URL ? file.protocol === 'file:' : file.startsWith('file:'));

/** Whether `file` says where it is by itself: a relative path would be looked for from wherever the process stands. */
const isLocated = (file) =>
  file instanceof URL ? isFileUrl(file) : typeof file === 'string' && (isFileUrl(file) || path.isAbsolute(file));

/** The absolute path of a file given by one, or by a `file:` URL; `label` names the option. */
const pathOf = (file, label) => {
  if (!isLocated(file)) throw new ConfigError(`${label} must be an absolute path or a file: URL`);
  return isFileUrl(file) ? fileURLToPath(file) : file;
};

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

module.exports = { isLocated, pathOf, loadHandler };
