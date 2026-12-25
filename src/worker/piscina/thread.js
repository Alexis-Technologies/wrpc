'use strict';

// What a thread of Piscina runs for wRPC: the file of every task it is given
// (`filename` of piscina.run()), so that the pool goes on running the
// application's own tasks beside them.
//
// Between two tasks such a thread stands in Atomics.wait() and hears nothing
// — no message, no timer (`atomics: 'sync'`, the default). So a task lasts as
// long as it has anything to say: a `job` until its call was answered and
// the streams its handler left open are over, a `link` until the group lets
// go of it.

const { threadId } = require('node:worker_threads');

const { Link } = require('../link.js');
const { loadEntry, answerOn, drive, serveWorker } = require('../host.js');
const { defineRouter } = require('../../rpc/router.js');
const { CANCEL } = require('../job.js');

const noop = () => {};

drive();

// The host of the group's file, made by the first task that needs it. A task
// for the export of a file needs none of its own.
const hosts = new Map();
const hostOf = (init) => {
  const key = `${init.group} ${init.file}`;
  let host = hosts.get(key);
  if (host === undefined) {
    host = makeHost(init);
    hosts.set(key, host);
    // One that did not load may the next time.
    host.catch(() => hosts.delete(key));
  }
  return host;
};

const makeHost = async (init) => {
  const entry =
    init.file === null ? serveWorker({ router: defineRouter({}), logger: false }) : await loadEntry(init.file);
  const host = entry.host();
  await host.load(null, init);
  return host;
};

/** A thread that stays: its link is answered as that of a thread of wRPC's own. */
const link = ({ port }) =>
  new Promise((resolve) => {
    answerOn(port, ({ file }) => loadEntry(file)).onClose = resolve;
  });

/** One call, over `port` or over a port of whoever asked for the thread. */
const job = async ({ port, init }) => {
  const links = new Set();
  // Loaded while the port fills up: whoever waits for it is told why not.
  const loading = hostOf(init);
  loading.catch(noop);
  let isOpened = false;
  let finish = null;
  const finished = new Promise((resolve) => {
    finish = resolve;
  });
  const serve = (served) => {
    links.add(served);
    served.isBrief = true;
    void loading.then((host) => (served.log = host.log), noop);
    served.onOpen = (channel, payload) => {
      isOpened = true;
      // A call that was taken back while it waited for a thread has that said
      // right behind it: one turn, and its handler never starts.
      let isCancelled = false;
      channel.onMessage = (type) => {
        isCancelled ||= type === CANCEL;
      };
      const open = (host) => {
        if (isCancelled) channel.close();
        else if (!channel.closed) host.open(served, channel, payload);
      };
      setImmediate(() => void loading.then(open, (error) => channel.close(error)));
    };
    served.onIdle = () => {
      if (isOpened) finish();
    };
    served.onClose = finish;
  };
  const control = new Link(port, { logger: globalThis.console });
  control.serve = {
    __proto__: null,
    peer: (given) => serve(new Link(given.port, { logger: globalThis.console })),
    // Let go of by somebody who never used it.
    released: () => {
      if (!isOpened) finish();
    },
  };
  serve(control);
  control.notify('started', threadId);
  await finished;
  for (const served of links) served.close();
};

/** What the router of the group lacks of what is meant to run in it. */
const check = async ({ init, expected }) => {
  const host = await hostOf(init);
  return host.check(expected);
};

module.exports = { link, job, check };
