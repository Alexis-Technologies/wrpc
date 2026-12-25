'use strict';

// The application's own tasks, in the Piscina it shares with wRPC.

const { threadId } = require('node:worker_threads');

module.exports = async ({ ms = 0, n = 0 }) => {
  await new Promise((resolve) => setTimeout(resolve, ms));
  return { double: n * 2, threadId };
};
