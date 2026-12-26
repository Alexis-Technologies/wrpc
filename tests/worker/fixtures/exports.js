'use strict';

// Handlers of a file, by every way a file exports them.

const { transfer } = require('../../../src/worker/index.js');

module.exports = async (_context, args) => ({ by: 'default', args });
module.exports.moved = async (_context, { size }) => {
  const bytes = new Uint8Array(size);
  return transfer({ bytes }, [bytes.buffer]);
};
module.exports.count = async function* (_context, { to }) {
  for (let n = 1; n <= to; n++) yield n;
};
module.exports.number = 7;
