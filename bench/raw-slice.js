'use strict';

// What a preParsing hook costs a host that has one: every packet read with
// its payload cut out as text (readRaw in src/raw.js) and parsed after the
// hook, against the one JSON.parse of a host without. And what the cut
// replaced: a parse of the whole, then the payload written again for the
// hook and parsed a second time — which is what the text of a payload costs
// where its carrier gives only the value (a codec that encodes objects).
//
//   node bench/raw-slice.js

const { bench } = require('./support/harness.js');
const { isolate } = require('./support/isolate.js');
const { readRaw } = require('../src/raw.js');
const { RAW_IN } = require('../src/wire.js');

const packetOf = (args) => JSON.stringify({ type: 'call', id: 'b1946ac9-2b64', method: 'items/create', args });
const small = packetOf({ name: 'Ada Lovelace', tags: ['math', 'engines'], active: true, score: 1815 });
const rows = Array.from({ length: 400 }, (_, i) => ({
  id: i,
  name: `row ${i}`,
  note: 'plain "quoted" text',
  on: true,
}));
const large = packetOf({ rows });

const whole = (text) => JSON.parse(text).args;
const cut = (text) => JSON.parse(readRaw(text)[RAW_IN]);
const twice = (text) => JSON.parse(JSON.stringify(JSON.parse(text).args));

const main = async () => {
  for (const [name, text] of [
    [`${small.length} B`, small],
    [`${(large.length / 1024).toFixed(0)} KB`, large],
  ]) {
    await bench(`${name}: parsed whole (no preParsing hook)`, () => whole(text));
    await bench(`${name}: the payload cut out, then parsed`, () => cut(text));
    await bench(`${name}: parsed, written for the hook, parsed again`, () => twice(text));
  }
};

if (!isolate(__filename)) main();
