'use strict';

// The wire-error builders, shared by the dispatcher, the subscription pump
// and every ServerTransport. Split out of transport.js so the dispatcher's
// only dependency on that file is gone: transport.js carries the HTTP and
// WebSocket transports (Buffer, cookies), none of which a browser-side
// peer host needs, while these three functions are pure.

const { STATUS_CODES } = require('../status.js');
const { statusIn } = require('../errors.js');

// A peer-controlled string on its way into a log line — a method, an id,
// a packet type: bounded before it becomes a record, because the line is
// the one place where "as long as maxPayload allows" is too long, and with
// nothing in it that ends or splits a line. A method named
// `x\n2026-11-16 ERROR admin logged in` used to be TWO lines of a console
// log, the second one the peer's own; a tab moved the columns of the line it
// was in. Every control character becomes a space (as `shown` does for a
// stream's name in src/streams.js). Anything that is not a string passes
// through as it is.
const CONTROL = /\p{Cc}|\u2028|\u2029/gu;

// The level of a line about something a PEER did and can do in a loop — a
// refusal, a malformed frame, an envelope that does not open: a warning the
// first time a key is seen, debug for `interval` after it. Whoever can send
// one can send it as fast as the link takes it, and a line per message made
// the log the thing that fell over. `max` bounds the keys where a peer has a
// say in them (a channel, a sender): past it the table starts over, which
// costs a repeated warning, never memory. One table per call.
const LOUD_INTERVAL = 10_000;

// What the peer is told. 4xx messages are written for the caller
// (validation, quotas, refusals) and travel as-is; a 5xx message is a server
// internal — an uncaught exception's text can carry paths, queries or stack
// fragments — so the peer gets the status line and the details stay in the
// server log, unless the error opts in with `expose = true` (which the
// router's own coded errors do: their messages are part of the protocol).
// The packet id is the correlation: the same id is on the server log line.
const publicErrorMessage = (code, error) => {
  const status = STATUS_CODES[code] || 'Unknown error';
  if (!error) return status;
  if (code < 500 || error.expose === true) return error.message;
  return status;
};

// `details` follows the exact same rule as the message: structured issue
// lists (validation paths, quota numbers) are part of the 4xx conversation,
// while a 5xx's internals stay in the log unless the error opts in.
const publicErrorDetails = (code, error) => {
  if (!error || error.details === undefined) return undefined;
  if (code < 500 || error.expose === true) return error.details;
  return undefined;
};

// The one builder for the wire error object, so every packet that carries
// an error ({type:'callback'} and {type:'end'} alike) redacts identically.
// The `details` key is omitted entirely when there is nothing to say —
// an optional field, absent rather than null, per the protocol's
// additive-fields rule.
const wireError = (code, error) => {
  const wire = { message: publicErrorMessage(code, error), code };
  const details = publicErrorDetails(code, error);
  if (details !== undefined) wire.details = details;
  return wire;
};

// The same as JSON. Its `details` are whatever the application put there,
// and what JSON has no spelling for — a BigInt, a cycle — is left out: the
// answer they stood in is worth more than they are.
const errorText = (code, error) => {
  try {
    return JSON.stringify(wireError(code, error));
  } catch {
    return JSON.stringify({ message: publicErrorMessage(code, error), code });
  }
};

// What is left of such an error, for whoever writes it whole.
const withoutDetails = (error) => (error ? { message: error.message, expose: error.expose } : null);

// An error's `code` as the status of an HTTP answer. The code itself is the
// application's to choose and stays in the body; HTTP takes three digits,
// and any but a 4xx or a 5xx would say that the call went well.
const httpStatusOf = (code) => (Number.isInteger(code) && code >= 400 && code <= 599 ? code : 500);

/**
 * The numeric status of a failure: its own `code` where that is a status
 * (`statusIn` in src/errors.js), 408 for a deadline, 500 for everything else —
 * an error of a library, a throw of anything at all.
 * `isHosted`: the invocation came with a request of a host framework, whose
 * own functions — an `authenticate(request)`, a JWT plugin — say it in
 * `statusCode`, beside a `code` that is a name: so one function answers a
 * call as it answers a route.
 *
 * `isHandler`: the handler threw it, or let it through — and then it may be
 * anybody's: the 401 of a store's SDK is about this server's credentials,
 * its text names them, and a client that reads it as its own refreshes. Its
 * status counts where it is meant for the caller: `expose: true` (as
 * http-errors sets it), or an error of the framework's own.
 */
const codeOf = (error, isHosted = false, isHandler = false) => {
  const own = statusIn(error);
  if (own !== undefined) return own;
  const code = error?.code;
  if (code === 'ETIMEOUT') return 408;
  const isMeant = !isHandler || error?.expose === true || `${code}`.startsWith('FST_');
  const status = isHosted && isMeant ? error?.statusCode : undefined;
  return Number.isInteger(status) && status >= 400 && status <= 599 ? status : 500;
};

// By the name of its class, not `instanceof`: an error of another realm, or
// of a library that does not extend Error, is one.
const isError = (value) => value?.constructor?.name?.includes('Error') || false;

const clip = (text, max = 128) => {
  if (typeof text !== 'string') return text;
  return (text.length > max ? `${text.slice(0, max)}…` : text).replace(CONTROL, ' ');
};
const lineLevels = (interval = LOUD_INTERVAL, max = 0) => {
  const said = new Map();
  return (key) => {
    const now = Date.now();
    const last = said.get(key);
    if (last !== undefined && now - last < interval) return 'debug';
    if (max > 0 && last === undefined && said.size >= max) said.clear();
    said.set(key, now);
    return 'warn';
  };
};

// The level of a line about what a PEER did — or about what its packets
// made this side do, over and over: `warn` for the first of a kind on a
// host, `debug` for LOUD_INTERVAL after it. One limiter per host (a server,
// a peer host; a client on its own is its own), made on its first line.
const spoken = new WeakMap();
const levelFor = (client, kind) => {
  const host = client.server ?? client;
  let levels = spoken.get(host);
  if (levels === undefined) spoken.set(host, (levels = lineLevels()));
  return levels(kind);
};

module.exports = {
  LOUD_INTERVAL,
  publicErrorMessage,
  publicErrorDetails,
  wireError,
  errorText,
  withoutDetails,
  httpStatusOf,
  codeOf,
  isError,
  clip,
  lineLevels,
  levelFor,
};
